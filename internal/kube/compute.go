package kube

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"reflect"

	apiequality "k8s.io/apimachinery/pkg/api/equality"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	taskOwnerLabel = "orchestration.softcane.io/task"
	workSecretKey  = "key"
)

var sandboxGVK = schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"}

var (
	errComputeCreateForbidden = errors.New("create task resource forbidden")
	errComputeCreateInvalid   = errors.New("create task resource invalid")
)

// Compute owns dedicated Agent Sandbox resources. Use an uncached client.
type Compute struct{ client client.Client }

// NewCompute creates a manager for task-owned upstream sandbox resources.
func NewCompute(kubeClient client.Client) *Compute { return &Compute{client: kubeClient} }

// Ensure returns after each new dependency identity so the caller can persist it
// before creating executable compute. Ambiguous creates recover by exact lookup.
func (c *Compute) Ensure(ctx context.Context, record task.Record) (task.SandboxObservation, error) {
	if record.SessionID == "" {
		return task.SandboxObservation{}, fmt.Errorf("%w: missing saved session identity", task.ErrInvalid)
	}
	desired, err := resourcesFor(record)
	if err != nil {
		return task.SandboxObservation{}, err
	}
	var observation task.SandboxObservation
	if desired.secret != nil {
		if record.Claim.SessionID != record.SessionID || record.Claim.ID == "" || record.Claim.Secret == "" {
			return observation, fmt.Errorf("%w: missing saved Anthropic claim", task.ErrInvalid)
		}
		secret := &corev1.Secret{}
		if err := c.ensure(ctx, desired.secret, secret, record.WorkSecretUID, record.SandboxUID != "", func() bool {
			return secretMatches(secret, desired.secret, record.WorkSecretUID)
		}); err != nil {
			observation.Issue = computeCreateIssue(err)
			return observation, err
		}
		observation.SecretName, observation.SecretUID = secret.Name, string(secret.UID)
		if record.WorkSecretUID == "" {
			return observation, nil
		}
	}
	policy := &networkingv1.NetworkPolicy{}
	if err := c.ensure(ctx, desired.policy, policy, record.NetworkPolicyUID, record.SandboxUID != "", func() bool {
		return policyMatches(policy, desired.policy, record.NetworkPolicyUID)
	}); err != nil {
		observation.Issue = computeCreateIssue(err)
		return observation, err
	}
	observation.NetworkPolicyUID = string(policy.UID)
	if record.NetworkPolicyUID == "" {
		return observation, nil
	}
	sandbox := blankSandbox()
	if err := c.ensure(ctx, desired.sandbox, sandbox, record.SandboxUID, false, func() bool {
		return sandboxMatches(sandbox, desired.sandbox, record.SandboxUID)
	}); err != nil {
		observation.Issue = computeCreateIssue(err)
		return observation, err
	}
	observation.Name, observation.UID = sandbox.GetName(), string(sandbox.GetUID())
	observation.Ready = isCurrentReady(sandbox)
	pod, issue := c.sandboxPod(ctx, sandbox)
	if pod != nil && pod.GetDeletionTimestamp().IsZero() && (pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded) {
		workspaceUID, err := workspaceClaimUID(ctx, c.client, sandbox, pod)
		if err != nil {
			return observation, err
		}
		observation.Pod = &task.PodIdentity{Name: pod.Name, UID: string(pod.UID), WorkspaceUID: workspaceUID}
	}
	if pod != nil && pod.Status.Phase == corev1.PodFailed {
		workspaceUID, err := workspaceClaimUID(ctx, c.client, sandbox, pod)
		if err != nil {
			return observation, err
		}
		observation.Ready = false
		observation.Issue = task.SandboxContainerTerminated
		observation.FailedPod = &task.FailedPod{Name: pod.Name, UID: string(pod.UID), WorkspaceUID: workspaceUID}
	} else if !observation.Ready {
		observation.Issue = issue
		if pod != nil {
			observation.Issue = podIssue(pod, record.Workflow.Binding.ContainerName)
		}
	}
	return observation, nil
}

func computeCreateIssue(err error) task.SandboxIssue {
	switch {
	case errors.Is(err, errComputeCreateForbidden):
		return task.SandboxCreateForbidden
	case errors.Is(err, errComputeCreateInvalid):
		return task.SandboxCreateInvalid
	default:
		return 0
	}
}

func (c *Compute) ensure(ctx context.Context, desired, current client.Object, uid string, dependentExists bool, matches func() bool) error {
	present, err := c.get(ctx, desired, current)
	if err != nil {
		return err
	}
	if present {
		if !matches() || !current.GetDeletionTimestamp().IsZero() {
			return fmt.Errorf("%w: task compute identity or configuration", task.ErrConflict)
		}
		return nil
	}
	if uid != "" || dependentExists {
		return fmt.Errorf("%w: recorded task compute is missing", task.ErrConflict)
	}
	if err := c.create(ctx, desired); err != nil {
		return err
	}
	// Read the admitted object to account for API-server defaults.
	present, err = c.get(ctx, desired, current)
	if err != nil {
		return err
	}
	if !present || current.GetUID() != desired.GetUID() || !matches() {
		return fmt.Errorf("%w: created task compute not confirmed", task.ErrConflict)
	}
	return nil
}

// Delete confirms Sandbox, owned Pod and dedicated PVC absence before removing
// network policy or work credentials. It never deletes reusable resources.
func (c *Compute) Delete(ctx context.Context, record task.Record) (bool, error) {
	if !record.ComputeAttempted && record.WorkSecretUID == "" && record.WorkSecretName == "" && record.NetworkPolicyUID == "" && record.SandboxUID == "" && record.SandboxName == "" {
		return true, nil
	}
	desired, err := resourcesFor(record)
	if err != nil {
		return false, err
	}
	if desired.secret != nil && record.Claim.Secret == "" {
		return c.confirmAbsentWithoutWorkSecret(ctx, record, desired)
	}
	sandbox := blankSandbox()
	present, err := c.get(ctx, desired.sandbox, sandbox)
	if err != nil {
		return false, err
	}
	if present {
		if record.NetworkPolicyUID == "" || (desired.secret != nil && record.WorkSecretUID == "") || !sandboxMatches(sandbox, desired.sandbox, record.SandboxUID) {
			return false, fmt.Errorf("%w: Sandbox identity", task.ErrConflict)
		}
		return false, c.delete(ctx, sandbox)
	}
	// Foreground deletion normally waits for dependents. Also check orphaned Pods,
	// including a Sandbox whose create response was lost before its UID was saved.
	podsAbsent, err := c.sandboxPodsAbsent(ctx, record, desired.sandbox)
	if err != nil {
		return false, err
	}
	if !podsAbsent {
		return false, fmt.Errorf("%w: sandbox Pod cleanup pending", task.ErrUnavailable)
	}
	if absent, err := c.workspaceClaimAbsent(ctx, desired.sandbox); err != nil || !absent {
		return false, err
	}
	policy := &networkingv1.NetworkPolicy{}
	present, err = c.get(ctx, desired.policy, policy)
	if err != nil {
		return false, err
	}
	if present {
		if !policyMatches(policy, desired.policy, record.NetworkPolicyUID) {
			return false, fmt.Errorf("%w: NetworkPolicy identity", task.ErrConflict)
		}
		return false, c.delete(ctx, policy)
	}
	if desired.secret == nil {
		return true, nil
	}
	secret := &corev1.Secret{}
	present, err = c.get(ctx, desired.secret, secret)
	if err != nil || !present {
		return !present && err == nil, err
	}
	if !secretMatches(secret, desired.secret, record.WorkSecretUID) {
		return false, fmt.Errorf("%w: work Secret identity", task.ErrConflict)
	}
	return false, c.delete(ctx, secret)
}

// confirmAbsentWithoutWorkSecret handles executions whose older writer lost the
// original claim secret. A live resource makes cleanup an ownership hold.
func (c *Compute) confirmAbsentWithoutWorkSecret(ctx context.Context, record task.Record, desired computeResources) (bool, error) {
	if record.Claim.SessionID != record.SessionID {
		return false, fmt.Errorf("%w: Anthropic sandbox claim identity", task.ErrConflict)
	}
	for _, obj := range []client.Object{desired.sandbox, desired.policy, desired.secret} {
		if err := c.client.Get(ctx, client.ObjectKeyFromObject(obj), obj); !apierrors.IsNotFound(err) {
			if err != nil {
				return false, fmt.Errorf("%w: read task resource", task.ErrUnavailable)
			}
			return false, fmt.Errorf("%w: task resource exists without saved work Secret evidence", task.ErrConflict)
		}
	}
	absent, err := c.sandboxPodsAbsent(ctx, record, desired.sandbox)
	if err != nil {
		return false, err
	}
	if !absent {
		return false, fmt.Errorf("%w: sandbox Pod exists without saved work Secret evidence", task.ErrConflict)
	}
	return c.workspaceClaimAbsent(ctx, desired.sandbox)
}

func (c *Compute) sandboxPodsAbsent(ctx context.Context, record task.Record, sandbox *unstructured.Unstructured) (bool, error) {
	var pods corev1.PodList
	if err := c.client.List(ctx, &pods, client.InNamespace(record.Namespace)); err != nil {
		return false, fmt.Errorf("%w: observe sandbox Pods", task.ErrUnavailable)
	}
	token := sandbox.GetLabels()[taskOwnerLabel]
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Labels[taskOwnerLabel] == token {
			return false, nil
		}
		for _, owner := range pod.OwnerReferences {
			pinnedOwner := record.SandboxUID != "" && string(owner.UID) == record.SandboxUID
			namedOwner := owner.Name == sandbox.GetName() && owner.Kind == sandboxGVK.Kind &&
				owner.APIVersion == sandboxGVK.GroupVersion().String()
			if pinnedOwner || namedOwner {
				return false, nil
			}
		}
	}
	return true, nil
}

func blankSandbox() *unstructured.Unstructured {
	sandbox := &unstructured.Unstructured{}
	sandbox.SetGroupVersionKind(sandboxGVK)
	return sandbox
}

func secretMatches(got, want *corev1.Secret, pinnedUID string) bool {
	return owned(got, want, pinnedUID) && got.Type == corev1.SecretTypeOpaque && ptr.Deref(got.Immutable, false) && len(got.Data) == 1 && subtle.ConstantTimeCompare(got.Data[workSecretKey], want.Data[workSecretKey]) == 1
}

func sandboxMatches(got, want *unstructured.Unstructured, pinnedUID string) bool {
	if !owned(got, want, pinnedUID) {
		return false
	}
	if reflect.DeepEqual(got.Object["spec"], want.Object["spec"]) {
		return true
	}
	// A Sandbox created before the Anthropic idle override must still be
	// observable and cleanable. Accept only the exact old generated spec.
	legacy := want.DeepCopy()
	path := []string{"spec", "podTemplate", "spec", "containers"}
	containers, _, err := unstructured.NestedSlice(legacy.Object, path...)
	if err != nil || len(containers) != 1 {
		return false
	}
	connector, ok := containers[0].(map[string]any)
	if !ok {
		return false
	}
	command, _, err := unstructured.NestedStringSlice(connector, "command")
	if err != nil || !reflect.DeepEqual(command, []string{"ant", "beta:worker", "run"}) {
		return false
	}
	args, ok := connector["args"].([]any)
	if !ok || len(args) != 3 || args[0] != "--workdir" || args[2] != anthropicTaskLifetimeArg {
		return false
	}
	connector["args"] = args[:2]
	if err := unstructured.SetNestedSlice(legacy.Object, containers, path...); err != nil {
		return false
	}
	return reflect.DeepEqual(got.Object["spec"], legacy.Object["spec"])
}

func policyMatches(got, want *networkingv1.NetworkPolicy, pinnedUID string) bool {
	return owned(got, want, pinnedUID) && apiequality.Semantic.DeepEqual(got.Spec, want.Spec)
}

func owned(got, want client.Object, pinnedUID string) bool {
	return got.GetUID() != "" && (pinnedUID == "" || string(got.GetUID()) == pinnedUID) && got.GetNamespace() == want.GetNamespace() && got.GetName() == want.GetName() && got.GetLabels()[taskOwnerLabel] == want.GetLabels()[taskOwnerLabel] && len(got.GetOwnerReferences()) == 0
}

func (c *Compute) get(ctx context.Context, desired, obj client.Object) (bool, error) {
	err := c.client.Get(ctx, client.ObjectKeyFromObject(desired), obj)
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("%w: read task resource", task.ErrUnavailable)
	default:
		return true, nil
	}
}

func (c *Compute) create(ctx context.Context, obj client.Object) error {
	if err := c.client.Create(ctx, obj); err != nil {
		if apierrors.IsForbidden(err) {
			return fmt.Errorf("%w: %w", task.ErrConflict, errComputeCreateForbidden)
		}
		if apierrors.IsInvalid(err) {
			return fmt.Errorf("%w: %w", task.ErrConflict, errComputeCreateInvalid)
		}
		return fmt.Errorf("%w: create task resource", task.ErrUnavailable)
	}
	if obj.GetUID() == "" {
		return fmt.Errorf("%w: task resource UID unavailable", task.ErrUnavailable)
	}
	return nil
}

func (c *Compute) delete(ctx context.Context, obj client.Object) error {
	if !obj.GetDeletionTimestamp().IsZero() {
		return nil
	}
	uid, version := obj.GetUID(), obj.GetResourceVersion()
	err := c.client.Delete(ctx, obj, client.Preconditions{UID: &uid, ResourceVersion: &version}, client.PropagationPolicy(metav1.DeletePropagationForeground))
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("%w: delete task resource", task.ErrUnavailable)
	}
	return nil
}

var _ task.Compute = (*Compute)(nil)
