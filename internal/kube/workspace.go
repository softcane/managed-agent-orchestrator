package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/httpstream" //nolint:staticcheck // client-go's SPDY Upgrader requires this connection type.
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/client-go/util/exec"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
)

// Workspace inspects and releases the owned sandbox workspace.
type Workspace struct {
	reader client.Reader
	config *rest.Config
	client kubernetes.Interface
}

// NewWorkspace creates a service-side workspace client. Its Kubernetes identity
// needs read access to owned resources and pods/exec; workers do not receive it.
func NewWorkspace(reader client.Reader, config *rest.Config) (*Workspace, error) {
	if reader == nil || config == nil {
		return nil, task.ErrInvalid
	}
	configCopy := rest.CopyConfig(config)
	clientset, err := kubernetes.NewForConfig(configCopy)
	if err != nil {
		return nil, task.ErrInvalid
	}
	return &Workspace{reader: reader, config: configCopy, client: clientset}, nil
}

// Release permits the connector to start after Git checkout.
func (w *Workspace) Release(ctx context.Context, record task.Record) error {
	_, err := w.executeHelper(ctx, record, workspaceio.Request{Operation: "release", LastHeartbeat: record.Claim.ExpectedLastHeartbeat})
	return err
}

// Prepared returns the current Pod UID and whether native execution was released.
func (w *Workspace) Prepared(ctx context.Context, record task.Record) (string, bool, error) {
	response, err := w.executeHelper(ctx, record, workspaceio.Request{Operation: "status"})
	return response.PodUID, response.Prepared, err
}

// StorageIdentity returns the verified PVC UID for the exact observed Pod.
// An empty identity denotes an ephemeral workspace.
func (w *Workspace) StorageIdentity(ctx context.Context, record task.Record, podID string) (string, error) {
	pod, err := w.ownedPod(ctx, record)
	if err != nil {
		return "", err
	}
	if string(pod.UID) != podID {
		return "", task.ErrConflict
	}
	desired, err := resourcesFor(record)
	if err != nil {
		return "", err
	}
	desired.sandbox.SetUID(types.UID(record.SandboxUID))
	return workspaceClaimUID(ctx, w.reader, desired.sandbox, pod)
}

// Initialized verifies ownership and successful Git workspace initialization.
func (w *Workspace) Initialized(ctx context.Context, record task.Record) error {
	pod, err := w.ownedPod(ctx, record)
	if err != nil {
		return err
	}
	if record.WorkspacePod != nil && record.WorkspacePod.UID != string(pod.UID) {
		return task.ErrConflict
	}
	if len(record.Workflow.Repositories) == 0 {
		return nil
	}
	for _, status := range pod.Status.InitContainerStatuses {
		if status.Name == workspaceInitContainer && status.State.Terminated != nil && status.State.Terminated.ExitCode == 0 {
			return nil
		}
	}
	return task.ErrUnavailable
}

// CurrentCommit returns the exact clean worktree HEAD for one assigned alias.
func (w *Workspace) CurrentCommit(ctx context.Context, record task.Record, alias string) (string, error) {
	if _, assigned := record.Workflow.Repositories[alias]; !assigned {
		return "", task.ErrInvalid
	}
	response, err := w.executeHelper(ctx, record, workspaceio.Request{Operation: "inspect", Alias: alias})
	if err != nil {
		return "", err
	}
	if !task.IsGitCommit(response.Commit) {
		return "", fmt.Errorf("%w: %w", task.ErrConflict, task.ErrWorkspaceInvalidResponse)
	}
	return response.Commit, nil
}

func (w *Workspace) executeHelper(ctx context.Context, record task.Record, request workspaceio.Request) (workspaceio.Response, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	pod, err := w.ownedPod(ctx, record)
	if err != nil {
		return workspaceio.Response{}, err
	}
	if request.Operation != "status" && record.WorkspacePod != nil && record.WorkspacePod.UID != string(pod.UID) {
		return workspaceio.Response{}, task.ErrConflict
	}
	data, err := json.Marshal(request)
	if err != nil || len(data) > workspaceio.MaxBytes {
		return workspaceio.Response{}, task.ErrInvalid
	}
	endpoint := w.client.CoreV1().RESTClient().Post().Resource("pods").Name(pod.Name).Namespace(pod.Namespace).SubResource("exec").VersionedParams(&corev1.PodExecOptions{
		Container: record.Workflow.Binding.ContainerName,
		Command:   []string{"/usr/local/bin/mao-workspace", "--root", record.Workflow.Binding.WorkingDirectory, "--pod-uid", string(pod.UID)},
		Stdin:     true, Stdout: true, Stderr: true,
	}, scheme.ParameterCodec).URL()
	executor, err := workspaceExecutor(w.config, endpoint)
	if err != nil {
		return workspaceio.Response{}, task.ErrUnavailable
	}
	var output limitedWorkspaceOutput
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: bytes.NewReader(data), Stdout: &output, Stderr: io.Discard})
	if err != nil {
		return workspaceio.Response{}, classifyWorkspaceStreamError(err)
	}
	if output.overflow {
		return workspaceio.Response{}, fmt.Errorf("%w: %w", task.ErrUnavailable, task.ErrWorkspaceInvalidResponse)
	}
	var response workspaceio.Response
	decoder := json.NewDecoder(bytes.NewReader(output.buffer.Bytes()))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		return workspaceio.Response{}, fmt.Errorf("%w: %w", task.ErrConflict, task.ErrWorkspaceInvalidResponse)
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		return workspaceio.Response{}, fmt.Errorf("%w: %w", task.ErrConflict, task.ErrWorkspaceInvalidResponse)
	}
	if response.PodUID != string(pod.UID) {
		return workspaceio.Response{}, task.ErrConflict
	}
	// Re-read ownership after exec so a replacement cannot report stale workspace state.
	current, err := w.ownedPod(ctx, record)
	if err != nil || current.UID != pod.UID {
		return workspaceio.Response{}, task.ErrConflict
	}
	switch response.Failure {
	case "":
		return response, nil
	case "conflict":
		return workspaceio.Response{}, task.ErrConflict
	case "invalid":
		return workspaceio.Response{}, task.ErrInvalid
	default:
		return workspaceio.Response{}, fmt.Errorf("%w: %w", task.ErrUnavailable, task.ErrWorkspaceHelperFailed)
	}
}

func workspaceExecutor(config *rest.Config, endpoint *url.URL) (remotecommand.Executor, error) {
	transport, upgrader, err := spdy.RoundTripperFor(config)
	if err != nil {
		return nil, err
	}
	return remotecommand.NewSPDYExecutorForTransports(transport, workspaceExecUpgrader{next: upgrader}, http.MethodPost, endpoint)
}

// The SPDY upgrader flattens an error response into a string. Classify the
// HTTP status before that conversion and let the negotiator close the body.
type workspaceExecUpgrader struct{ next spdy.Upgrader }

func (u workspaceExecUpgrader) NewConnection(response *http.Response) (httpstream.Connection, error) {
	if response.StatusCode == http.StatusForbidden {
		return nil, task.ErrWorkspaceExecForbidden
	}
	return u.next.NewConnection(response)
}

func classifyWorkspaceStreamError(err error) error {
	var exited exec.CodeExitError
	switch {
	case errors.Is(err, task.ErrWorkspaceExecForbidden):
		return fmt.Errorf("%w: %w", task.ErrUnavailable, task.ErrWorkspaceExecForbidden)
	case errors.As(err, &exited):
		return fmt.Errorf("%w: %w", task.ErrUnavailable, task.ErrWorkspaceHelperFailed)
	default:
		return fmt.Errorf("%w: workspace helper execution unavailable", task.ErrUnavailable)
	}
}

type limitedWorkspaceOutput struct {
	buffer   bytes.Buffer
	overflow bool
}

func (b *limitedWorkspaceOutput) Write(p []byte) (int, error) {
	if b.buffer.Len()+len(p) > workspaceio.MaxBytes {
		b.overflow = true
		return 0, task.ErrCapacity
	}
	return b.buffer.Write(p)
}

func (w *Workspace) ownedPod(ctx context.Context, record task.Record) (*corev1.Pod, error) {
	if record.SandboxUID == "" || record.SandboxName == "" || !task.IsSelfHosted(record.Workflow.Binding) {
		return nil, task.ErrConflict
	}
	desired, err := resourcesFor(record)
	if err != nil {
		return nil, err
	}
	sandbox := blankSandbox()
	if err := w.reader.Get(ctx, client.ObjectKeyFromObject(desired.sandbox), sandbox); err != nil {
		return nil, task.ErrUnavailable
	}
	if !sandboxMatches(sandbox, desired.sandbox, record.SandboxUID) || !sandbox.GetDeletionTimestamp().IsZero() || !isCurrentReady(sandbox) {
		return nil, task.ErrConflict
	}
	policy := &networkingv1.NetworkPolicy{}
	if record.NetworkPolicyUID == "" {
		return nil, task.ErrConflict
	}
	if err := w.reader.Get(ctx, client.ObjectKeyFromObject(desired.policy), policy); err != nil {
		return nil, task.ErrUnavailable
	}
	if !policyMatches(policy, desired.policy, record.NetworkPolicyUID) || !policy.DeletionTimestamp.IsZero() {
		return nil, task.ErrConflict
	}
	if desired.secret != nil {
		secret := &corev1.Secret{}
		if record.WorkSecretUID == "" {
			return nil, task.ErrConflict
		}
		if err := w.reader.Get(ctx, client.ObjectKeyFromObject(desired.secret), secret); err != nil {
			return nil, task.ErrUnavailable
		}
		if !secretMatches(secret, desired.secret, record.WorkSecretUID) || !secret.DeletionTimestamp.IsZero() {
			return nil, task.ErrConflict
		}
	}
	var pods corev1.PodList
	if err := w.reader.List(ctx, &pods, client.InNamespace(record.Namespace)); err != nil {
		return nil, task.ErrUnavailable
	}
	var selected *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !hasSandboxController(pod, sandbox) {
			continue
		}
		if selected != nil || pod.UID == "" || !pod.DeletionTimestamp.IsZero() || pod.Status.Phase != corev1.PodRunning {
			return nil, task.ErrConflict
		}
		if !hasPodIdentity(pod, record.Workflow.Binding.ContainerName) {
			return nil, fmt.Errorf("%w: %w", task.ErrConflict, task.ErrWorkspaceIdentityMissing)
		}
		selected = pod
	}
	if selected == nil {
		return nil, task.ErrUnavailable
	}
	if err := verifyWorkspaceClaim(ctx, w.reader, sandbox, selected); err != nil {
		return nil, err
	}
	return selected, nil
}

func hasPodIdentity(pod *corev1.Pod, containerName string) bool {
	for _, container := range pod.Spec.Containers {
		if container.Name != containerName {
			continue
		}
		for _, variable := range container.Env {
			if variable.Name == "MAO_POD_UID" && variable.Value == "" && variable.ValueFrom != nil && variable.ValueFrom.FieldRef != nil && variable.ValueFrom.FieldRef.FieldPath == "metadata.uid" {
				return true
			}
		}
	}
	return false
}
