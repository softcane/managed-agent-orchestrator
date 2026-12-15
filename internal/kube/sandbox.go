package kube

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/json"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
)

type computeResources struct {
	secret  *corev1.Secret
	sandbox *unstructured.Unstructured
	policy  *networkingv1.NetworkPolicy
}

// resourcesFor uses only the admission snapshot and saved native identities.
// Template edits or deletion cannot redirect an accepted execution or its cleanup.
func resourcesFor(record task.Record) (computeResources, error) {
	spec := record.Workflow.Binding
	if record.ID == "" || len(validation.IsDNS1123Label(record.Namespace)) != 0 || !task.IsSelfHosted(spec) {
		return computeResources{}, fmt.Errorf("%w: task sandbox identity", task.ErrInvalid)
	}
	if spec.TemplateUID == "" || spec.TemplateGeneration < 1 || spec.TemplateSpec == "" {
		return computeResources{}, fmt.Errorf("%w: sandbox template snapshot is missing; drain old executions before upgrading", task.ErrConflict)
	}
	sum := sha256.Sum256([]byte(record.Namespace + "\x00" + record.ID))
	token := hex.EncodeToString(sum[:20])
	name := "task-" + token
	if record.SandboxName != "" && record.SandboxName != name {
		return computeResources{}, fmt.Errorf("%w: task sandbox name", task.ErrConflict)
	}
	var source map[string]any
	if err := json.UnmarshalCaseSensitivePreserveInts([]byte(spec.TemplateSpec), &source); err != nil {
		return computeResources{}, fmt.Errorf("%w: sandbox template snapshot", task.ErrConflict)
	}
	template := &unstructured.Unstructured{Object: map[string]any{"spec": source}}
	if err := validateMediatedTemplate(template, spec.ContainerName); err != nil {
		return computeResources{}, err
	}
	pod, _, _ := unstructured.NestedMap(source, "podTemplate")
	podSpec, _, _ := unstructured.NestedMap(pod, "spec")
	containers, _, _ := unstructured.NestedSlice(podSpec, "containers")
	if len(containers) != 1 {
		return computeResources{}, fmt.Errorf("%w: sandbox connector count", task.ErrInvalid)
	}
	connector, ok := containers[0].(map[string]any)
	if !ok {
		return computeResources{}, fmt.Errorf("%w: sandbox connector configuration", task.ErrInvalid)
	}
	secretName := name + "-work"
	var secret *corev1.Secret
	switch spec.Provider {
	case openAIProvider:
		remote, err := url.Parse(record.RuntimeRemoteURL)
		if err != nil || !validNativeID(record.RuntimeEnvironmentID) || (remote.Scheme != "https" && remote.Scheme != "wss") || remote.Hostname() == "" || remote.User != nil || remote.Fragment != "" || record.WorkSecretUID != "" || record.WorkSecretName != "" {
			return computeResources{}, fmt.Errorf("%w: OpenAI sandbox runtime", task.ErrInvalid)
		}
	case anthropicProvider:
		if !validNativeID(spec.EnvironmentID) || !validNativeID(record.SessionID) || !validNativeID(record.Claim.ID) || spec.CredentialRef.Name == secretName || (record.WorkSecretName != "" && record.WorkSecretName != secretName) {
			return computeResources{}, fmt.Errorf("%w: Anthropic sandbox runtime", task.ErrConflict)
		}
		secret = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: record.Namespace, Labels: map[string]string{taskOwnerLabel: token}}, Type: corev1.SecretTypeOpaque, Immutable: ptr.To(true), Data: map[string][]byte{workSecretKey: []byte(record.Claim.Secret)}}
	default:
		return computeResources{}, fmt.Errorf("%w: sandbox provider", task.ErrInvalid)
	}
	if err := configureConnector(record, connector, secretName); err != nil {
		return computeResources{}, err
	}
	if err := configureWorkspaceInit(record, podSpec, connector, secretName); err != nil {
		return computeResources{}, err
	}
	podSpec["containers"] = containers
	// Never restart a claimed execution inside the same attempt. A replacement
	// must initialize its Git workspace and pass the startup gate under a new Pod UID.
	podSpec["restartPolicy"] = "Never"
	delete(connector, "restartPolicy")
	delete(connector, "restartPolicyRules")
	pod["spec"] = podSpec
	labels, _, _ := unstructured.NestedStringMap(pod, "metadata", "labels")
	if labels == nil {
		labels = map[string]string{}
	}
	labels[taskOwnerLabel] = token
	if err := unstructured.SetNestedStringMap(pod, labels, "metadata", "labels"); err != nil {
		return computeResources{}, fmt.Errorf("%w: sandbox labels", task.ErrInvalid)
	}
	sandbox := blankSandbox()
	sandbox.SetNamespace(record.Namespace)
	sandbox.SetName(name)
	sandbox.SetLabels(map[string]string{taskOwnerLabel: token})
	sandbox.Object["spec"] = map[string]any{"podTemplate": pod, "operatingMode": "Running", "failedPodPolicy": "Retain", "shutdownPolicy": "Retain", "service": false}
	claims, _, _ := unstructured.NestedSlice(source, "volumeClaimTemplates")
	if len(claims) != 0 {
		if err := unstructured.SetNestedSlice(sandbox.Object, claims, "spec", "volumeClaimTemplates"); err != nil {
			return computeResources{}, fmt.Errorf("%w: workspace claim snapshot", task.ErrInvalid)
		}
	}
	policyMap, _, _ := unstructured.NestedMap(source, "networkPolicy")
	policy := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: record.Namespace, Labels: map[string]string{taskOwnerLabel: token}}}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(policyMap, &policy.Spec); err != nil {
		return computeResources{}, fmt.Errorf("%w: sandbox network policy", task.ErrInvalid)
	}
	policy.Spec.PodSelector = metav1.LabelSelector{MatchLabels: map[string]string{taskOwnerLabel: token}}
	policy.Spec.PolicyTypes = []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}
	return computeResources{sandbox: sandbox, secret: secret, policy: policy}, nil
}

const anthropicTaskLifetimeArg = "--max-idle=0"

func configureConnector(record task.Record, container map[string]any, secretName string) error {
	spec := record.Workflow.Binding
	env, _, _ := unstructured.NestedSlice(container, "env")
	if err := validateConnectorEnvironment(env); err != nil {
		return err
	}
	directory := spec.WorkingDirectory
	if directory == "" {
		directory = "/workspace"
	}
	container["workingDir"] = directory
	if spec.Provider == openAIProvider {
		container["command"] = []any{"codex", "exec-server"}
		container["args"] = []any{"--remote", "$(MANAGED_REMOTE_URL)", "--environment-id", "$(MANAGED_ENVIRONMENT_ID)"}
		env = append(env, envValue("MANAGED_REMOTE_URL", record.RuntimeRemoteURL), envValue("MANAGED_ENVIRONMENT_ID", record.RuntimeEnvironmentID), secretEnvValue("CODEX_API_KEY", spec.CredentialRef))
	} else {
		container["command"] = []any{"ant", "beta:worker", "run"}
		// The task deadline and assignment cleanup own the worker's lifetime.
		container["args"] = []any{"--workdir", literalEnv(directory), anthropicTaskLifetimeArg}
		env = append(env, envValue("ANTHROPIC_ENVIRONMENT_ID", spec.EnvironmentID), envValue("ANTHROPIC_SESSION_ID", record.SessionID), envValue("ANTHROPIC_WORK_ID", record.Claim.ID), secretEnvValue("ANTHROPIC_WORK_SECRET", task.SecretReference{Name: secretName, Key: workSecretKey}), secretEnvValue("ANTHROPIC_ENVIRONMENT_KEY", spec.CredentialRef))
	}
	container["env"] = env
	return nil
}

func secretEnvValue(name string, ref task.SecretReference) map[string]any {
	return map[string]any{"name": name, "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": ref.Name, "key": ref.Key}}}
}

func envValue(name, value string) map[string]any {
	return map[string]any{"name": name, "value": literalEnv(value)}
}

// Escape Kubernetes variable expansion while preserving provider values literally.
func literalEnv(value string) string { return strings.ReplaceAll(value, "$", "$$") }

func validateConnectorEnvironment(env []any) error {
	reserved := []string{workspaceio.RepositoriesEnv, "MANAGED_ENVIRONMENT_ID", "MANAGED_REMOTE_URL", "CODEX_API_KEY", "ANTHROPIC_ENVIRONMENT_KEY", "ANTHROPIC_ENVIRONMENT_ID", "ANTHROPIC_SESSION_ID", "ANTHROPIC_WORK_ID", "ANTHROPIC_WORK_SECRET", "ANTHROPIC_WORK_SECRET_FILE", "ANTHROPIC_WORK_LAST_HEARTBEAT", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"}
	for _, entry := range env {
		variable, ok := entry.(map[string]any)
		if !ok {
			return fmt.Errorf("%w: connector environment", task.ErrInvalid)
		}
		name, _ := variable["name"].(string)
		if slices.Contains(reserved, name) {
			return fmt.Errorf("%w: reserved connector environment variable", task.ErrInvalid)
		}
	}

	return nil
}
