package kube

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestProviderConnectorsUseSavedRuntimeAndScopedSecrets(t *testing.T) {
	for _, provider := range []string{openAIProvider, anthropicProvider} {
		t.Run(provider, func(t *testing.T) {
			record := testRecord()
			record.Workflow.Binding.Provider = provider
			record.Workflow.Binding.WorkingDirectory = "/workspace/$(LITERAL)"
			if provider == openAIProvider {
				record.Claim = task.Claim{}
				record.RuntimeEnvironmentID = "runtime-id"
				record.RuntimeRemoteURL = "wss://fixture.invalid/$(LITERAL)"
			}
			template := mediatedTemplateFixture()
			podTemplate, _, err := unstructured.NestedSlice(template.Object, "spec", "podTemplate", "spec", "containers")
			if err != nil {
				t.Fatal(err)
			}
			podTemplate[0].(map[string]any)["args"] = []any{"--max-idle=1s", "--workdir", "/caller-override"}
			if err := unstructured.SetNestedSlice(template.Object, podTemplate, "spec", "podTemplate", "spec", "containers"); err != nil {
				t.Fatal(err)
			}
			snapshot, err := json.Marshal(template.Object["spec"])
			if err != nil {
				t.Fatal(err)
			}
			record.Workflow.Binding.TemplateSpec = string(snapshot)
			c := testClient(t)
			compute := NewCompute(c)
			launchCompute(t, compute, &record)
			sandbox := blankSandbox()
			if err := c.Get(t.Context(), client.ObjectKey{Namespace: record.Namespace, Name: record.SandboxName}, sandbox); err != nil {
				t.Fatal(err)
			}
			pod, _, _ := unstructured.NestedMap(sandbox.Object, "spec", "podTemplate", "spec")
			containers := pod["containers"].([]any)
			container := containers[0].(map[string]any)
			var typed corev1.Container
			wire, _ := json.Marshal(container)
			if err := json.Unmarshal(wire, &typed); err != nil {
				t.Fatal(err)
			}
			wantCommand := []string{"ant", "beta:worker", "run"}
			wantArgs := []string{"--workdir", "/workspace/$$(LITERAL)", "--max-idle=0"}
			wantCredential := "ANTHROPIC_ENVIRONMENT_KEY"
			if provider == openAIProvider {
				wantCommand = []string{"codex", "exec-server"}
				wantArgs = []string{"--remote", "$(MANAGED_REMOTE_URL)", "--environment-id", "$(MANAGED_ENVIRONMENT_ID)"}
				wantCredential = "CODEX_API_KEY"
			}
			if !slices.Equal(typed.Command, wantCommand) || !slices.Equal(typed.Args, wantArgs) {
				t.Fatalf("generated %s connector argv = %q %q, want %q %q", provider, typed.Command, typed.Args, wantCommand, wantArgs)
			}
			if typed.WorkingDir != record.Workflow.Binding.WorkingDirectory || pod["restartPolicy"] != "Never" {
				t.Fatal("configured working directory or restart policy changed")
			}
			env := map[string]corev1.EnvVar{}
			for _, v := range typed.Env {
				env[v.Name] = v
			}
			ref := env[wantCredential].ValueFrom
			if ref == nil || ref.SecretKeyRef == nil || ref.SecretKeyRef.Name != "environment-key" {
				t.Fatal("scoped credential reference missing")
			}
			if provider == openAIProvider {
				if env["MANAGED_ENVIRONMENT_ID"].Value != "runtime-id" || env["MANAGED_REMOTE_URL"].Value != "wss://fixture.invalid/$$(LITERAL)" || record.WorkSecretUID != "" {
					t.Fatal("OpenAI runtime changed")
				}
			} else {
				work := env["ANTHROPIC_WORK_SECRET"].ValueFrom
				if env["ANTHROPIC_SESSION_ID"].Value != record.SessionID || env["ANTHROPIC_WORK_ID"].Value != record.Claim.ID || work == nil || work.SecretKeyRef.Name != record.WorkSecretName {
					t.Fatal("claimed work not bound")
				}
			}
			if bytes.Contains(wire, []byte("synthetic-work-secret")) {
				t.Fatal("work secret leaked into Sandbox")
			}
		})
	}
}

func TestComputeDoesNotRemovePolicyWhileOrphanPodExists(t *testing.T) {
	c := testClient(t)
	compute := NewCompute(c)
	record := testRecord()
	launchCompute(t, compute, &record)
	desired, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{}
	pod.Name = "orphan"
	pod.Namespace = record.Namespace
	pod.Labels = desired.sandbox.GetLabels()
	if err := c.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	if _, err := compute.Delete(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	if done, err := compute.Delete(t.Context(), record); err == nil || done {
		t.Fatal("orphaned Pod bypassed cleanup")
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(desired.policy), desired.policy); err != nil {
		t.Fatal("policy removed while Pod exists")
	}
}

func TestComputeCreatesUpstreamSandboxWithoutOperator(t *testing.T) {
	c := testClient(t)
	record := testRecord()
	compute := NewCompute(c)
	launchCompute(t, compute, &record)
	sandbox := &unstructured.Unstructured{}
	sandbox.SetAPIVersion("agents.x-k8s.io/v1beta1")
	sandbox.SetKind("Sandbox")
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: record.Namespace, Name: record.SandboxName}, sandbox); err != nil {
		t.Fatalf("direct upstream Sandbox was not created: %v", err)
	}
}

func TestComputeReconcilesSandboxCreatedBeforeAnthropicIdleOverride(t *testing.T) {
	t.Parallel()
	record := testRecord()
	c := testClient(t)
	compute := NewCompute(c)
	launchCompute(t, compute, &record)

	sandbox := blankSandbox()
	key := client.ObjectKey{Namespace: record.Namespace, Name: record.SandboxName}
	if err := c.Get(t.Context(), key, sandbox); err != nil {
		t.Fatal(err)
	}
	path := []string{"spec", "podTemplate", "spec", "containers"}
	containers, _, err := unstructured.NestedSlice(sandbox.Object, path...)
	if err != nil {
		t.Fatal(err)
	}
	setArgs := func(args []any) {
		t.Helper()
		containers[0].(map[string]any)["args"] = args
		if err := unstructured.SetNestedSlice(sandbox.Object, containers, path...); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(t.Context(), sandbox); err != nil {
			t.Fatal(err)
		}
	}

	setArgs([]any{"--workdir", "/workspace", "--max-idle=1s"})
	if _, err := compute.Ensure(t.Context(), record); err == nil {
		t.Fatal("foreign connector arguments were accepted")
	}
	setArgs([]any{"--workdir", "/workspace"})
	foreign := record
	foreign.SandboxUID = "another-sandbox"
	if _, err := compute.Ensure(t.Context(), foreign); err == nil {
		t.Fatal("previous connector arguments bypassed the pinned Sandbox UID")
	}
	for _, pinned := range []bool{false, true} {
		candidate := record
		if !pinned {
			candidate.SandboxUID = ""
		}
		if observation, err := compute.Ensure(t.Context(), candidate); err != nil || observation.UID != record.SandboxUID {
			t.Fatalf("previous connector arguments were rejected with pinned=%t: %v", pinned, err)
		}
	}
	if err := c.Get(t.Context(), key, sandbox); err != nil {
		t.Fatal(err)
	}
	persisted, _, err := unstructured.NestedSlice(sandbox.Object, path...)
	if err != nil {
		t.Fatal(err)
	}
	args, _, err := unstructured.NestedStringSlice(persisted[0].(map[string]any), "args")
	if err != nil || !slices.Equal(args, []string{"--workdir", "/workspace"}) {
		t.Fatalf("previous connector arguments were rewritten: %q, err=%v", args, err)
	}
	for range 4 {
		done, err := compute.Delete(t.Context(), record)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			return
		}
	}
	t.Fatal("legacy Sandbox could not be cleaned up")
}
