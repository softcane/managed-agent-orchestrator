//go:build integration

package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestRealWorkspaceRecovery(t *testing.T) {
	kubeconfig, image := os.Getenv("MAO_WORKSPACE_KUBECONFIG"), os.Getenv("MAO_WORKSPACE_TEST_IMAGE")
	if kubeconfig == "" || image == "" {
		t.Skip("run make test-e2e")
	}
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal("load isolated Kubernetes configuration")
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, networkingv1.AddToScheme, rbacv1.AddToScheme, catalogv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	kubeClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	ns := "research"
	for _, obj := range []client.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "executor-key"}, Immutable: ptr.To(true), Type: corev1.SecretTypeOpaque, Data: map[string][]byte{"key": []byte("fixture-only")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "fixture-git-calculator"}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{"token": []byte("fixture-git-calculator-write")}},
	} {
		if err := kubeClient.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	template := mediatedTemplateFixture()
	template.SetName("workspace-fixture")
	podSpec, _, _ := unstructured.NestedMap(template.Object, "spec", "podTemplate", "spec")
	podSpec["securityContext"] = map[string]any{"runAsNonRoot": true, "runAsUser": int64(10001), "fsGroup": int64(10001)}
	podSpec["terminationGracePeriodSeconds"] = int64(1)
	podSpec["volumes"] = []any{map[string]any{"name": "workspace", "emptyDir": map[string]any{}}}
	containers := podSpec["containers"].([]any)
	container := containers[0].(map[string]any)
	container["image"] = image
	container["imagePullPolicy"] = "Never"
	container["volumeMounts"] = []any{map[string]any{"name": "workspace", "mountPath": "/workspace"}}
	if err := unstructured.SetNestedMap(template.Object, podSpec, "spec", "podTemplate", "spec"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(template.Object, []any{
		map[string]any{"to": []any{map[string]any{"podSelector": map[string]any{"matchLabels": map[string]any{"app": "mao-simulator"}}}},
			"ports": []any{map[string]any{"protocol": "TCP", "port": int64(8443)}}},
		map[string]any{"to": []any{map[string]any{
			"podSelector":       map[string]any{"matchLabels": map[string]any{"k8s-app": "kube-dns"}},
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "kube-system"}},
		}}, "ports": []any{map[string]any{"protocol": "UDP", "port": int64(53)}, map[string]any{"protocol": "TCP", "port": int64(53)}}},
	}, "spec", "networkPolicy", "egress"); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Create(ctx, template); err != nil {
		t.Fatal(err)
	}
	if err := validateMediatedTemplate(template, "worker"); err != nil {
		t.Fatal(err)
	}
	base := os.Getenv("MAO_WORKSPACE_BASE")
	if !task.IsGitCommit(base) {
		t.Fatal("workspace Git baseline is required")
	}
	ref := "refs/heads/tasks/workspace-fixture/author"
	checkouts := map[string]task.RepositoryCheckout{"calculator": {
		URL: "https://mao-simulator:8443/git/calculator.git", BaseRef: "main", BaseCommit: base,
		Branch: strings.TrimPrefix(ref, "refs/heads/"), Access: task.RepositoryWrite,
		CredentialRef: &task.SecretReference{Name: "fixture-git-calculator", Key: "token"},
	}}
	workspace, err := NewWorkspace(kubeClient, config)
	if err != nil {
		t.Fatal(err)
	}
	compute := NewCompute(kubeClient)
	record := task.Record{ID: "workspace-first", Namespace: ns, SessionID: "session-fixture", ComputeAttempted: true, Attempt: 1,
		RuntimeEnvironmentID: "env-fixture", RuntimeRemoteURL: "https://fixture.invalid/relay",
		Workflow: task.Workflow{Repositories: checkouts, Binding: task.Binding{Provider: "openai", Mode: task.OrchestratorManaged, TemplateName: template.GetName(), ContainerName: "worker", WorkingDirectory: "/workspace", CredentialRef: task.SecretReference{Name: "executor-key", Key: "key"}}},
	}
	record.ExecutionBackend = "temporal"
	record.Workflow.Binding, err = NewCatalog(kubeClient).FreezeCompute(ctx, ns, record.Workflow.Binding)
	if err != nil {
		t.Fatal(err)
	}
	ensure := func(r *task.Record) {
		t.Helper()
		awaitWorkspace(ctx, t, "owned compute", func() bool {
			observation, err := compute.Ensure(ctx, *r)
			if err != nil {
				return false
			}
			saveObservation(r, observation)
			return observation.Ready
		})
	}
	cleanup := func(r task.Record) {
		t.Helper()
		awaitWorkspace(ctx, t, "owned compute cleanup", func() bool { done, err := compute.Delete(ctx, r); return err == nil && done })
	}
	ensure(&record)
	uid, prepared, err := workspace.Prepared(ctx, record)
	if err != nil || prepared || uid == "" {
		t.Fatalf("unreleased pod status: %v %t", err, prepared)
	}
	if err := workspace.Initialized(ctx, record); err != nil {
		t.Fatal(err)
	}
	if _, err := runWorkspaceKubectl(ctx, kubeconfig, record, "test", "!", "-e", "/tmp/native-started-"+uid); err != nil {
		t.Fatal("native execution began before Git preparation released it")
	}
	head, err := workspace.CurrentCommit(ctx, record, "calculator")
	if err != nil || head != base {
		t.Fatalf("first sandbox did not check out the pinned baseline: %s %v", head, err)
	}
	if _, err := runWorkspaceKubectl(ctx, kubeconfig, record, "/bin/sh", "-ec",
		"cd /workspace/repos/calculator; /bin/sh check.sh"); err == nil {
		t.Fatal("fixture arithmetic test passed at the defective baseline")
	}
	sha, err := runWorkspaceKubectl(ctx, kubeconfig, record, "/bin/sh", "-ec",
		`cd /workspace/repos/calculator
printf '5\n' > answer.txt
git add answer.txt
git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm repair
/bin/sh check.sh >/dev/null
git push -q origin "HEAD:$1"
git rev-parse HEAD`, "push-repair", ref)
	if err != nil {
		t.Fatalf("commit fixture repair: %v %s", err, sha)
	}
	commit := strings.TrimSpace(string(sha))
	tip, err := runWorkspaceKubectl(ctx, kubeconfig, record, "git", "-C", "/workspace/repos/calculator", "ls-remote", "--refs", "origin", ref)
	if err != nil || strings.TrimSpace(string(tip)) != commit+"\t"+ref {
		t.Fatalf("sandbox did not push the exact tested commit: %v", err)
	}
	if err := workspace.Release(ctx, record); err != nil {
		t.Fatal(err)
	}
	awaitWorkspace(ctx, t, "native release gate", func() bool {
		_, err := runWorkspaceKubectl(ctx, kubeconfig, record, "test", "-f", "/tmp/native-started-"+uid)
		return err == nil
	})
	verifyNetworkBoundary(ctx, t, kubeClient, record, kubeconfig, image)
	oldUID := record.SandboxUID
	sandbox := blankSandbox()
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: record.SandboxName}, sandbox); err != nil {
		t.Fatal(err)
	}
	sandboxUID := sandbox.GetUID()
	if err := kubeClient.Delete(ctx, sandbox, client.Preconditions{UID: &sandboxUID}); err != nil {
		t.Fatal(err)
	}
	awaitWorkspace(ctx, t, "explicit sandbox loss", func() bool { _, err := compute.Ensure(ctx, record); return errors.Is(err, task.ErrConflict) })
	cleanup(record)
	if _, err := workspace.CurrentCommit(ctx, record, "calculator"); err == nil {
		t.Fatal("deleted execution retained workspace access")
	}
	record.ID = "workspace-replacement"
	record.Attempt = 2
	record.SandboxName = ""
	record.SandboxUID = ""
	record.NetworkPolicyUID = ""
	ensure(&record)
	if record.SandboxUID == oldUID {
		t.Fatal("replacement reused old compute identity")
	}
	_, prepared, err = workspace.Prepared(ctx, record)
	if err != nil || prepared {
		t.Fatal("replacement bypassed restoration gate")
	}
	if err := workspace.Initialized(ctx, record); err != nil {
		t.Fatal(err)
	}
	recovered, err := workspace.CurrentCommit(ctx, record, "calculator")
	if err != nil || recovered != commit {
		t.Fatalf("replacement did not recover the exact pushed commit: %s %v", recovered, err)
	}
	if _, err := runWorkspaceKubectl(ctx, kubeconfig, record, "/bin/sh", "-ec",
		"cd /workspace/repos/calculator; /bin/sh check.sh"); err != nil {
		t.Fatalf("replacement arithmetic test failed: %v", err)
	}
	if err := workspace.Release(ctx, record); err != nil {
		t.Fatal(err)
	}
	cleanup(record)
	var secret corev1.Secret
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: "executor-key"}, &secret); err != nil {
		t.Fatal("reusable credential deleted")
	}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(template), template); err != nil {
		t.Fatal("reusable template deleted")
	}
	evidence := map[string]any{"scope": "real Kubernetes/Agent Sandbox/workspace; simulated connector; no provider inference", "remote_commit": task.RepositoryCommit{Ref: ref, Commit: commit}, "input_revision": base, "old_sandbox_uid": oldUID, "replacement_sandbox_uid": record.SandboxUID, "restore_before_native": true, "network_egress_blocked": true, "lost_sandbox_detected": true, "cleanup_confirmed": true}
	if directory := os.Getenv("MAO_WORKSPACE_EVIDENCE"); directory != "" {
		data, _ := json.MarshalIndent(evidence, "", "  ")
		if err := os.WriteFile(filepath.Join(directory, "workspace-recovery.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("Verified remote Git commit, test command, gated startup, replacement, CNI egress denial and sandbox cleanup")
}

func awaitWorkspace(ctx context.Context, t *testing.T, description string, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		if ready() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: deadline exceeded", description)
		case <-ticker.C:
		}
	}
}

func verifyNetworkBoundary(ctx context.Context, t *testing.T, kubeClient client.Client, record task.Record, kubeconfig, image string) {
	t.Helper()
	server := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: record.Namespace, Name: "job-fixture"}, Spec: corev1.PodSpec{AutomountServiceAccountToken: ptr.To(false), Containers: []corev1.Container{{Name: "http", Image: image, ImagePullPolicy: corev1.PullNever, Command: []string{"/bin/sh", "-c", "printf fixture-ready >/tmp/index.html; exec httpd -f -p 8080 -h /tmp"}}}}}
	control := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: record.Namespace, Name: "network-control"}, Spec: corev1.PodSpec{AutomountServiceAccountToken: ptr.To(false), Containers: []corev1.Container{{Name: "client", Image: image, ImagePullPolicy: corev1.PullNever, Command: []string{"sleep", "300"}}}}}
	for _, pod := range []*corev1.Pod{server, control} {
		if err := kubeClient.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	awaitWorkspace(ctx, t, "network fixtures", func() bool {
		for _, pod := range []*corev1.Pod{server, control} {
			if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil || pod.Status.Phase != corev1.PodRunning {
				return false
			}
		}
		return server.Status.PodIP != ""
	})
	endpoint := fmt.Sprintf("http://%s:8080", server.Status.PodIP)
	networkCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var lastOutput []byte
	t.Cleanup(func() {
		if t.Failed() && len(lastOutput) != 0 && string(lastOutput) != "fixture-ready" {
			t.Logf("last control Pod probe: %s", lastOutput)
		}
	})
	awaitWorkspace(networkCtx, t, "control Pod reaches the downstream fixture", func() bool {
		cmd := exec.CommandContext(networkCtx, "kubectl", "--kubeconfig", kubeconfig, "-n", record.Namespace, "exec", control.Name, "--", "timeout", "3", "wget", "-qO-", endpoint)
		output, err := cmd.CombinedOutput()
		if len(output) != 0 {
			lastOutput = output
		}
		return err == nil && string(output) == "fixture-ready"
	})
	var policies networkingv1.NetworkPolicyList
	if err := kubeClient.List(ctx, &policies, client.InNamespace(record.Namespace)); err != nil {
		t.Fatal(err)
	}
	egressPolicy := false
	for _, policy := range policies.Items {
		for _, kind := range policy.Spec.PolicyTypes {
			egressPolicy = egressPolicy || kind == networkingv1.PolicyTypeEgress
		}
	}
	if !egressPolicy {
		t.Fatal("managed template did not create an Egress policy")
	}
	if _, err := runWorkspaceKubectl(ctx, kubeconfig, record, "timeout", "3", "wget", "-qO-", endpoint); err == nil {
		t.Fatal("sandbox bypassed enforced downstream egress boundary")
	}
	if _, err := runWorkspaceKubectl(ctx, kubeconfig, record, "test", "!", "-e", "/var/run/secrets/kubernetes.io/serviceaccount/token"); err != nil {
		t.Fatal("sandbox can obtain service account credentials")
	}
}

func runWorkspaceKubectl(ctx context.Context, kubeconfig string, record task.Record, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, "kubectl", append([]string{"--kubeconfig", kubeconfig, "-n", record.Namespace, "exec", record.SandboxName, "-c", "worker", "--"}, args...)...).CombinedOutput()
}
