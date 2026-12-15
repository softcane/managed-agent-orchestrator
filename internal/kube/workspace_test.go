package kube

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/util/exec"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestWorkspacePermissionsSurviveSPDYErrorTranslation(t *testing.T) {
	const sensitive = "fixture-sensitive-value"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, sensitive, http.StatusForbidden)
	}))
	defer server.Close()
	workspace, err := NewWorkspace(testClient(t), &rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	executor, err := workspaceExecutor(workspace.config, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	streamErr := executor.StreamWithContext(t.Context(), remotecommand.StreamOptions{Stderr: io.Discard})
	got := classifyWorkspaceStreamError(streamErr)
	if !errors.Is(got, task.ErrUnavailable) || task.WorkspaceFailureReason(got) != "workspace_exec_forbidden" ||
		strings.Contains(streamErr.Error(), sensitive) || strings.Contains(got.Error(), sensitive) {
		t.Fatalf("unsafe or incorrect workspace exec diagnosis: %v, %v", got, streamErr)
	}
}

func TestWorkspaceHelperExitHidesRuntimeError(t *testing.T) {
	const sensitive = "fixture-sensitive-value"
	got := classifyWorkspaceStreamError(exec.CodeExitError{Code: 2, Err: errors.New(sensitive)})
	if !errors.Is(got, task.ErrUnavailable) || task.WorkspaceFailureReason(got) != "workspace_helper_failed" ||
		strings.Contains(got.Error(), sensitive) {
		t.Fatalf("unsafe or incorrect workspace helper diagnosis: %v", got)
	}
}

func TestWorkspacePinsEveryComputeIdentityAndPodFence(t *testing.T) {
	record := testRecord()
	record.WorkSecretUID = "work-secret"
	record.NetworkPolicyUID = "policy-uid"
	desired, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	sandbox := desired.sandbox
	sandbox.SetUID("sandbox-uid")
	sandbox.SetGeneration(1)
	record.SandboxName, record.SandboxUID = sandbox.GetName(), string(sandbox.GetUID())
	sandbox.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(1)}}}
	desired.secret.SetUID("work-secret")
	desired.policy.SetUID("policy-uid")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: record.Namespace, Name: "owned-pod", UID: "pod-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: sandbox.GetAPIVersion(), Kind: sandbox.GetKind(), Name: sandbox.GetName(), UID: sandbox.GetUID(), Controller: ptr.To(true)}}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: record.Workflow.Binding.ContainerName, Env: []corev1.EnvVar{{Name: "MAO_POD_UID", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.uid"}}}}}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := networkingv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name   string
		mutate func(*unstructured.Unstructured, *corev1.Pod)
	}{
		{"valid", func(_ *unstructured.Unstructured, _ *corev1.Pod) {}},
		{"sandbox-replaced", func(s *unstructured.Unstructured, _ *corev1.Pod) { s.SetUID("replacement") }},
		{"foreign-pod", func(_ *unstructured.Unstructured, p *corev1.Pod) {
			p.OwnerReferences[0].UID = types.UID("foreign")
		}},
		{"missing-pod-fence", func(_ *unstructured.Unstructured, p *corev1.Pod) { p.Spec.Containers[0].Env = nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, p := sandbox.DeepCopy(), pod.DeepCopy()
			tt.mutate(s, p)
			reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(s, p, desired.secret.DeepCopy(), desired.policy.DeepCopy()).Build()
			w := &Workspace{reader: reader}
			got, err := w.ownedPod(t.Context(), record)
			if tt.name == "valid" {
				if err != nil || got.UID != "pod-uid" {
					t.Fatalf("owned pod=%v, %v", got, err)
				}
				stale := record
				stale.WorkspacePod = &task.PodIdentity{UID: "previous-pod"}
				if err := w.Release(t.Context(), stale); !errors.Is(err, task.ErrConflict) {
					t.Fatalf("release accepted a Pod that had not reconciled its lease: %v", err)
				}
			} else if !errors.Is(err, task.ErrConflict) && !errors.Is(err, task.ErrUnavailable) {
				t.Fatalf("replacement accepted: %v", err)
			}
			other := record
			other.Namespace = "other"
			if _, err := w.ownedPod(t.Context(), other); err == nil {
				t.Fatal("cross-namespace workspace accepted")
			}
		})
	}
}

func TestRepositoryCredentialIsNamespaceScoped(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "project-a", Name: "git-token"},
		Data:       map[string][]byte{"access-token": []byte("fixture-token")},
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	resolve := RepositoryCredential(reader)
	ref := task.SecretReference{Name: "git-token", Key: "access-token"}
	if value, err := resolve(t.Context(), "project-a", ref); err != nil || value != "fixture-token" {
		t.Fatal("repository credential lookup failed")
	}
	if value, err := resolve(t.Context(), "project-b", ref); !errors.Is(err, task.ErrUnavailable) || value != "" {
		t.Fatal("cross-namespace repository credential lookup succeeded")
	}
}
