package kube

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestCatalogAdmissionAndResolve(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to disposable Kubernetes API server and etcd binaries")
	}
	env := &envtest.Environment{
		UseExistingCluster:    ptr.To(false),
		BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases"), filepath.Join("..", "..", "test", "durable-e2e", "crds")},
		ErrorIfCRDPathMissing: true,
	}
	config, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := catalogv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := kubeClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "research"}}); err != nil {
		t.Fatal(err)
	}
	example := loadCatalogExample(t)
	unstructured.RemoveNestedField(example["Profile"].Object, "spec", "sandbox", "workingDirectory")
	for _, obj := range example {
		if err := kubeClient.Create(ctx, obj); err != nil {
			t.Fatalf("create %s: %v", obj.GetKind(), err)
		}
	}

	if err := kubeClient.Create(ctx, mediatedTemplateFixture()); err != nil {
		t.Fatal(err)
	}
	t.Run("dedicated-workspace-claim", func(t *testing.T) {
		template := pvcTemplateFixture(t)
		template.SetName("pvc-workspace")
		if err := kubeClient.Create(ctx, template); err != nil {
			t.Fatal(err)
		}
		binding := testRecord().Workflow.Binding
		binding.TemplateName = template.GetName()
		frozen, err := NewCatalog(kubeClient).FreezeCompute(ctx, "research", binding)
		if err != nil {
			t.Fatal(err)
		}
		record := testRecord()
		record.Workflow.Binding = frozen
		resources, err := resourcesFor(record)
		if err != nil || !hasWorkspaceClaim(resources.sandbox) {
			t.Fatalf("API-admitted claim was not retained: %v", err)
		}
		if err := kubeClient.Delete(ctx, template); err != nil {
			t.Fatal(err)
		}
		if _, err := resourcesFor(record); err != nil {
			t.Fatalf("source deletion changed admitted claim: %v", err)
		}
	})

	catalog := NewCatalog(kubeClient)
	resolved, err := catalog.Resolve(ctx, "research", "sales-calculation")
	if err != nil {
		t.Fatal(err)
	}
	binding := resolved.Binding
	if resolved.UID == "" || resolved.Generation != 1 || resolved.OutputKinds["calculation"] != "json" ||
		binding.ProfileGeneration != 1 || binding.AgentGeneration != 1 || binding.EnvironmentGeneration != 1 ||
		binding.AgentUID == "" || binding.EnvironmentUID == "" || binding.ProfileUID == "" ||
		binding.Provider != "anthropic" || binding.Account != "research" || binding.TemplateName != "analyst-sandbox" ||
		binding.WorkingDirectory != "/workspace" ||
		resolved.Timeout != 2*time.Hour || resolved.Policy == nil || !resolved.Policy.RequireIndependentReview {
		t.Fatalf("wrong workflow snapshot: %+v", resolved)
	}
	if _, err := catalog.Resolve(ctx, "default", "sales-calculation"); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("other namespace resolve error = %v", err)
	}
	t.Run("anthropic-environment-pool", func(t *testing.T) {
		standby := example["Environment"].DeepCopy()
		unstructured.RemoveNestedField(standby.Object, "metadata")
		standby.SetNamespace("research")
		standby.SetName("standby")
		mustSetNestedField(t, standby, "standby-native", "spec", "source", "id")
		if err := kubeClient.Create(ctx, standby); err != nil {
			t.Fatal(err)
		}
		pooled := example["Profile"].DeepCopy()
		unstructured.RemoveNestedField(pooled.Object, "metadata")
		pooled.SetNamespace("research")
		pooled.SetName("pooled")
		entries := []any{map[string]any{"environmentRef": map[string]any{"name": "standby"}, "credentialRef": map[string]any{"name": "standby-key", "key": "key"}}}
		mustSetNestedField(t, pooled, entries, "spec", "environmentPool")
		if err := kubeClient.Create(ctx, pooled); err != nil {
			t.Fatal(err)
		}
		got, err := catalog.ResolveProfile(ctx, "research", "pooled")
		if err != nil || got.Pool == nil || len(got.Pool.Entries) != 2 || got.Pool.Entries[1].ID != "standby-native" || got.Pool.Entries[1].CredentialRef.Name != "standby-key" || got.Pool.Entries[1].UID == "" {
			t.Fatal("pool snapshot is incomplete")
		}
		mustSetNestedField(t, standby, binding.EnvironmentID, "spec", "source", "id")
		if err := kubeClient.Update(ctx, standby); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ResolveProfile(ctx, "research", "pooled"); !errors.Is(err, task.ErrInvalid) {
			t.Fatal("duplicate native ID admitted through an alias")
		}
		if got.Pool.Entries[1].ID != "standby-native" {
			t.Fatal("admitted pool changed after catalog edit")
		}
	})
	t.Run("explicit-review-choice", func(t *testing.T) {
		obj := example["WorkflowTemplate"].DeepCopy()
		obj.SetName("without-review")
		obj.SetResourceVersion("")
		obj.SetUID("")
		mustSetNestedField(t, obj, false, "spec", "reviewRequired")
		if err := kubeClient.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
		got, err := catalog.Resolve(t.Context(), "research", obj.GetName())
		if err != nil || got.Policy.RequireIndependentReview || !resolved.Policy.RequireIndependentReview {
			t.Fatalf("explicit review policy not respected: %v", err)
		}
	})
	tests := []struct {
		name  string
		kind  string
		path  []string
		value any
	}{
		{"unsupported-provider", "Agent", []string{"spec", "provider"}, "unknown"},
		{"unsupported-source", "Environment", []string{"spec", "source", "resourceRef"}, map[string]any{}},
		{"unsupported-kind", "Environment", []string{"spec", "source"}, map[string]any{"resourceRef": map[string]any{
			"apiVersion": "agents.softcane.io/v1alpha2", "name": "sample", "kind": "AnthropicAgent",
		}}},
		{"hosted-with-sandbox", "Profile", []string{"spec", "mode"}, "Hosted"},
		{"old-profile-timeout", "Profile", []string{"spec", "timeoutSeconds"}, int64(300)},
		{"parent-working-directory", "Profile", []string{"spec", "sandbox", "workingDirectory"}, "/workspace/../project"},
		{"trailing-slash-working-directory", "Profile", []string{"spec", "sandbox", "workingDirectory"}, "/workspace/"},
		{"old-spend-mode", "Profile", []string{"spec", "spendControl"}, map[string]any{"mode": "Unlimited"}},
		{"missing-role-fields", "WorkflowTemplate", []string{"spec", "roles"}, []any{map[string]any{}}},
		{"missing-outputs", "WorkflowTemplate", []string{"spec", "coordinator", "outputKinds"}, map[string]any{}},
		{"invalid-output-name", "WorkflowTemplate", []string{"spec", "coordinator", "outputKinds"}, map[string]any{"invalid name": "json"}},
		{"invalid-output-kind", "WorkflowTemplate", []string{"spec", "coordinator", "outputKinds"}, map[string]any{"one": "xml"}},
		{"old-limits", "WorkflowTemplate", []string{"spec", "limits"}, map[string]any{"maxAssignments": int64(2)}},
		{"old-durable", "WorkflowTemplate", []string{"spec", "durable"}, map[string]any{"requireSavedPlan": true}},
		{"zero-timeout", "WorkflowTemplate", []string{"spec", "timeout"}, "0s"},
		{"negative-timeout", "WorkflowTemplate", []string{"spec", "timeout"}, "-1h"},
		{"invalid-timeout", "WorkflowTemplate", []string{"spec", "timeout"}, "a fortnight"},
		{"overflown-timeout", "WorkflowTemplate", []string{"spec", "timeout"}, "9223372036854775808ns"},
		{"missing-review-choice", "WorkflowTemplate", []string{"spec", "reviewRequired"}, nil},
		{"missing-timeout", "WorkflowTemplate", []string{"spec", "timeout"}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj := example[tt.kind].DeepCopy()
			unstructured.RemoveNestedField(obj.Object, "metadata")
			obj.SetNamespace("research")
			obj.SetName(tt.name)
			if tt.value == nil {
				unstructured.RemoveNestedField(obj.Object, tt.path...)
			} else if err := unstructured.SetNestedField(obj.Object, tt.value, tt.path...); err != nil {
				t.Fatal(err)
			}
			if err := kubeClient.Create(t.Context(), obj, &client.CreateOptions{Raw: &metav1.CreateOptions{FieldValidation: metav1.FieldValidationIgnore}}); !apierrors.IsInvalid(err) {
				t.Fatalf("admission error = %v, want invalid", err)
			}
		})
	}

	t.Run("invalid-team-relationships", func(t *testing.T) {
		var original catalogv1.WorkflowTemplate
		if err := kubeClient.Get(t.Context(), client.ObjectKey{Namespace: "research", Name: "sales-calculation"}, &original); err != nil {
			t.Fatal(err)
		}
		worker := catalogv1.RoleSpec{Name: "worker", CoordinatorSpec: original.Spec.Coordinator}
		cases := []struct {
			name   string
			change func(*catalogv1.WorkflowTemplate)
		}{
			{"reserved-coordinator-name", func(obj *catalogv1.WorkflowTemplate) {
				obj.Spec.Roles = []catalogv1.RoleSpec{{Name: "coordinator", CoordinatorSpec: worker.CoordinatorSpec}}
			}},
			{"unknown-dependency", func(obj *catalogv1.WorkflowTemplate) {
				role := worker
				role.DependsOn = []string{"missing"}
				obj.Spec.Roles = []catalogv1.RoleSpec{role}
			}},
			{"unknown-delegation", func(obj *catalogv1.WorkflowTemplate) {
				role := worker
				role.DelegateRoles = []string{"missing"}
				obj.Spec.Roles = []catalogv1.RoleSpec{role}
			}},
			{"unknown-required-work-role", func(obj *catalogv1.WorkflowTemplate) {
				obj.Spec.RequiredWork = []catalogv1.WorkItem{{Key: "calculation", Role: "missing"}}
			}},
			{"invalid-dependency-name", func(obj *catalogv1.WorkflowTemplate) {
				role := worker
				role.DependsOn = []string{"invalid name"}
				obj.Spec.Roles = []catalogv1.RoleSpec{role}
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				obj := original.DeepCopy()
				obj.ObjectMeta = metav1.ObjectMeta{Name: tc.name, Namespace: original.Namespace}
				tc.change(obj)
				if err := kubeClient.Create(t.Context(), obj); !apierrors.IsInvalid(err) {
					t.Fatalf("admission error = %v, want invalid", err)
				}
			})
		}
	})

	t.Run("canonical-enum-values", func(t *testing.T) {
		cases := []struct {
			name   string
			kind   string
			change func(*unstructured.Unstructured)
		}{
			{"agent-provider", "Agent", func(obj *unstructured.Unstructured) {
				mustSetNestedField(t, obj, "Anthropic", "spec", "provider")
			}},
			{"environment-provider", "Environment", func(obj *unstructured.Unstructured) {
				mustSetNestedField(t, obj, "Anthropic", "spec", "provider")
			}},
			{"profile-options", "Profile", func(obj *unstructured.Unstructured) {
				mustSetNestedField(t, obj, "AutoReview", "spec", "review")
				mustSetNestedField(t, obj, "Medium", "spec", "containerSize")
			}},
			{"output-kind", "WorkflowTemplate", func(obj *unstructured.Unstructured) {
				mustSetNestedField(t, obj, map[string]any{"calculation": "JSON"}, "spec", "coordinator", "outputKinds")
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				obj := example[tc.kind].DeepCopy()
				unstructured.RemoveNestedField(obj.Object, "metadata")
				obj.SetNamespace("research")
				obj.SetName(tc.name)
				tc.change(obj)
				if err := kubeClient.Create(t.Context(), obj); err != nil {
					t.Fatalf("canonical enum value rejected: %v", err)
				}
			})
		}
		binding, err := catalog.ResolveProfile(t.Context(), "research", "profile-options")
		if err != nil || binding.Review != "auto_review" || binding.ContainerSize != "medium" {
			t.Fatalf("canonical profile options were not translated: %+v, %v", binding, err)
		}
	})

	t.Run("large-work-list", func(t *testing.T) {
		testLargeWorkList(t, kubeClient)
	})
	t.Run("largest-representable-timeout", func(t *testing.T) {
		var template catalogv1.WorkflowTemplate
		key := client.ObjectKey{Namespace: "research", Name: "sales-calculation"}
		if err := kubeClient.Get(t.Context(), key, &template); err != nil {
			t.Fatal(err)
		}
		template.Spec.Timeout = "9223372036854775807ns"
		if err := kubeClient.Update(t.Context(), &template); err != nil {
			t.Fatalf("admit largest duration: %v", err)
		}
		resolved, err := catalog.Resolve(t.Context(), key.Namespace, key.Name)
		if err != nil || resolved.Timeout != 9223372036854775807 {
			t.Fatalf("resolved timeout=%s, %v", resolved.Timeout, err)
		}
	})

	var profile catalogv1.Profile
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "research", Name: "analyst"}, &profile); err != nil {
		t.Fatal(err)
	}
	profile.Spec.Sandbox.WorkingDirectory = "/"
	if err := kubeClient.Update(ctx, &profile); err != nil {
		t.Fatalf("admission should accept the root directory: %v", err)
	}
	root, err := catalog.Resolve(ctx, "research", "sales-calculation")
	if err != nil || root.Binding.WorkingDirectory != "/" {
		t.Fatalf("catalog root directory = %q, %v", root.Binding.WorkingDirectory, err)
	}

	var agent catalogv1.Agent
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "research", Name: "analyst"}, &agent); err != nil {
		t.Fatal(err)
	}
	agent.Spec.Source.ID = "agent-revised"
	agent.Finalizers = []string{"example.com/hold"}
	if err := kubeClient.Update(ctx, &agent); err != nil {
		t.Fatal(err)
	}
	revised, err := catalog.Resolve(ctx, "research", "sales-calculation")
	if err != nil {
		t.Fatal(err)
	}
	if revised.Binding.AgentID != "agent-revised" || revised.Binding.AgentGeneration != 2 ||
		resolved.Binding.AgentID == revised.Binding.AgentID || resolved.Binding.AgentGeneration != 1 {
		t.Fatal("catalog resolution did not preserve independent snapshots")
	}
	if err := kubeClient.Delete(ctx, &agent); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Resolve(ctx, "research", "sales-calculation"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("deleting agent resolve error = %v", err)
	}
	t.Run("mixed-team", func(t *testing.T) {
		testMixedTeam(t, kubeClient)
	})
}

func testLargeWorkList(t *testing.T, kubeClient client.Client) {
	t.Helper()
	var original catalogv1.WorkflowTemplate
	key := client.ObjectKey{Namespace: "research", Name: "sales-calculation"}
	if err := kubeClient.Get(t.Context(), key, &original); err != nil {
		t.Fatal(err)
	}
	work := make([]catalogv1.WorkItem, 1000)
	for i := range work {
		work[i] = catalogv1.WorkItem{Key: fmt.Sprintf("item-%d", i), Role: "worker"}
	}
	workflow := &catalogv1.WorkflowTemplate{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: "thousand-work-items"},
		Spec: catalogv1.WorkflowTemplateSpec{
			Coordinator:  original.Spec.Coordinator,
			Roles:        []catalogv1.RoleSpec{{Name: "worker", CoordinatorSpec: original.Spec.Coordinator}},
			RequiredWork: work,
			Timeout:      original.Spec.Timeout,
		},
	}
	if err := kubeClient.Create(t.Context(), workflow); err != nil {
		t.Fatal(err)
	}
	got, err := NewCatalog(kubeClient).Resolve(t.Context(), workflow.Namespace, workflow.Name)
	if err != nil || len(got.RequiredWork) != 1000 {
		t.Fatalf("large workflow work items = %d, error = %v", len(got.RequiredWork), err)
	}
	workflow.Spec.RequiredWork = append(workflow.Spec.RequiredWork, catalogv1.WorkItem{Key: "excess", Role: "worker"})
	if err := kubeClient.Update(t.Context(), workflow); !apierrors.IsInvalid(err) {
		t.Fatalf("admission error with 1001 work items = %v, want invalid", err)
	}
}

func mustSetNestedField(t *testing.T, obj *unstructured.Unstructured, value any, path ...string) {
	t.Helper()
	if err := unstructured.SetNestedField(obj.Object, value, path...); err != nil {
		t.Fatal(err)
	}
}

func testMixedTeam(t *testing.T, kubeClient client.Client) {
	t.Helper()
	ctx := t.Context()
	const namespace = "team-research"
	if err := kubeClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
		t.Fatal(err)
	}
	sandboxTemplate := mediatedTemplateFixture()
	sandboxTemplate.SetNamespace(namespace)
	if err := kubeClient.Create(ctx, sandboxTemplate); err != nil {
		t.Fatal(err)
	}
	for _, obj := range loadCatalogFixture(t, "mixed-catalog-admission.yaml") {
		obj.SetNamespace(namespace)
		if err := kubeClient.Create(ctx, obj); err != nil {
			t.Fatalf("apply mixed example %s/%s: %v", obj.GetKind(), obj.GetName(), err)
		}
	}
	catalog := NewCatalog(kubeClient)
	workflow, err := catalog.Resolve(ctx, namespace, "regional-sales-brief")
	if err != nil {
		t.Fatal(err)
	}
	if workflow.Binding.Mode != task.Hosted ||
		workflow.Binding.AgentID != "REPLACE_OPENAI_AGENT_ID" || workflow.Binding.EnvironmentID != "REPLACE_OPENAI_HOSTED_TEMPLATE_ID" ||
		len(workflow.Roles) != 1 || len(workflow.RequiredWork) != 1 || workflow.RequiredWork[0].Key != "north" {
		t.Fatalf("mixed workflow snapshot = %+v", workflow)
	}
	if workflow.Roles[0].CloseAfterResult {
		t.Fatal("worker must stay open by default")
	}
	var template catalogv1.WorkflowTemplate
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: workflow.Name}, &template); err != nil {
		t.Fatal(err)
	}
	template.Spec.Roles[0].CloseAfterResult = true
	if err := kubeClient.Update(ctx, &template); err != nil {
		t.Fatal(err)
	}
	batch, err := catalog.Resolve(ctx, namespace, workflow.Name)
	if err != nil || len(batch.Roles) != 1 || !batch.Roles[0].CloseAfterResult || workflow.Roles[0].CloseAfterResult {
		t.Fatalf("batch policy snapshot = %+v, %v", batch, err)
	}
	analyst, err := catalog.ResolveProfile(ctx, namespace, workflow.Roles[0].ProfileName)
	if err != nil {
		t.Fatal(err)
	}
	if analyst.AgentID != "REPLACE_ANTHROPIC_AGENT_ID" || analyst.EnvironmentID != "REPLACE_ANTHROPIC_ENVIRONMENT_ID" {
		t.Fatalf("mixed role profile = %+v", analyst)
	}
}

func loadCatalogExample(t *testing.T) map[string]*unstructured.Unstructured {
	t.Helper()
	objects := make(map[string]*unstructured.Unstructured, 4)
	for _, obj := range loadCatalogFixture(t, "catalog-admission.yaml") {
		objects[obj.GetKind()] = obj
	}
	for _, kind := range []string{"Agent", "Environment", "Profile", "WorkflowTemplate"} {
		if objects[kind] == nil {
			t.Fatalf("example missing %s", kind)
		}
	}
	return objects
}

func loadCatalogFixture(t *testing.T, filename string) []*unstructured.Unstructured {
	t.Helper()
	file, err := os.Open(filepath.Join("testdata", filename))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	}()
	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	var objects []*unstructured.Unstructured
	for {
		var obj unstructured.Unstructured
		err := decoder.Decode(&obj)
		if errors.Is(err, io.EOF) {
			return objects
		}
		if err != nil {
			t.Fatal(err)
		}
		objects = append(objects, &obj)
	}
}
