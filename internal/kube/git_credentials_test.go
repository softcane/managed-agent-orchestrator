package kube

import (
	"errors"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
)

func TestWorkspaceInitProjectsOnlyAssignedGitCredentialKeys(t *testing.T) {
	record := testRecord()
	source := mediatedTemplateFixture()
	podSpec, _, _ := unstructured.NestedMap(source.Object, "spec", "podTemplate", "spec")
	containers, _, _ := unstructured.NestedSlice(podSpec, "containers")
	connector := containers[0].(map[string]any)
	connector["workingDir"] = "/workspace"
	connector["volumeMounts"] = []any{map[string]any{"name": "workspace", "mountPath": "/workspace"}}
	connector["env"] = []any{
		secretEnvValue("ANTHROPIC_WORK_SECRET", task.SecretReference{Name: "active-work", Key: "secret"}),
		envValue("GIT_SSL_CAINFO", "/etc/git-trust/ca.pem"),
	}
	podSpec["volumes"] = []any{map[string]any{"name": "workspace", "emptyDir": map[string]any{}}}
	record.Attempt = 2
	record.Workflow.Repositories = map[string]task.RepositoryCheckout{
		"app":  {URL: "https://github.com/team/app.git", BaseRef: "main", Access: task.RepositoryWrite, CredentialRef: &task.SecretReference{Name: "app-auth", Key: "git-token"}},
		"docs": {URL: "https://github.com/team/docs.git", BaseRef: "main", Access: task.RepositoryRead},
	}
	if err := configureWorkspaceInit(record, podSpec, connector, "active-work"); err != nil {
		t.Fatal(err)
	}
	initContainers, _, _ := unstructured.NestedSlice(podSpec, "initContainers")
	if len(initContainers) != 1 {
		t.Fatalf("init container count=%d", len(initContainers))
	}
	init := initContainers[0].(map[string]any)
	if want := []any{"/workspace", "true"}; !reflect.DeepEqual(init["args"], want) {
		t.Fatalf("bootstrap arguments=%v", init["args"])
	}
	if !reflect.DeepEqual(init["volumeMounts"], connector["volumeMounts"]) {
		t.Fatal("bootstrap and connector do not share mounts")
	}
	env, _, _ := unstructured.NestedSlice(init, "env")
	if len(env) != 2 || env[0].(map[string]any)["name"] != workspaceio.RepositoriesEnv || env[1].(map[string]any)["name"] != "GIT_SSL_CAINFO" {
		t.Fatalf("unexpected bootstrap environment entries")
	}
	volumes, _, _ := unstructured.NestedSlice(podSpec, "volumes")
	if len(volumes) != 2 {
		t.Fatalf("volume count=%d", len(volumes))
	}
	sources, _, _ := unstructured.NestedSlice(volumes[1].(map[string]any), "projected", "sources")
	expected := []any{map[string]any{"secret": map[string]any{"name": "app-auth", "items": []any{map[string]any{"key": "git-token", "path": "app"}}}}}
	if !reflect.DeepEqual(sources, expected) {
		t.Fatalf("projected credential keys=%v", sources)
	}
	for _, secret := range []string{"active-work", record.Workflow.Binding.CredentialRef.Name} {
		checkout := record.Workflow.Repositories["app"]
		checkout.CredentialRef = &task.SecretReference{Name: secret, Key: "git-token"}
		record.Workflow.Repositories["app"] = checkout
		if _, _, err := gitCredentialProjection(record, record.Workflow.Repositories, "active-work"); !errors.Is(err, task.ErrInvalid) {
			t.Fatalf("credential projection accepts provider Secret %q: %v", secret, err)
		}
	}
	if err := validateGitWorkspaceMounts(nil, nil, "/workspace"); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("missing shared workspace storage accepted: %v", err)
	}
}

func TestRepositoryInitMountPaths(t *testing.T) {
	for _, tt := range []struct {
		name         string
		dynamicMount string
		noCheckout   bool
		wantInvalid  bool
	}{
		{name: "workspace", dynamicMount: "workspace", wantInvalid: true},
		{name: "other volume", dynamicMount: "cache", wantInvalid: true},
		{name: "fixed paths"},
		{name: "connector only", dynamicMount: "workspace", noCheckout: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := testRecord()
			r.Workflow.Repositories = nil
			if !tt.noCheckout {
				r.Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {BaseRef: "main"}}
			}
			var mounts []any
			for _, name := range []string{"workspace", "cache"} {
				mount := map[string]any{"name": name, "mountPath": "/" + name}
				if name == tt.dynamicMount {
					mount["subPathExpr"] = "$(SLOT)"
				} else {
					mount["subPath"] = "fixed"
				}
				mounts = append(mounts, mount)
			}
			pod := map[string]any{}
			connector := map[string]any{"workingDir": "/workspace", "volumeMounts": mounts, "env": []any{envValue("SLOT", "one")}}
			err := configureWorkspaceInit(r, pod, connector, "work")
			if tt.wantInvalid {
				if !errors.Is(err, task.ErrInvalid) || pod["initContainers"] != nil {
					t.Fatalf("expected rejection before creating init container, got %v", err)
				}
			} else if err != nil || (pod["initContainers"] != nil) == tt.noCheckout {
				t.Fatalf("unexpected init configuration, err=%v", err)
			}
		})
	}
}
