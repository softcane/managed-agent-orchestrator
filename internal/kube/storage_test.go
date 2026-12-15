package kube

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func pvcTemplateFixture(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	obj := mediatedTemplateFixture()
	claims := []any{map[string]any{
		"metadata": map[string]any{"name": "workspace"},
		"spec": map[string]any{
			"storageClassName": "standard", "volumeMode": "Filesystem",
			"accessModes": []any{"ReadWriteOnce"},
			"resources":   map[string]any{"requests": map[string]any{"storage": "1Gi"}},
		},
	}}
	if err := unstructured.SetNestedSlice(obj.Object, claims, "spec", "volumeClaimTemplates"); err != nil {
		t.Fatal(err)
	}
	containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "podTemplate", "spec", "containers")
	containers[0].(map[string]any)["volumeMounts"] = []any{map[string]any{"name": "workspace", "mountPath": "/workspace"}}
	if err := unstructured.SetNestedSlice(obj.Object, containers, "spec", "podTemplate", "spec", "containers"); err != nil {
		t.Fatal(err)
	}
	return obj
}

func pvcRecord(t *testing.T) task.Record {
	t.Helper()
	record := testRecord()
	snapshot, err := json.Marshal(pvcTemplateFixture(t).Object["spec"])
	if err != nil {
		t.Fatal(err)
	}
	record.Workflow.Binding.TemplateSpec = string(snapshot)
	return record
}

func TestWorkspaceClaimCleanupWaitsForGarbageCollection(t *testing.T) {
	c := testClient(t)
	compute := NewCompute(c)
	record := pvcRecord(t)
	launchCompute(t, compute, &record)
	desired, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "workspace-" + record.SandboxName, Namespace: record.Namespace,
	}}
	if err := c.Create(t.Context(), claim); err != nil {
		t.Fatal(err)
	}
	// This also represents an orphan: a leftover name cannot be adopted or deleted.
	if done, err := compute.Delete(t.Context(), record); done || err != nil {
		t.Fatal(done, err)
	}
	for range 2 {
		if done, err := NewCompute(c).Delete(t.Context(), record); done || !errors.Is(err, task.ErrUnavailable) {
			t.Fatalf("cleanup ignored leftover claim: %v, %v", done, err)
		}
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(desired.policy), &networkingv1.NetworkPolicy{}); err != nil {
		t.Fatal("policy removed while workspace remained", err)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(claim), claim); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(t.Context(), claim); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		done, err := compute.Delete(t.Context(), record)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			return
		}
	}
	t.Fatal("cleanup did not finish after claim disappeared")
}

func TestWorkspaceClaimOwnershipBeforeAccess(t *testing.T) {
	for _, mutation := range []string{"valid", "missing", "foreign", "unbound", "terminating", "redirected"} {
		t.Run(mutation, func(t *testing.T) {
			c := testClient(t)
			record := pvcRecord(t)
			launchCompute(t, NewCompute(c), &record)
			desired, err := resourcesFor(record)
			if err != nil {
				t.Fatal(err)
			}
			desired.sandbox.SetUID(types.UID(record.SandboxUID))
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "workspace-" + record.SandboxName, Namespace: record.Namespace,
					OwnerReferences: []metav1.OwnerReference{{APIVersion: sandboxGVK.GroupVersion().String(), Kind: sandboxGVK.Kind,
						Name: record.SandboxName, UID: types.UID(record.SandboxUID), Controller: ptr.To(true)}}},
				Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			}
			pod := &corev1.Pod{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name},
			}}}}}
			switch mutation {
			case "foreign":
				claim.OwnerReferences[0].UID = "foreign"
			case "unbound":
				claim.Status.Phase = corev1.ClaimPending
			case "terminating":
				claim.Finalizers = []string{"fixture/hold"}
			case "redirected":
				pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "shared"
			}
			if mutation != "missing" {
				if err := c.Create(t.Context(), claim); err != nil {
					t.Fatal(err)
				}
			}
			if mutation == "terminating" {
				if err := c.Delete(t.Context(), claim); err != nil {
					t.Fatal(err)
				}
			}
			err = verifyWorkspaceClaim(t.Context(), c, desired.sandbox, pod)
			if (err == nil) != (mutation == "valid") {
				t.Fatalf("claim access = %v", err)
			}
		})
	}
}

func TestDedicatedWorkspaceClaimIsFrozenAndRendered(t *testing.T) {
	source := pvcTemplateFixture(t)
	if err := validateMediatedTemplate(source, "worker"); err != nil {
		t.Fatalf("dedicated workspace rejected: %v", err)
	}
	record := testRecord()
	snapshot, err := json.Marshal(source.Object["spec"])
	if err != nil {
		t.Fatal(err)
	}
	record.Workflow.Binding.TemplateSpec = string(snapshot)
	desired, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	claims, found, err := unstructured.NestedSlice(desired.sandbox.Object, "spec", "volumeClaimTemplates")
	if err != nil || !found || len(claims) != 1 {
		t.Fatalf("dedicated claim missing from Sandbox: %v", err)
	}
	claim := claims[0].(map[string]any)
	class, _, _ := unstructured.NestedString(claim, "spec", "storageClassName")
	size, _, _ := unstructured.NestedString(claim, "spec", "resources", "requests", "storage")
	if class != "standard" || size != "1Gi" {
		t.Fatal("claim configuration changed")
	}
	// Rendering and source edits must not mutate the accepted snapshot.
	source.Object["spec"] = map[string]any{}
	again, err := resourcesFor(record)
	desired.sandbox.SetUID("sandbox")
	if err != nil || !sandboxMatches(desired.sandbox, again.sandbox, "sandbox") {
		t.Fatalf("frozen claim changed: %v", err)
	}
}

func TestDedicatedWorkspaceRejectsStorageBypasses(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(map[string]any, map[string]any, map[string]any)
	}{
		{"existing-pv", func(c, _, _ map[string]any) { c["volumeName"] = "shared" }},
		{"selector", func(c, _, _ map[string]any) { c["selector"] = map[string]any{} }},
		{"clone", func(c, _, _ map[string]any) {
			c["dataSource"] = map[string]any{"kind": "PersistentVolumeClaim", "name": "shared"}
		}},
		{"cross-namespace-source", func(c, _, _ map[string]any) {
			c["dataSourceRef"] = map[string]any{"kind": "PersistentVolumeClaim", "name": "shared", "namespace": "other"}
		}},
		{"driver-attributes", func(c, _, _ map[string]any) { c["volumeAttributesClassName"] = "custom" }},
		{"shared-mode", func(c, _, _ map[string]any) { c["accessModes"] = []any{"ReadWriteMany"} }},
		{"multiple-modes", func(c, _, _ map[string]any) { c["accessModes"] = []any{"ReadWriteOnce", "ReadOnlyMany"} }},
		{"block-mode", func(c, _, _ map[string]any) { c["volumeMode"] = "Block" }},
		{"default-class", func(c, _, _ map[string]any) { delete(c, "storageClassName") }},
		{"empty-class", func(c, _, _ map[string]any) { c["storageClassName"] = "" }},
		{"invalid-class", func(c, _, _ map[string]any) { c["storageClassName"] = "Bad/Class" }},
		{"zero-size", func(c, _, _ map[string]any) {
			c["resources"] = map[string]any{"requests": map[string]any{"storage": "0"}}
		}},
		{"negative-size", func(c, _, _ map[string]any) {
			c["resources"] = map[string]any{"requests": map[string]any{"storage": "-1Gi"}}
		}},
		{"invalid-size", func(c, _, _ map[string]any) {
			c["resources"] = map[string]any{"requests": map[string]any{"storage": "nope"}}
		}},
		{"extra-resource", func(c, _, _ map[string]any) {
			c["resources"] = map[string]any{"requests": map[string]any{"storage": "1Gi", "cpu": "1"}}
		}},
		{"subpath", func(_, _, mount map[string]any) { mount["subPath"] = "shared" }},
		{"subpath-expression", func(_, _, mount map[string]any) { mount["subPathExpr"] = "$(POD)" }},
		{"read-only", func(_, _, mount map[string]any) { mount["readOnly"] = true }},
		{"wrong-mount", func(_, _, mount map[string]any) { mount["mountPath"] = "/data" }},
		{"mount-propagation", func(_, _, mount map[string]any) { mount["mountPropagation"] = "Bidirectional" }},
		{"claim-override", func(_, pod, _ map[string]any) {
			pod["volumes"] = []any{map[string]any{"name": "workspace", "emptyDir": map[string]any{}}}
		}},
		{"existing-claim", func(_, pod, _ map[string]any) {
			pod["volumes"] = []any{map[string]any{"name": "other", "persistentVolumeClaim": map[string]any{"claimName": "shared"}}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj := pvcTemplateFixture(t)
			root := obj.Object["spec"].(map[string]any)
			spec := root["volumeClaimTemplates"].([]any)[0].(map[string]any)["spec"].(map[string]any)
			pod := root["podTemplate"].(map[string]any)["spec"].(map[string]any)
			mount := pod["containers"].([]any)[0].(map[string]any)["volumeMounts"].([]any)[0].(map[string]any)
			tt.mutate(spec, pod, mount)
			if err := validateMediatedTemplate(obj, "worker"); err == nil {
				t.Fatal("unsafe storage admitted")
			}
		})
	}
	for _, mode := range []string{"ReadWriteOnce", "ReadWriteOncePod"} {
		t.Run(mode, func(t *testing.T) {
			obj := pvcTemplateFixture(t)
			spec := obj.Object["spec"].(map[string]any)["volumeClaimTemplates"].([]any)[0].(map[string]any)["spec"].(map[string]any)
			spec["accessModes"] = []any{mode}
			spec["storageClassName"] = "qualified-csi"
			spec["resources"] = map[string]any{"requests": map[string]any{"storage": "8Gi"}}
			delete(spec, "volumeMode")
			if err := validateMediatedTemplate(obj, "worker"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDedicatedWorkspaceRejectsClaimShapeAndMountAmbiguity(t *testing.T) {
	for _, mutation := range []string{"malformed-list", "multiple-claims", "foreign-name", "annotations", "labels", "namespace", "missing-mount", "duplicate-mount", "nested-mount"} {
		t.Run(mutation, func(t *testing.T) {
			obj := pvcTemplateFixture(t)
			spec := obj.Object["spec"].(map[string]any)
			claims := spec["volumeClaimTemplates"].([]any)
			metadata := claims[0].(map[string]any)["metadata"].(map[string]any)
			pod := spec["podTemplate"].(map[string]any)["spec"].(map[string]any)
			container := pod["containers"].([]any)[0].(map[string]any)
			switch mutation {
			case "malformed-list":
				spec["volumeClaimTemplates"] = "invalid"
			case "multiple-claims":
				spec["volumeClaimTemplates"] = append(claims, claims[0])
			case "foreign-name":
				metadata["name"] = "shared"
			case "annotations":
				metadata["annotations"] = map[string]any{"volume.kubernetes.io/selected-node": "other"}
			case "labels":
				metadata["labels"] = map[string]any{"agents.x-k8s.io/adoptable": "true"}
			case "namespace":
				metadata["namespace"] = "other"
			case "missing-mount":
				delete(container, "volumeMounts")
			case "duplicate-mount":
				container["volumeMounts"] = append(container["volumeMounts"].([]any), container["volumeMounts"].([]any)[0])
			case "nested-mount":
				container["volumeMounts"] = append(container["volumeMounts"].([]any), map[string]any{"name": "other", "mountPath": "/workspace/nested"})
			}
			if err := validateMediatedTemplate(obj, "worker"); err == nil {
				t.Fatal("ambiguous storage admitted")
			}
		})
	}
}
