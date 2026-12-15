package kube

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func mediatedTemplateFixture() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"networkPolicyManagement": "Managed",
			"networkPolicy":           map[string]any{"egress": []any{}},
			"podTemplate": map[string]any{"spec": map[string]any{
				"automountServiceAccountToken": false,
				"securityContext":              map[string]any{"runAsNonRoot": true},
				"containers": []any{map[string]any{
					"name": "worker", "image": "fixture",
					"env":             []any{map[string]any{"name": "MAO_POD_UID", "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.uid"}}}},
					"securityContext": map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []any{"ALL"}}},
				}},
			}},
		},
	}}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Kind: "SandboxTemplate"})
	obj.SetName("analyst-sandbox")
	obj.SetNamespace("research")
	return obj
}

func TestMediationRejectsBroadNetworkAndCredentialMounts(t *testing.T) {
	for _, tt := range []struct {
		name  string
		path  []string
		value any
	}{
		{"reserved-runtime", []string{"spec", "podTemplate", "spec", "containers"}, []any{map[string]any{
			"name": "worker", "image": "fixture", "env": []any{map[string]any{"name": "MAO_POD_UID", "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.uid"}}}, map[string]any{"name": "ANTHROPIC_WORK_SECRET", "value": "not-allowed"}}, "securityContext": map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []any{"ALL"}}},
		}}},
		{"persistent-claims", []string{"spec", "volumeClaimTemplates"}, []any{map[string]any{"metadata": map[string]any{"name": "workspace"}}}},
		{"unmanaged", []string{"spec", "networkPolicyManagement"}, "Unmanaged"},
		{"all-egress", []string{"spec", "networkPolicy", "egress"}, []any{map[string]any{}}},
		{"universal-cidr", []string{"spec", "networkPolicy", "egress"}, []any{map[string]any{"to": []any{map[string]any{"ipBlock": map[string]any{"cidr": "0.0.0.0/0"}}}}}},
		{"service-account", []string{"spec", "podTemplate", "spec", "automountServiceAccountToken"}, true},
		{"host-network", []string{"spec", "podTemplate", "spec", "hostNetwork"}, true},
		{"secret-volume", []string{"spec", "podTemplate", "spec", "volumes"}, []any{map[string]any{"name": "leak", "secret": map[string]any{"secretName": "downstream"}}}},
		{"host-path", []string{"spec", "podTemplate", "spec", "volumes"}, []any{map[string]any{"name": "leak", "hostPath": map[string]any{"path": "/"}}}},
		{"init-container", []string{"spec", "podTemplate", "spec", "initContainers"}, []any{map[string]any{"name": "init", "image": "fixture"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			obj := mediatedTemplateFixture()
			if err := validateMediatedTemplate(obj, "worker"); err != nil {
				t.Fatal(err)
			}
			if err := unstructured.SetNestedField(obj.Object, tt.value, tt.path...); err != nil {
				t.Fatal(err)
			}
			if err := validateMediatedTemplate(obj, "worker"); err == nil {
				t.Fatal("template bypass accepted")
			}
		})
	}
}
