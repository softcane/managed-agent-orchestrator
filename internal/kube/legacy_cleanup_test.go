package kube

import (
	"context"
	"errors"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestLegacyCleanupRequiresEveryComputeResourceAbsent(t *testing.T) {
	tests := []struct {
		name       string
		sandboxUID string
		present    func(computeResources) client.Object
	}{
		{name: "all absent"},
		{name: "sandbox", present: func(resources computeResources) client.Object { return resources.sandbox }},
		{name: "network policy", present: func(resources computeResources) client.Object { return resources.policy }},
		{name: "work secret", present: func(resources computeResources) client.Object { return resources.secret }},
		{name: "pod with task label", present: func(resources computeResources) client.Object {
			return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: resources.sandbox.GetNamespace(), Name: "pod", Labels: resources.sandbox.GetLabels(),
			}}
		}},
		{name: "pod with deterministic sandbox owner name", present: func(resources computeResources) client.Object {
			return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: resources.sandbox.GetNamespace(), Name: "pod",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: sandboxGVK.GroupVersion().String(), Kind: sandboxGVK.Kind,
					Name: resources.sandbox.GetName(), UID: "previous-sandbox-uid", Controller: ptr.To(true),
				}},
			}}
		}},
		{name: "pod with pinned sandbox owner UID", sandboxUID: "pinned-sandbox-uid", present: func(resources computeResources) client.Object {
			return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: resources.sandbox.GetNamespace(), Name: "pod",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: sandboxGVK.GroupVersion().String(), Kind: sandboxGVK.Kind,
					Name: "inconsistent-name", UID: "pinned-sandbox-uid", Controller: ptr.To(true),
				}},
			}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			record := testRecord()
			record.Claim.Secret = ""
			record.SandboxUID = tt.sandboxUID
			resources, err := resourcesFor(record)
			if err != nil {
				t.Fatal(err)
			}
			base, ok := testClient(t).(client.WithWatch)
			if !ok {
				t.Fatal("fixture does not implement the watch client")
			}
			if tt.present != nil {
				obj := tt.present(resources)
				// Keep reusable or foreign objects intact even when they occupy an
				// exact task-owned name.
				if _, pod := obj.(*corev1.Pod); !pod {
					obj.SetLabels(map[string]string{"fixture": "existing"})
				}
				if err := base.Create(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			wrapped := interceptor.NewClient(base, interceptor.Funcs{
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					t.Fatal("legacy cleanup attempted deletion")
					return nil
				},
				Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
					t.Fatal("legacy cleanup attempted creation")
					return nil
				},
			})
			done, err := NewCompute(wrapped).Delete(ctx, record)
			if tt.present == nil {
				if !done || err != nil {
					t.Fatalf("absent resources did not settle legacy cleanup: %t, %v", done, err)
				}
			} else if done || !errors.Is(err, task.ErrConflict) {
				t.Fatalf("present resource did not fence legacy cleanup: %t, %v", done, err)
			}
		})
	}
}

func TestLegacyCleanupRequiresPodObservation(t *testing.T) {
	record := testRecord()
	record.Claim.Secret = ""
	base, ok := testClient(t).(client.WithWatch)
	if !ok {
		t.Fatal("fixture does not implement the watch client")
	}
	wrapped := interceptor.NewClient(base, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("private API server diagnostic")
		},
	})
	done, err := NewCompute(wrapped).Delete(t.Context(), record)
	if done || !errors.Is(err, task.ErrUnavailable) || err.Error() != "task: dependency unavailable: observe sandbox Pods" {
		t.Fatalf("unsafe or incorrect failed absence check: %t, %v", done, err)
	}
}
