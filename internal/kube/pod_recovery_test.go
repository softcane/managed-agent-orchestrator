package kube

import (
	"errors"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestFailedPodRestartFencesDeletionAndKeepsWorkspace(t *testing.T) {
	for _, mutation := range []string{"none", "no intent", "foreign owner", "running", "changed claim"} {
		t.Run(mutation, func(t *testing.T) {
			ctx := t.Context()
			c := testClient(t)
			compute := NewCompute(c)
			record := pvcRecord(t)
			launchCompute(t, compute, &record)
			sandbox := blankSandbox()
			key := client.ObjectKey{Namespace: record.Namespace, Name: record.SandboxName}
			if err := c.Get(ctx, key, sandbox); err != nil {
				t.Fatal(err)
			}
			sandbox.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": sandbox.GetGeneration()}}}
			if err := c.Update(ctx, sandbox); err != nil {
				t.Fatal(err)
			}
			owner := []metav1.OwnerReference{{APIVersion: sandboxGVK.GroupVersion().String(), Kind: sandboxGVK.Kind, Name: record.SandboxName, UID: types.UID(record.SandboxUID), Controller: ptr.To(true)}}
			claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "workspace-" + record.SandboxName, Namespace: record.Namespace, OwnerReferences: owner}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
			if err := c.Create(ctx, claim); err != nil {
				t.Fatal(err)
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: record.SandboxName, Namespace: record.Namespace, Labels: sandbox.GetLabels(), OwnerReferences: owner}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name}}}}}}
			if err := c.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			claim.Status.Phase = corev1.ClaimPending
			if err := c.Status().Update(ctx, claim); err != nil {
				t.Fatal(err)
			}
			if _, err := compute.Ensure(ctx, record); err != nil {
				t.Fatalf("pending workspace treated as lost: %v", err)
			}
			claim.Status.Phase = corev1.ClaimBound
			if err := c.Status().Update(ctx, claim); err != nil {
				t.Fatal(err)
			}
			pod.Status.Phase = corev1.PodFailed
			if err := c.Status().Update(ctx, pod); err != nil {
				t.Fatal(err)
			}
			got, err := compute.Ensure(ctx, record)
			if err != nil || got.Ready || got.FailedPod == nil {
				t.Fatalf("stale Ready hid failed Pod: %+v %v", got, err)
			}
			failed := *got.FailedPod
			record.PodRestarts = []task.FailedPod{failed}
			switch mutation {
			case "no intent":
				record.PodRestarts = nil
			case "foreign owner":
				pod.OwnerReferences[0].UID = "foreign"
				if err := c.Update(ctx, pod); err != nil {
					t.Fatal(err)
				}
			case "running":
				pod.Status.Phase = corev1.PodRunning
				if err := c.Status().Update(ctx, pod); err != nil {
					t.Fatal(err)
				}
			case "changed claim":
				failed.WorkspaceUID = "old-pvc"
				record.PodRestarts = []task.FailedPod{failed}
			}
			err = compute.RestartPod(ctx, record, failed)
			if mutation != "none" {
				if !errors.Is(err, task.ErrConflict) && !errors.Is(err, task.ErrInvalid) {
					t.Fatalf("unsafe restart not rejected: %v", err)
				}
				if err := c.Get(ctx, key, &corev1.Pod{}); err != nil {
					t.Fatal("unsafe restart removed Pod", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = c.Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
				t.Fatal("failed Pod not deleted", err)
			}
			if err = c.Get(ctx, client.ObjectKeyFromObject(claim), &corev1.PersistentVolumeClaim{}); err != nil {
				t.Fatal("restart removed PVC", err)
			}
			pod.ResourceVersion = ""
			pod.UID = ""
			pod.OwnerReferences = owner
			if err = c.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			successor := pod.UID
			if err = compute.RestartPod(ctx, record, failed); err != nil {
				t.Fatal(err)
			}
			if err = c.Get(ctx, key, pod); err != nil || pod.UID != successor {
				t.Fatal("stale restart deleted successor", err)
			}
		})
	}
}
