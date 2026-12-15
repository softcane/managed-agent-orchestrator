package kube

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestComputeDiagnosesOwnedPodWhileSandboxIsUnready(t *testing.T) {
	tests := []struct {
		name   string
		status corev1.PodStatus
		issue  task.SandboxIssue
	}{
		{"bad image", waitingPod("ImagePullBackOff", "image registry credentials: fixture-sensitive-value"), task.SandboxImagePullFailed},
		{"missing secret", waitingPod("CreateContainerConfigError", "secret fixture-sensitive-value not found"), task.SandboxContainerConfigError},
		{"failed startup", waitingPod("CrashLoopBackOff", "startup output fixture-sensitive-value"), task.SandboxContainerStartFailed},
		{"unrecognized reason", waitingPod("fixture-sensitive-value", "arbitrary status"), task.SandboxNotReady},
		{"unschedulable", corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "fixture-sensitive-value"}}}, task.SandboxUnschedulable},
		{"running before Sandbox Ready", corev1.PodStatus{Phase: corev1.PodRunning}, task.SandboxNotReady},
		{"terminated", corev1.PodStatus{Phase: corev1.PodFailed, Message: "fixture-sensitive-value"}, task.SandboxContainerTerminated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			c := testClient(t)
			compute := NewCompute(c)
			record := testRecord()
			launchCompute(t, compute, &record)
			desired, err := resourcesFor(record)
			if err != nil {
				t.Fatal(err)
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: record.Namespace,
				Name:      "foreign",
				Labels:    desired.sandbox.GetLabels(),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: sandboxGVK.GroupVersion().String(), Kind: sandboxGVK.Kind,
					Name: record.SandboxName, UID: "foreign", Controller: ptr.To(true),
				}},
			}}
			if err := c.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			pod.Status = tt.status
			if err := c.Status().Update(ctx, pod); err != nil {
				t.Fatal(err)
			}
			if got, err := compute.Ensure(ctx, record); err != nil || got.Issue != task.SandboxPodPending || got.Ready {
				t.Fatalf("foreign Pod supplied readiness or diagnosis: %+v, %v", got, err)
			}
			pod.ObjectMeta = metav1.ObjectMeta{
				Namespace:       record.Namespace,
				Name:            "owned",
				Labels:          desired.sandbox.GetLabels(),
				OwnerReferences: slices.Clone(pod.OwnerReferences),
			}
			pod.OwnerReferences[0].UID = types.UID(record.SandboxUID)
			if err := c.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			pod.Status = tt.status
			if err := c.Status().Update(ctx, pod); err != nil {
				t.Fatal(err)
			}
			got, err := compute.Ensure(ctx, record)
			if err != nil || got.Issue != tt.issue || got.Ready || got.UID != record.SandboxUID {
				t.Fatalf("unexpected sandbox observation: %+v, %v", got, err)
			}
		})
	}
}

func waitingPod(reason, message string) corev1.PodStatus {
	return corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
		Name:  "worker",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}},
	}}}
}

func TestComputeClassifiesForbiddenCreate(t *testing.T) {
	const secret = "fixture-sensitive-value"
	base, ok := testClient(t).(client.WithWatch)
	if !ok {
		t.Fatal("fixture does not implement the watch client")
	}
	ctx := t.Context()
	record := testRecord()
	compute := NewCompute(base)
	for range 2 {
		observation, err := compute.Ensure(ctx, record)
		if err != nil {
			t.Fatal(err)
		}
		saveObservation(&record, observation)
	}
	wrapped := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Group: sandboxGVK.Group, Resource: "sandboxes"}, secret, errors.New(secret))
		},
	})
	got, err := NewCompute(wrapped).Ensure(ctx, record)
	if !errors.Is(err, task.ErrConflict) || got.Issue != task.SandboxCreateForbidden || got.Ready ||
		strings.Contains(err.Error(), secret) {
		t.Fatalf("unsafe or incorrect create diagnosis: %+v, %v", got, err)
	}
}
