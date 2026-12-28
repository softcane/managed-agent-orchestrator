package kube

import (
	"context"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type retainedPauseStore struct {
	task.Store
	record task.Record
}

func (s *retainedPauseStore) Get(context.Context, string, string) (task.Record, error) {
	return s.record, nil
}
func (s *retainedPauseStore) Save(_ context.Context, r task.Record, revision int64) (task.Record, error) {
	if s.record.Revision != revision {
		return task.Record{}, task.ErrConflict
	}
	r.Revision++
	s.record = r
	return r, nil
}
func (*retainedPauseStore) TryLock(context.Context, string) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}

type retainedPauseRuntime struct {
	task.QueueRuntime
	task.Runtime
	stopped bool
}

func (*retainedPauseRuntime) ValidateBinding(task.Binding) error { return nil }
func (r *retainedPauseRuntime) Close(context.Context, task.CreateRequest, string) error {
	r.stopped = true
	return nil
}
func (*retainedPauseRuntime) StopWork(context.Context, task.Binding, task.Claim) error { return nil }

func TestRetainedAnthropicWorkspaceCanDeleteItsOwnedKubernetesResources(t *testing.T) {
	c := testClient(t)
	compute := NewCompute(c)
	record := testRecord()
	record.ExecutionBackend = "temporal"
	record.Deadline = time.Now().Add(time.Hour)
	record.State = task.Running
	record.ClaimAttempted = true
	launchCompute(t, compute, &record)
	desired, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	store := &retainedPauseStore{record: record}
	runtime := &retainedPauseRuntime{}
	engine, err := task.NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	verify := func(context.Context) error {
		if runtime.stopped {
			return task.ErrConflict
		}
		return nil
	}
	if err := engine.SuspendWorkspace(t.Context(), record.Namespace, record.ID, func(context.Context) (int64, error) { return 1, nil }, verify); err != nil {
		t.Fatal(err)
	}
	if !store.record.ResourcesRetained || store.record.PauseStage != task.PauseRetained {
		t.Fatal("late edits did not retain the sandbox")
	}
	for range 6 {
		if err := engine.PurgeRetained(t.Context(), record.Namespace, record.ID); err != nil {
			t.Fatal(err)
		}
		if !store.record.ResourcesRetained {
			break
		}
	}
	if store.record.ResourcesRetained {
		t.Fatal("explicit purge cannot remove retained Anthropic workspace")
	}
	for _, obj := range []client.Object{blankSandbox(), &networkingv1.NetworkPolicy{}, &corev1.Secret{}} {
		name := desired.sandbox.GetName()
		if _, ok := obj.(*corev1.Secret); ok {
			name = desired.secret.Name
		}
		if err := c.Get(t.Context(), client.ObjectKey{Namespace: record.Namespace, Name: name}, obj); !apierrors.IsNotFound(err) {
			t.Fatal("owned Kubernetes resource survived confirmed purge")
		}
	}
	if store.record.Claim.Secret != "" {
		t.Fatal("cleanup retained the private work secret after resource deletion")
	}
}

func (*retainedPauseRuntime) Capabilities(task.Binding) task.Capabilities {
	return task.Capabilities{Queue: true, Cancellation: true, Recovery: true}
}
