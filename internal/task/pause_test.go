package task

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type pauseRuntime struct {
	testRuntime
	stopWriter func() error
}

func (r *pauseRuntime) Close(ctx context.Context, req CreateRequest, session string) error {
	if r.stopWriter != nil {
		if err := r.stopWriter(); err != nil {
			return err
		}
	}
	return r.testRuntime.Close(ctx, req, session)
}

func pauseStore() *testStore {
	r := executionRecord()
	r.Workflow.Binding.Mode = OrchestratorManaged
	r.ComputeAttempted = true
	r.SandboxUID = "owned"
	return &testStore{record: r}
}

func allowPause(context.Context) (int64, error) { return 7, nil }

func TestWorkspacePausePreservesWriteDuringProviderShutdown(t *testing.T) {
	t.Parallel()
	store := pauseStore()
	privateOwnershipEvidence := store.record.Claim.Secret
	file := filepath.Join(t.TempDir(), "late-edit")
	beforeStop := func() error {
		if store.record.PauseStage != PauseStopping || !store.record.StopRequested {
			t.Fatal("provider stopped before saving pause intent")
		}
		return os.WriteFile(file, []byte("unpublished work"), 0600)
	}
	runtime := &pauseRuntime{stopWriter: beforeStop}
	compute := &testCompute{removed: true}
	e, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	verify := func(context.Context) error {
		_, err := os.Stat(file)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		return ErrConflict
	}
	ctx := t.Context()
	ns, id := store.record.Namespace, store.record.ID
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Closed || !store.record.ResourcesRetained || store.record.PauseStage != PauseRetained ||
		store.record.Reason != PauseWorkspaceRetainedReason || store.record.Claim.Secret != privateOwnershipEvidence || compute.deletes != 0 ||
		runtime.closes != 1 || runtime.stops != 1 {
		t.Fatal("late edits must retain compute after verified native shutdown")
	}
	work, err := os.ReadFile(file)
	if err != nil || string(work) != "unpublished work" {
		t.Fatalf("unpublished work lost: %q, %v", work, err)
	}
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); err != nil || compute.deletes != 0 {
		t.Fatalf("retry deleted held compute: %v", err)
	}
	if err := e.PurgeRetained(ctx, ns, id); err != nil || compute.deletes != 1 || store.record.ResourcesRetained ||
		runtime.closes != 1 || !store.record.PurgeRequested {
		t.Fatalf("explicit purge did not remove retained compute independently: %v", err)
	}
}

func TestWorkspacePauseRetriesCleanDeleteWithoutReopeningWorkspace(t *testing.T) {
	t.Parallel()
	store := pauseStore()
	runtime := &pauseRuntime{}
	compute := &testCompute{}
	e, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	checks := 0
	verify := func(context.Context) error {
		checks++
		switch checks {
		case 1:
			if runtime.closes != 0 || compute.deletes != 0 {
				t.Fatal("live preflight must precede any shutdown")
			}
		case 2:
			if store.record.PauseStage != PauseVerifying || runtime.closes != 1 || runtime.stops != 1 || compute.deletes != 0 {
				t.Fatal("authoritative Git check must follow confirmed native stop and precede delete")
			}
		default:
			t.Fatal("paused delete retry reopened the workspace")
		}
		return nil
	}
	ctx := t.Context()
	ns, id := store.record.Namespace, store.record.ID
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); err != nil {
		t.Fatal(err)
	}
	if store.record.PauseStage != PauseDeleting || compute.deletes != 1 || store.record.State == Closed {
		t.Fatal("first cleanup attempt should persist deletion authority and wait for confirmation")
	}
	compute.removed = true
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Closed || store.record.ResourcesRetained || checks != 2 || compute.deletes != 2 || runtime.closes != 1 {
		t.Fatal("retry must close deleted compute using saved shutdown and Git evidence")
	}
}

func TestWorkspacePauseDirtyPreflightAndSupersedingResumeLeaveWriterLive(t *testing.T) {
	t.Parallel()
	store := pauseStore()
	runtime := &pauseRuntime{}
	compute := &testCompute{removed: true}
	e, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ns, id := store.record.Namespace, store.record.ID
	verify := func(context.Context) error { return ErrConflict }
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); !errors.Is(err, ErrConflict) {
		t.Fatalf("dirty preflight was accepted: %v", err)
	}
	resumed := false
	authorize := func(context.Context) (int64, error) {
		if resumed {
			return 0, ErrConflict
		}
		return 8, nil
	}
	verify = func(context.Context) error {
		resumed = true
		return nil
	}
	if err := e.SuspendWorkspace(ctx, ns, id, authorize, verify); !errors.Is(err, ErrConflict) {
		t.Fatalf("superseding resume was ignored: %v", err)
	}
	if store.record.StopRequested || store.record.PauseStage != "" || store.record.State != Running ||
		runtime.closes != 0 || compute.deletes != 0 {
		t.Fatal("blocked pause or superseding resume interrupted the original writer")
	}
}

func TestWorkspacePauseWaitsForNativeStopReadback(t *testing.T) {
	t.Parallel()
	store := pauseStore()
	runtime := &pauseRuntime{testRuntime: testRuntime{closeErr: ErrUnavailable}}
	compute := &testCompute{removed: true}
	e, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	checks := 0
	verify := func(context.Context) error {
		checks++
		return nil
	}
	ctx := t.Context()
	ns, id := store.record.Namespace, store.record.ID
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("ambiguous native stop was accepted: %v", err)
	}
	if checks != 1 || compute.deletes != 0 || store.record.PauseStage != PauseStopping {
		t.Fatal("pause advanced while the provider could still write")
	}
	runtime.closeErr = nil
	if err := e.SuspendWorkspace(ctx, ns, id, allowPause, verify); err != nil {
		t.Fatal(err)
	}
	if checks != 2 || compute.deletes != 1 || store.record.State != Closed {
		t.Fatal("confirmed stop retry did not verify Git and remove clean compute")
	}
}
