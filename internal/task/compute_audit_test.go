package task

import (
	"context"
	"errors"
	"testing"
)

type queuedCleanupRuntime struct {
	*inspectionRuntime
	stopErr    error
	unverified bool
}

func (r *queuedCleanupRuntime) VerifyRetiredClaim(_ context.Context, b Binding, claim Claim) (bool, error) {
	return !r.unverified && b.EnvironmentID == "environment" && r.closes == 1 && r.stops == 1 && claim == r.store.record.Claim, nil
}

func (r *queuedCleanupRuntime) StopWork(_ context.Context, _ Binding, claim Claim) error {
	r.stops++
	if claim != r.store.record.Claim || claim.ID != "queued" || claim.Secret != "" {
		return ErrConflict
	}
	return r.stopErr
}

func TestCancellationBeforeFirstPoll(t *testing.T) {
	for _, tc := range []struct {
		name       string
		found      bool
		stopErr    error
		unverified bool
		want       State
	}{
		{"verified", true, nil, false, Closed},
		{"missing terminal readback", true, nil, true, Held},
		{"missing identity", false, nil, false, Held},
		{"unconfirmed stop", true, ErrUnknown, false, Held},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := executionRecord()
			record.State = Claiming
			record.Workflow.Binding.EnvironmentID = "environment"
			record.ClaimAttempted = false
			record.Claim = Claim{}
			record.StopRequested = true
			store := &testStore{record: record}
			runtime := &queuedCleanupRuntime{inspectionRuntime: &inspectionRuntime{
				testRuntime: &testRuntime{}, store: store, found: tc.found,
				claim: Claim{ID: "queued", SessionID: record.SessionID, Secret: "discard"},
			}, stopErr: tc.stopErr, unverified: tc.unverified}
			runtime.beforeClose = func() {
				if runtime.inspections != 1 || tc.found && store.record.Claim != (Claim{ID: "queued", SessionID: record.SessionID}) {
					t.Fatal("session closed before cleanup identity was inspected and persisted")
				}
			}
			engine, err := NewEngine(store, runtime, &testCompute{removed: true})
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			if store.record.State != tc.want || runtime.closes != 1 || (runtime.stops == 1) != tc.found {
				t.Fatalf("state %s, closes %d, stops %d", store.record.State, runtime.closes, runtime.stops)
			}
			if store.record.CleanupVerified != (tc.want == Closed) {
				t.Fatal("cleanup proof disagrees with verified closure")
			}
			if runtime.claims != 0 || runtime.acknowledgements != 0 || store.record.ClaimAttempted || store.record.ClaimObservation != nil {
				t.Fatal("cleanup fabricated or executed a poll")
			}
		})
	}
}

type interruptedCleanupStore struct {
	*testStore
}

func (s interruptedCleanupStore) Save(ctx context.Context, next Record, rev int64) (Record, error) {
	if next.State == Closed && next.CleanupVerified {
		return Record{}, ErrUnavailable
	}
	return s.testStore.Save(ctx, next, rev)
}

func TestRestartBeforeUnpolledClosureRechecksExactWork(t *testing.T) {
	t.Parallel()
	r := executionRecord()
	r.State, r.StopRequested, r.ClaimAttempted = Stopping, true, false
	r.Workflow.Binding.EnvironmentID = "environment"
	r.Claim = Claim{}
	store := &testStore{record: r}
	claim := Claim{ID: "queued", SessionID: r.SessionID}
	newRuntime := func() *queuedCleanupRuntime {
		return &queuedCleanupRuntime{inspectionRuntime: &inspectionRuntime{
			testRuntime: &testRuntime{}, store: store, found: true, claim: claim,
		}}
	}
	runtime := newRuntime()
	engine, err := NewEngine(interruptedCleanupStore{store}, runtime, &testCompute{removed: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceCleanup(t.Context(), r.Namespace, r.ID); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("interrupted closure returned %v", err)
	}
	if store.record.State == Closed || store.record.CleanupVerified || store.record.Claim != claim ||
		runtime.inspections != 1 || runtime.stops != 1 {
		t.Fatal("lost save must leave only the separately persisted cleanup identity")
	}
	for _, verified := range []bool{false, true} {
		restarted := newRuntime()
		restarted.claim.ID = "different"
		restarted.unverified = !verified
		engine, err := NewEngine(store, restarted, &testCompute{removed: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.AdvanceCleanup(t.Context(), r.Namespace, r.ID); err != nil {
			t.Fatal(err)
		}
		if (store.record.State == Closed) != verified || store.record.CleanupVerified != verified ||
			store.record.Claim != claim || restarted.inspections != 0 || restarted.stops != 1 ||
			restarted.claims != 0 || restarted.acknowledgements != 0 || store.record.ComputeAttempted {
			t.Fatal("restart changed cleanup identity, bypassed readback or regained authority")
		}
	}
}
