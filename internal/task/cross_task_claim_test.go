package task

import (
	"context"
	"testing"
)

type crossTaskClaimStore struct {
	*testStore
}

func (s *crossTaskClaimStore) CrossTaskRetiredClaimOwner(context.Context, Record, PollObservation) (bool, error) {
	return true, nil
}

func TestCrossTaskRetirementStillRequiresNativeReadback(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.State = Claiming
	record.ClaimAttempted = false
	record.Claim = Claim{}
	record.Workflow.Binding.EnvironmentID = "environment"
	original := retiredResponse()
	store := &crossTaskClaimStore{testStore: &testStore{record: record}}
	runtime := &retiredClaimRuntime{observedClaimRuntime: &observedClaimRuntime{
		testRuntime: &testRuntime{}, observation: original, found: true, err: ErrUnknown,
	}}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
			t.Fatal(err)
		}
	}
	if store.record.State != Held || !store.record.ClaimAttempted || store.record.ClaimObservation == nil ||
		*store.record.ClaimObservation != original || len(store.record.ClaimPollHistory) != 0 ||
		runtime.observedPolls != 1 || runtime.verifications != 2 {
		t.Fatal("cross-task ownership substituted for native stopped work and absent session evidence")
	}
}

func TestRepeatedRetiredDeliveryHoldsWithoutRepolling(t *testing.T) {
	t.Parallel()
	r := executionRecord()
	r.State, r.ClaimAttempted, r.Claim = Claiming, false, Claim{}
	r.Workflow.Binding.EnvironmentID = "environment"
	original := retiredResponse()
	store := &crossTaskClaimStore{testStore: &testStore{record: r}}
	runtime := &retiredClaimRuntime{verified: true, observedClaimRuntime: &observedClaimRuntime{
		testRuntime: &testRuntime{}, observation: original, found: true, err: ErrUnknown,
	}}
	for range 4 {
		engine, err := NewEngine(store, runtime, &testCompute{})
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.AdvanceTemporal(t.Context(), r.Namespace, r.ID); err != nil {
			t.Fatal(err)
		}
	}
	got := store.record
	if got.State != Held || !got.ClaimAttempted || got.ClaimObservation == nil ||
		*got.ClaimObservation != original || len(got.ClaimPollHistory) != 1 ||
		runtime.observedPolls != 2 || runtime.verifications != 1 || got.ClaimAcknowledged || got.ComputeAttempted {
		t.Fatal("duplicate stale response caused a poll loop or granted authority")
	}
}
