package task

import (
	"testing"
	"time"
)

func TestDeadlineContractExecutionUsesOriginalTaskDeadline(t *testing.T) {
	t.Parallel()
	for _, expired := range []bool{false, true} {
		t.Run(map[bool]string{false: "obsolete session deadline", true: "task expired"}[expired], func(t *testing.T) {
			r := executionRecord()
			r.ExecutionBackend = "temporal"
			r.Workflow.ContractVersion = DeadlineContract
			r.Workflow.Binding.ContractVersion = DeadlineContract
			r.Workflow.Binding.Mode = Hosted

			if expired {
				r.Deadline = time.Now().Add(-time.Second)
			}
			store := &testStore{record: r}
			runtime := &testRuntime{}
			engine, err := NewEngine(store, runtime, &testCompute{removed: true})
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.AdvanceTemporal(t.Context(), r.Namespace, r.ID); err != nil {
				t.Fatal(err)
			}
			if store.record.StopRequested != expired || !store.record.Deadline.Equal(r.Deadline) {
				t.Fatal("execution did not retain the original task time box")
			}
			if expired && (runtime.creates != 0 || runtime.closes == 0) {
				t.Fatal("expiry must prohibit creates and continue cleanup")
			}
		})
	}
}

func TestDeadlineContractEmptyQueuePollingHasNoLifetimeCountQuota(t *testing.T) {
	t.Parallel()
	r := executionRecord()
	r.ExecutionBackend = "temporal"
	r.Workflow.ContractVersion = DeadlineContract
	r.State = Claiming
	r.Claim, r.ClaimAttempted = Claim{}, false
	r.ClaimPollHistory = make([]PollObservation, MaxClaimPollHistory)
	for i := range r.ClaimPollHistory {
		r.ClaimPollHistory[i] = PollObservation{Received: true, HTTPStatus: 200, Failure: "empty"}
	}
	store := &testStore{record: r}
	runtime := &testRuntime{}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), r.Namespace, r.ID); err != nil {
		t.Fatal(err)
	}
	if runtime.claims != 1 || len(store.record.ClaimPollHistory) != MaxClaimPollHistory+1 || store.record.ClaimAttempted {
		t.Fatal("verified empty queue receipt should permit another poll and remain retained")
	}
}
