package task

import (
	"context"
	"testing"
)

type receiptWorker struct {
	receipt        WorkerReceipt
	ensures, stops int
	stopErr        error
}

func (*receiptWorker) Scope() string { return "deployment" }
func (w *receiptWorker) Ensure(_ context.Context, r Record) (WorkerReceipt, error) {
	w.ensures++
	if !r.ComputeAttempted || r.SessionID == "" || r.RuntimeEnvironmentID == "" {
		return WorkerReceipt{}, ErrConflict
	}
	return w.receipt, nil
}
func (w *receiptWorker) Stop(context.Context, Record) (WorkerReceipt, error) {
	w.stops++
	return w.receipt, w.stopErr
}

func TestExternalOwnershipAcrossWorkerRestarts(t *testing.T) {
	r := executionRecord()
	r.State = Launching
	r.ClaimAttempted = false
	r.Claim = Claim{}
	r.Workflow.Binding = Binding{Provider: "openai", Mode: CustomerManaged, WorkerScope: "deployment"}
	r.RuntimeEnvironmentID = "environment"
	store := &testStore{record: r}
	provider := &testRuntime{observation: Observation{Connected: true}}
	worker := &receiptWorker{receipt: WorkerReceipt{WorkerID: "worker-a", State: "running", Sequence: 1}}
	advance := func() {
		t.Helper()
		// Rebuild the engine on each transition. Only the saved record survives.
		engine, err := NewEngine(store, provider, nil)
		if err != nil {
			t.Fatal(err)
		}
		engine.SetExternalWorker(worker)
		if err := engine.AdvanceTemporal(t.Context(), r.Namespace, r.ID); err != nil {
			t.Fatal(err)
		}
	}
	advance()
	if worker.ensures != 0 || !store.record.ComputeAttempted {
		t.Fatal("handoff preceded saved intent")
	}
	advance()
	if store.record.State != Running || store.record.Worker != worker.receipt {
		t.Fatal("worker acknowledgement missing")
	}
	worker.receipt.Sequence++
	advance()
	if !store.record.RuntimeConnected || store.record.Worker != worker.receipt {
		t.Fatal("lost worker or session progress")
	}
	worker.receipt.Sequence--
	advance()
	if store.record.State != Held || store.record.Worker.Sequence != 2 {
		t.Fatal("stale worker rolled back receipt")
	}
	store.record.StopRequested = true
	worker.stopErr = ErrUnavailable
	advance()
	if provider.closes == 0 || worker.stops != 1 || store.record.State == Closed {
		t.Fatal("worker outage prevented independent cleanup or closed prematurely")
	}
	worker.stopErr = nil
	worker.receipt = WorkerReceipt{WorkerID: "worker-b", State: "stopped", Sequence: 3}
	advance()
	if store.record.State != Held || store.record.Worker.WorkerID != "worker-a" {
		t.Fatal("accepted another worker's stop")
	}
	worker.receipt.WorkerID = "worker-a"
	advance()
	if store.record.State != Closed || store.record.Worker != worker.receipt || provider.claims != 0 || provider.creates != 0 {
		t.Fatal("failed to close exactly the accepted execution")
	}
	advance()
	if worker.stops != 3 || worker.ensures != 3 {
		t.Fatal("closed worker was restarted or stopped again")
	}
}

func TestComputeMismatchPreventsSessionCreate(t *testing.T) {
	for _, b := range []Binding{
		{Mode: CustomerManaged, Provider: "openai", WorkerScope: "old-deployment"},
		{Mode: OrchestratorManaged, Provider: "openai"},
	} {
		r := executionRecord()
		r.Workflow.Binding = b
		r.State, r.CreateAttempted, r.SessionID = Accepted, false, ""
		r.ClaimAttempted, r.Claim = false, Claim{}
		store := &testStore{record: r}
		provider := &testRuntime{}
		engine, err := NewEngine(store, provider, nil)
		if err != nil {
			t.Fatal(err)
		}
		engine.SetExternalWorker(&receiptWorker{})
		if err := engine.AdvanceTemporal(t.Context(), r.Namespace, r.ID); err != nil {
			t.Fatal(err)
		}
		if store.record.State != Held || provider.creates != 0 {
			t.Fatal("opened session without approved compute")
		}
	}
}
