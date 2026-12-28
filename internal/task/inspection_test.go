package task

import (
	"context"
	"testing"
)

type retentionRuntime struct {
	*testRuntime
	store          *testStore
	verified       bool
	quiesces       int
	verifyRequests []CreateRequest
}

func (r *retentionRuntime) Quiesce(context.Context, CreateRequest, string, Claim) error {
	r.quiesces++
	return nil
}

func (r *retentionRuntime) VerifyQuiesced(_ context.Context, req CreateRequest, _ string, _ Claim) (bool, error) {
	r.verifyRequests = append(r.verifyRequests, req)
	return r.verified, nil
}

func (r *retentionRuntime) Close(ctx context.Context, req CreateRequest, id string) error {
	if !r.store.record.PurgeRequested || !r.store.record.StopRequested {
		return ErrConflict
	}
	return r.testRuntime.Close(ctx, req, id)
}

func TestInspectionQuiescesBeforeRetentionAndPurgesOnlyAfterIntent(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.ExecutionBackend = "temporal"
	record.Workflow.InspectionRetention = true
	record.Workflow.Binding.Mode = OrchestratorManaged
	record.Workflow.Binding.EnvironmentID = "environment"
	record.ClaimObservation = &PollObservation{
		Received: true, HTTPStatus: 200, WorkID: record.Claim.ID, SessionID: record.SessionID,
		EnvironmentID: record.Workflow.Binding.EnvironmentID, State: "queued", SecretPresent: true,
	}
	record.StopRequested = true
	record.ComputeAttempted = true
	store := &testStore{record: record}
	runtime := &retentionRuntime{testRuntime: &testRuntime{}, store: store}
	compute := &testCompute{}
	engine, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	advance := func(e *Engine) {
		t.Helper()
		if err := e.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
			t.Fatal(err)
		}
	}
	advance(engine)
	if store.record.State != Stopping || store.record.ResourcesRetained || runtime.closes != 0 || compute.deletes != 0 {
		t.Fatal("unverified quiescence changed retained or physical cleanup state")
	}
	runtime.verified = true
	advance(engine)
	if store.record.State != Closed || !store.record.ResourcesRetained || runtime.closes != 0 || runtime.stops != 0 || compute.deletes != 0 ||
		store.record.Claim.Secret == "" || len(runtime.verifyRequests) != 2 {
		t.Fatal("confirmed retention lost ownership, evidence, or resources")
	}
	// Restart against the same saved execution before processing explicit cleanup.
	restarted, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	advance(restarted)
	if runtime.quiesces != 2 || compute.deletes != 0 {
		t.Fatal("restart implicitly touched retained resources")
	}
	if err := restarted.PurgeRetained(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if !store.record.PurgeRequested || !store.record.ResourcesRetained || store.record.State != Closed || runtime.closes != 1 || compute.deletes != 1 {
		t.Fatal("pending compute deletion did not preserve durable purge state")
	}
	compute.removed = true
	if err := restarted.PurgeRetained(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.ResourcesRetained || store.record.State != Closed || store.record.Claim.Secret != "" ||
		store.record.SessionID != record.SessionID || store.record.Claim.ID != record.Claim.ID {
		t.Fatal("purge completion lost ownership history or retained a resource")
	}
}

func TestInspectionRetainsUnknownClaimHold(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.ExecutionBackend = "temporal"
	record.Workflow.InspectionRetention = true
	record.StopRequested = true
	record.ClaimObservation = nil
	store := &testStore{record: record}
	runtime := &retentionRuntime{testRuntime: &testRuntime{}, store: store, verified: true}
	compute := &testCompute{}
	engine, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Held || store.record.ResourcesRetained || runtime.closes != 0 || compute.deletes != 0 {
		t.Fatal("unknown poll outcome became an authorized retained predecessor")
	}
}

type retainedOwnerStore struct {
	*testStore
	prior Record
}

func (s retainedOwnerStore) RetainedClaimOwner(context.Context, Record, PollObservation) (Record, bool, error) {
	return s.prior, true, nil
}

func TestInspectionReplacementRetiresExactVerifiedPredecessor(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.ExecutionBackend = "temporal"
	record.Workflow.InspectionRetention = true

	record.Workflow.Binding.EnvironmentID = "environment"
	record.SessionID = "new-session"
	record.Claim = Claim{}
	record.State = Held
	record.Reason = "work_claim_outcome_unknown"
	original := PollObservation{Received: true, HTTPStatus: 200, State: "stopped",
		WorkID: "old-work", SessionID: "old-session", EnvironmentID: "environment"}
	record.ClaimObservation = &original
	prior := record
	prior.ID = "prior-execution"
	prior.SessionID = original.SessionID
	prior.Claim = Claim{ID: original.WorkID, SessionID: original.SessionID}
	prior.State, prior.ResourcesRetained = Closed, true
	store := retainedOwnerStore{testStore: &testStore{record: record}, prior: prior}
	runtime := &retentionRuntime{testRuntime: &testRuntime{}, store: store.testStore}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if len(store.record.ClaimPollHistory) != 0 || !store.record.ClaimAttempted {
		t.Fatal("unverified predecessor released the claim hold")
	}
	runtime.verified = true
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if len(store.record.ClaimPollHistory) != 1 || !store.record.ClaimPollHistory[0].Retires(original) ||
		store.record.ClaimPollHistory[0].Disposition != "retained_predecessor" ||
		store.record.ClaimAttempted || store.record.ClaimObservation != nil || runtime.claims != 0 ||
		len(runtime.verifyRequests) != 2 || runtime.verifyRequests[1].TaskID != prior.ID {
		t.Fatal("exact predecessor proof did not retire only the original response")
	}
}

func TestInspectionExplicitPurgeBypassesUnverifiedQuiescence(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.ExecutionBackend = "temporal"
	record.Workflow.InspectionRetention = true
	record.Workflow.Binding.Mode = OrchestratorManaged
	record.StopRequested = true
	record.Workflow.Binding.EnvironmentID = "environment"
	record.ClaimAttempted = false
	record.Claim = Claim{}
	store := &testStore{record: record}
	runtime := &retentionRuntime{testRuntime: &testRuntime{}, store: store}
	compute := &testCompute{removed: true}
	engine, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Stopping || runtime.closes != 0 || compute.deletes != 0 {
		t.Fatal("inspection attempted deletion before explicit cleanup")
	}
	if err := engine.PurgeRetained(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Closed || !store.record.PurgeRequested || store.record.ResourcesRetained ||
		runtime.closes != 1 || compute.deletes != 1 || runtime.quiesces != 1 {
		t.Fatal("explicit cleanup did not use ordinary verified deletion")
	}
}

func (r *retentionRuntime) FindClaim(_ context.Context, _ Binding, sessionID string) (Claim, bool, error) {
	return Claim{ID: "queued", SessionID: sessionID}, true, nil
}

func (r *retentionRuntime) VerifyRetiredClaim(_ context.Context, _ Binding, claim Claim) (bool, error) {
	return r.store.record.PurgeRequested && r.closes > 0 && r.stops > 0 && r.store.record.Claim == claim, nil
}
