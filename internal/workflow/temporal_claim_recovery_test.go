package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type claimRecoveryRuntime struct {
	task.Runtime
	polls            int
	acknowledgements int
	closes           int
	stops            int
	inspections      int
	beforeClose      func()
}

func (*claimRecoveryRuntime) ValidateBinding(task.Binding) error { return nil }
func (r *claimRecoveryRuntime) ObserveClaim(context.Context, task.Binding) (task.Claim, bool, task.PollObservation, error) {
	r.polls++
	return task.Claim{}, false, task.PollObservation{}, task.ErrUnknown
}
func (r *claimRecoveryRuntime) Acknowledge(context.Context, task.Binding, task.Claim) error {
	r.acknowledgements++
	return nil
}
func (r *claimRecoveryRuntime) Close(context.Context, task.CreateRequest, string) error {
	if r.beforeClose != nil {
		r.beforeClose()
	}
	r.closes++
	return nil
}

func TestDirectCleanupPreservesClaimFailureBeforeGraphProjection(t *testing.T) {
	observation := receivedClaim()
	engine, store, executions, runtime := claimRecoveryFixture(t, &observation, "work_claim_outcome_unknown")
	// The execution committed its failed poll before a process stopped. The
	// parent graph still has the preceding running projection when pause or
	// cancellation asks for cleanup directly.
	store.saved.Members[0].State = task.Running
	store.saved.Members[0].Reason = ""
	r := store.saved
	m := r.Members[0]
	child := executions.records[m.ExecutionID]
	child.ClaimPollHistory = []task.PollObservation{{Received: true, HTTPStatus: 204, Failure: "empty"}}
	executions.records[m.ExecutionID] = child
	runtime.beforeClose = func() {
		saved := store.saved.Members[0]
		if store.saves < 2 || saved.RecoveryCause != "work_claim_outcome_unknown" || saved.ClaimObservation == nil || *saved.ClaimObservation != observation || len(saved.ClaimPollHistory) != 1 {
			t.Fatal("native teardown preceded durable claim-failure projection")
		}
		if !saved.StopRequested || saved.State != task.Running {
			t.Fatal("metadata capture overwrote stop intent or lifecycle projection")
		}
	}
	if err := engine.CleanupMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	closed := executions.records[m.ExecutionID]
	if closed.State != task.Closed || closed.Reason != "" || runtime.closes != 1 {
		t.Fatal("fixture did not exercise cleanup clearing the transient execution reason")
	}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, "verified publication"); err != nil {
		t.Fatal(err)
	}
	prior := store.saved.Members[0].PriorExecutions[0]
	if prior.RecoveryCause != "work_claim_outcome_unknown" || prior.ClaimObservation == nil || *prior.ClaimObservation != observation || len(prior.ClaimPollHistory) != 1 || !prior.ClaimPollHistory[0].ConfirmsEmptyQueue() {
		t.Fatal("direct cleanup lost original claim evidence in the attempt archive")
	}
	if runtime.polls != 0 || runtime.acknowledgements != 0 {
		t.Fatal("audit capture retried or acknowledged the failed poll")
	}
}
func (r *claimRecoveryRuntime) StopWork(context.Context, task.Binding, task.Claim) error {
	r.stops++
	return nil
}
func (r *claimRecoveryRuntime) FindClaim(context.Context, task.Binding, string) (task.Claim, bool, error) {
	r.inspections++
	return task.Claim{ID: "owned-work", SessionID: "owned-session"}, true, nil
}

type claimRecoveryCompute struct{ task.Compute }

func (claimRecoveryCompute) Delete(context.Context, task.Record) (bool, error) { return true, nil }

func receivedClaim() task.PollObservation {
	return task.PollObservation{Received: true, HTTPStatus: 200, WorkID: "owned-work", SessionID: "owned-session", EnvironmentID: "owned-environment", State: "active", Acknowledged: true, Failure: "unexpected_state"}
}

func claimRecoveryFixture(t *testing.T, observation *task.PollObservation, reason string) (*Engine, *fixtureWorkflowStore, *temporalExecutionStore, *claimRecoveryRuntime) {
	t.Helper()
	r := temporalRecord()
	m := &r.Members[0]
	m.Workflow.Binding = task.Binding{Provider: "anthropic", Mode: task.OrchestratorManaged, EnvironmentID: "owned-environment"}
	m.Materialized = true
	m.SessionID = "owned-session"
	m.State = task.Held
	m.Reason = reason
	child := task.Record{ID: m.ExecutionID, Namespace: r.Namespace, ParentID: r.ID, WorkItemID: m.ID, Attempt: m.Attempt, ExecutionBackend: "temporal", Workflow: m.Workflow, State: task.Held, Reason: reason, SessionID: m.SessionID, CreateAttempted: true, ClaimAttempted: true, ClaimObservation: observation, Deadline: time.Now().Add(time.Hour)}
	store := &fixtureWorkflowStore{saved: r}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}}
	runtime := &claimRecoveryRuntime{}
	executor, err := task.NewEngine(executions, runtime, claimRecoveryCompute{})
	if err != nil {
		t.Fatal(err)
	}

	return &Engine{store: store, executions: executions, executor: executor, Now: time.Now, Authority: allowedAttempt{}}, store, executions, runtime
}

func TestObservedOwnedClaimRecoversOnlyAfterCleanupAndArchivesEvidence(t *testing.T) {
	for _, reason := range []string{"work_claim_outcome_unknown", "work_secret_unavailable"} {
		t.Run(reason, func(t *testing.T) {
			observation := receivedClaim()
			if reason == "work_secret_unavailable" {
				observation.State = "queued"
				observation.Acknowledged = false
				observation.Failure = "missing_secret"
			}
			engine, store, executions, runtime := claimRecoveryFixture(t, &observation, reason)
			r := store.saved
			m := r.Members[0]
			child := executions.records[m.ExecutionID]
			child.ClaimPollHistory = []task.PollObservation{{Received: true, HTTPStatus: 204, Failure: "empty"}}
			executions.records[m.ExecutionID] = child
			if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
				t.Fatal(err)
			}
			marked := store.saved.Members[0]
			if !marked.RecoveryRequested || !marked.StopRequested || marked.RecoveryCause != reason || marked.ClaimObservation == nil || *marked.ClaimObservation != observation {
				t.Fatal("received response did not persist recovery intent and evidence")
			}
			if runtime.polls != 0 || runtime.acknowledgements != 0 || runtime.closes != 0 {
				t.Fatal("classification repeated native claim or skipped cleanup sequencing")
			}
			if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, "verified publication"); !errors.Is(err, task.ErrConflict) {
				t.Fatal("replacement preceded cleanup")
			}
			if err := engine.CleanupMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
				t.Fatal(err)
			}
			if executions.records[m.ExecutionID].State != task.Closed || runtime.closes != 1 || runtime.stops != 1 || runtime.inspections != 1 || runtime.polls != 0 || runtime.acknowledgements != 0 {
				t.Fatal("cleanup did not stop only verified owned resources without repeating the poll")
			}
			if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, "verified publication"); err != nil {
				t.Fatal(err)
			}
			replaced := store.saved.Members[0]
			if replaced.ID != m.ID || replaced.ExecutionID == m.ExecutionID || replaced.Attempt != 2 || len(replaced.PriorExecutions) != 1 || replaced.ClaimObservation != nil || len(replaced.ClaimPollHistory) != 0 || replaced.RecoveryCause != "" {
				t.Fatal("replacement lost logical identity or reused failed execution evidence")
			}
			prior := replaced.PriorExecutions[0]
			if prior.ID != m.ExecutionID || prior.SessionID != m.SessionID || prior.RecoveryCause != reason || prior.ClaimObservation == nil || *prior.ClaimObservation != observation {
				t.Fatal("prior attempt lost safe response evidence")
			}
			if len(prior.ClaimPollHistory) != 1 || !prior.ClaimPollHistory[0].ConfirmsEmptyQueue() {
				t.Fatal("prior attempt lost immutable poll history")
			}
			child.ClaimPollHistory[0].Failure = "mutated-source"
			if !prior.ClaimPollHistory[0].ConfirmsEmptyQueue() {
				t.Fatal("archived history aliases mutable child state")
			}
		})
	}
}

func TestUnknownOrForeignClaimResponseDoesNotTriggerRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*task.PollObservation)
		absent bool
	}{
		{name: "transport unknown", mutate: func(o *task.PollObservation) { o.Received = false; o.HTTPStatus = 0; o.Failure = "transport_error" }},
		{name: "missing observation", absent: true},
		{name: "foreign session", mutate: func(o *task.PollObservation) { o.SessionID = "foreign-session" }},
		{name: "foreign environment", mutate: func(o *task.PollObservation) { o.EnvironmentID = "foreign-environment" }},
		{name: "malformed response", mutate: func(o *task.PollObservation) { o.Failure = "invalid_response" }},
		{name: "malformed work identity", mutate: func(o *task.PollObservation) { o.WorkID = "../other-work" }},
		{name: "unknown work state", mutate: func(o *task.PollObservation) { o.State = "unknown" }},
		{name: "HTTP rejection", mutate: func(o *task.PollObservation) { o.HTTPStatus = 403 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := receivedClaim()
			if tc.mutate != nil {
				tc.mutate(&o)
			}
			observation := &o
			if tc.absent {
				observation = nil
			}
			engine, store, _, runtime := claimRecoveryFixture(t, observation, "work_claim_outcome_unknown")
			r := store.saved
			m := r.Members[0]
			if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
				t.Fatal(err)
			}
			if store.saved.Members[0].RecoveryRequested || store.saved.Members[0].StopRequested || runtime.polls != 0 || runtime.inspections != 0 || runtime.closes != 0 {
				t.Fatal("unsettled or foreign poll triggered automatic retirement/replacement")
			}
		})
	}
}

func TestDeadlineCleanupCannotMakeTransportUnknownClaimReplaceable(t *testing.T) {
	o := task.PollObservation{Failure: "transport_error"}
	engine, store, executions, runtime := claimRecoveryFixture(t, &o, "work_claim_outcome_unknown")
	r := store.saved
	m := r.Members[0]
	child := executions.records[m.ExecutionID]
	child.Deadline = time.Now().Add(-time.Hour)
	executions.records[m.ExecutionID] = child
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if store.saved.Members[0].RecoveryRequested || store.saved.Members[0].Reason != "claim_recovery_unverified" {
		t.Fatal("deadline cleanup bypassed response-provenance gate")
	}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, "verified publication"); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("ambiguous poll replacement allowed: %v", err)
	}
	if runtime.polls != 0 || runtime.acknowledgements != 0 || store.saved.Members[0].Attempt != 1 {
		t.Fatal("transport-unknown attempt was retried")
	}
}

func TestSyncMemberCopiesClaimObservationAndRetainsRecoveryCause(t *testing.T) {
	o := receivedClaim()
	m := Member{}
	syncMember(&m, task.Record{State: task.Held, Reason: "work_claim_outcome_unknown", ClaimObservation: &o})
	o.WorkID = "mutated-source"
	if m.ClaimObservation.WorkID != "owned-work" {
		t.Fatal("graph observation aliases mutable execution state")
	}
	syncMember(&m, task.Record{State: task.Closed})
	if m.RecoveryCause != "work_claim_outcome_unknown" || m.ClaimObservation.WorkID != "owned-work" {
		t.Fatal("cleanup erased original failure evidence")
	}
}

func TestSyncMemberRetiredHistoryExplainsObservationReset(t *testing.T) {
	for _, disposition := range []string{"closed_predecessor", "operator_verified_retired"} {
		t.Run(disposition, func(t *testing.T) {
			original := receivedClaim()
			original.State = "stopped"
			priorHistory := []task.PollObservation{{Received: true, HTTPStatus: 200, Failure: "empty"}}
			member := Member{ClaimObservation: &original, ClaimPollHistory: priorHistory, RecoveryCause: "work_claim_outcome_unknown"}
			retired := original
			retired.Disposition = disposition
			child := task.Record{State: task.Claiming, ClaimPollHistory: []task.PollObservation{priorHistory[0], retired}}
			syncMember(&member, child)
			if member.ClaimObservation != nil || len(member.ClaimPollHistory) != 2 || !member.ClaimPollHistory[1].Retires(original) {
				t.Fatal("proved retirement did not preserve history and clear current observation")
			}
			if member.RecoveryCause != "work_claim_outcome_unknown" {
				t.Fatal("poll retry erased original failure classification")
			}
			child.ClaimPollHistory[1].WorkID = "mutated-source"
			if member.ClaimPollHistory[1].WorkID != original.WorkID {
				t.Fatal("member history aliases execution state")
			}
		})
	}
}

func TestSyncMemberDoesNotEraseUnaccountedObservation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		makeChild  func(task.PollObservation) task.Record
		oldHistory bool
	}{
		{name: "no receipt", makeChild: func(task.PollObservation) task.Record { return task.Record{} }},
		{name: "unclassified receipt", makeChild: func(o task.PollObservation) task.Record {
			return task.Record{ClaimPollHistory: []task.PollObservation{o}}
		}},
		{name: "different retired work", makeChild: func(o task.PollObservation) task.Record {
			o.Disposition = "closed_predecessor"
			o.WorkID = "other-work"
			return task.Record{ClaimPollHistory: []task.PollObservation{o}}
		}},
		{name: "old receipt cannot settle new poll", oldHistory: true, makeChild: func(o task.PollObservation) task.Record {
			o.Disposition = "closed_predecessor"
			return task.Record{ClaimPollHistory: []task.PollObservation{o}}
		}},
		{name: "rewritten history prefix", oldHistory: true, makeChild: func(o task.PollObservation) task.Record {
			retired := o
			retired.Disposition = "closed_predecessor"
			o.WorkID = "altered-prefix"
			return task.Record{ClaimPollHistory: []task.PollObservation{o, retired}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := receivedClaim()
			original.State = "stopped"
			member := Member{ClaimObservation: &original}
			if tc.oldHistory {
				retired := original
				retired.Disposition = "closed_predecessor"
				member.ClaimPollHistory = []task.PollObservation{retired}
			}
			syncMember(&member, tc.makeChild(original))
			if member.ClaimObservation == nil || *member.ClaimObservation != original {
				t.Fatal("unaccounted poll evidence was erased")
			}
		})
	}
}

func TestSyncMemberCarriesRetiredHistoryAndSubsequentObservationTogether(t *testing.T) {
	previous := receivedClaim()
	previous.State = "stopped"
	retired := previous
	retired.Disposition = "closed_predecessor"
	next := receivedClaim()
	next.WorkID = "current-owned-work"
	member := Member{ClaimObservation: &previous, RecoveryCause: "work_claim_outcome_unknown"}
	syncMember(&member, task.Record{State: task.Held, Reason: "work_secret_unavailable", ClaimPollHistory: []task.PollObservation{retired}, ClaimObservation: &next})
	if member.ClaimObservation == nil || *member.ClaimObservation != next || len(member.ClaimPollHistory) != 1 || !member.ClaimPollHistory[0].Retires(previous) {
		t.Fatal("projection missed retirement when a later observation was already durable")
	}
	if member.RecoveryCause != "work_claim_outcome_unknown" {
		t.Fatal("later diagnostic rewrote immutable first failure cause")
	}
}

func (*claimRecoveryRuntime) Capabilities(b task.Binding) task.Capabilities {
	return task.Capabilities{Queue: b.Provider == "anthropic" && task.UsesSandbox(b), Cancellation: true, Recovery: true}
}
