package temporalstate

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func queueRecord() task.Record {
	return task.Record{ID: "old", Namespace: "alpha", State: task.Claiming, SessionID: "session_old", ClaimAttempted: true,
		Workflow: task.Workflow{Binding: task.Binding{Provider: "anthropic", Mode: task.OrchestratorManaged, Account: "alias", EnvironmentID: "env_old", QueueScope: "scope"}}}
}
func ownedObservation() task.PollObservation {
	return task.PollObservation{Received: true, HTTPStatus: 200, WorkID: "work_old", SessionID: "session_old", EnvironmentID: "env_old", State: "active", Failure: "unexpected_state"}
}
func emptyObservation() task.PollObservation {
	return task.PollObservation{Received: true, HTTPStatus: 200, Failure: "empty"}
}

func TestAcknowledgementRequiresOriginalPollEvidence(t *testing.T) {
	t.Parallel()
	_, previous := executionClaimFixture(time.Now())
	previous.State = task.Launching
	next := previous
	next.ClaimAcknowledged = true
	if !preservesClaimEvidence(previous, next) {
		t.Fatal("original matching claim could not be acknowledged")
	}
	previous.ClaimObservation = nil
	next.ClaimObservation = nil
	if preservesClaimEvidence(previous, next) {
		t.Fatal("claim identity and secret alone allowed acknowledgement")
	}
}

func TestQueueHoldRequiresOriginalPollEvidence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(*task.Record)
		held   bool
	}{
		{"pending intent", func(*task.Record) {}, true},
		{"closed unknown intent", func(r *task.Record) { r.State = task.Closed }, true},
		{"cleanup discovery only", func(r *task.Record) {
			r.State = task.Closed
			r.Claim = task.Claim{ID: "work_old", SessionID: r.SessionID}
		}, true},
		{"received owned rejection", func(r *task.Record) { o := ownedObservation(); r.ClaimObservation = &o; r.State = task.Closed }, false},
		{"transport failure", func(r *task.Record) {
			r.ClaimObservation = &task.PollObservation{Failure: "transport_error"}
			r.State = task.Closed
		}, true},
		{"malformed success", func(r *task.Record) {
			r.ClaimObservation = &task.PollObservation{HTTPStatus: 200, Failure: "invalid_response"}
		}, true},
		{"foreign work", func(r *task.Record) {
			o := ownedObservation()
			o.SessionID = "foreign_session"
			r.ClaimObservation = &o
		}, true},
		{"different environment", func(r *task.Record) {
			o := ownedObservation()
			o.EnvironmentID = "foreign_env"
			r.ClaimObservation = &o
		}, true},
		{"contradictory cleanup claim", func(r *task.Record) {
			o := ownedObservation()
			r.ClaimObservation = &o
			r.Claim = task.Claim{ID: "other_work", SessionID: r.SessionID}
		}, true},
		{"ack without original observation", func(r *task.Record) {
			r.ClaimAcknowledged = true
			r.Claim = task.Claim{ID: "work_old", SessionID: r.SessionID}
			r.State = task.Closed
		}, true},
		{"ack cannot erase explicit uncertainty", func(r *task.Record) {
			r.ClaimObservation = &task.PollObservation{Failure: "transport_error"}
			r.ClaimAcknowledged = true
			r.Claim = task.Claim{ID: "work_old", SessionID: r.SessionID}
		}, true},
		{"prior empty does not settle new intent", func(r *task.Record) { r.ClaimPollHistory = []task.PollObservation{emptyObservation()} }, true},
		{"settled empty", func(r *task.Record) {
			r.ClaimAttempted = false
			r.ClaimPollHistory = []task.PollObservation{emptyObservation()}
		}, false},
		{"hosted not a work queue", func(r *task.Record) { r.Workflow.Binding.Mode = task.ProviderHosted }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := queueRecord()
			tt.change(&r)
			if queueHeld(r) != tt.held {
				t.Fatalf("queueHeld=%t want %t", queueHeld(r), tt.held)
			}
		})
	}
}

func TestClaimEvidenceCannotResetOrRewriteUncertainty(t *testing.T) {
	t.Parallel()
	previous := queueRecord()
	next := previous
	next.ClaimAttempted = false
	if preservesClaimEvidence(previous, next) {
		t.Fatal("lost response cleared without receipt")
	}
	next.ClaimPollHistory = []task.PollObservation{emptyObservation()}
	if !preservesClaimEvidence(previous, next) {
		t.Fatal("new definitive empty receipt rejected")
	}
	previous = next
	next.ClaimAttempted = true
	if !preservesClaimEvidence(previous, next) {
		t.Fatal("new intent after known empty rejected")
	}
	previous = next
	next.ClaimAttempted = false
	if preservesClaimEvidence(previous, next) {
		t.Fatal("old empty receipt settled a new poll")
	}
	next = previous
	next.ClaimObservation = &task.PollObservation{Failure: "transport_error"}
	if !preservesClaimEvidence(previous, next) {
		t.Fatal("first immutable failure observation rejected")
	}
	previous = next
	changed := ownedObservation()
	next.ClaimObservation = &changed
	if preservesClaimEvidence(previous, next) {
		t.Fatal("cleanup rewrote original poll outcome")
	}
	next = previous
	next.ClaimObservation = nil
	if preservesClaimEvidence(previous, next) {
		t.Fatal("original poll outcome deleted")
	}
}

func TestArchivedPollObservationUsesSemanticEquality(t *testing.T) {
	t.Parallel()
	o := ownedObservation()
	before := workflow.Member{ID: "member", ExecutionID: "execution-old", Attempt: 1, State: task.Closed, StopRequested: true, SessionID: "session_old", ClaimObservation: &o, RecoveryCause: "work_claim_outcome_unknown",
		PriorExecutions: []workflow.ExecutionRef{{ID: "even-older", Attempt: 0, ClaimObservation: &o, RecoveryCause: "old-cause"}}}
	raw, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	var same workflow.Member
	if err := json.Unmarshal(raw, &same); err != nil {
		t.Fatal(err)
	}
	if before.ClaimObservation == same.ClaimObservation {
		t.Fatal("fixture did not allocate a new observation")
	}
	if !preservesMember(before, same) {
		t.Fatal("JSON roundtrip changed immutable observation equality")
	}
	after := same
	after.ExecutionID = "execution-new"
	after.Attempt = 2
	after.State = task.Accepted
	after.StopRequested = false
	after.SessionID = ""
	after.ClaimObservation = nil
	after.RecoveryCause = ""
	after.PriorExecutions = append(after.PriorExecutions, workflow.ExecutionRef{ID: before.ExecutionID, Attempt: 1, SessionID: before.SessionID, RecoveryCause: before.RecoveryCause, ClaimObservation: same.ClaimObservation})
	if !preservesMember(before, after) {
		t.Fatal("exact archived receipt/cause rejected")
	}
	after.PriorExecutions[len(after.PriorExecutions)-1].RecoveryCause = ""
	if preservesMember(before, after) {
		t.Fatal("replacement erased original recovery cause")
	}
}

func TestRetiredReceiptPreservesExactOriginalAndCannotSettleUnknown(t *testing.T) {
	t.Parallel()
	original := ownedObservation()
	original.SessionID = "session_prior"
	original.State = "stopped"
	classified := original
	classified.Disposition = "operator_verified_retired"
	before := queueRecord()
	before.ClaimObservation = &original
	after := before
	after.ClaimObservation = nil
	after.ClaimAttempted = false
	after.ClaimPollHistory = []task.PollObservation{classified}
	if !preservesClaimEvidence(before, after) {
		t.Fatal("exact classified terminal receipt rejected")
	}
	tests := []struct {
		name   string
		change func(*task.Record, *task.Record)
	}{
		{"duplicate retirement", func(previous, next *task.Record) {
			previous.ClaimPollHistory = []task.PollObservation{next.ClaimPollHistory[0]}
			next.ClaimPollHistory = append(next.ClaimPollHistory, next.ClaimPollHistory[0])
		}},
		{"changed work identity", func(_ *task.Record, next *task.Record) { next.ClaimPollHistory[0].WorkID = "different_work" }},
		{"changed secret presence", func(_ *task.Record, next *task.Record) {
			next.ClaimPollHistory[0].SecretPresent = !original.SecretPresent
		}},
		{"missing original", func(previous, _ *task.Record) { previous.ClaimObservation = nil }},
		{"transport unknown", func(previous, _ *task.Record) {
			previous.ClaimObservation = &task.PollObservation{Failure: "transport_error"}
		}},
		{"not terminal", func(previous, next *task.Record) {
			o := original
			o.State = "active"
			previous.ClaimObservation = &o
			next.ClaimPollHistory[0].State = "active"
		}},
		{"closed record", func(previous, _ *task.Record) { previous.State = task.Closed }},
		{"cancelled record", func(previous, _ *task.Record) { previous.StopRequested = true }},
		{"claimed execution authority", func(_ *task.Record, next *task.Record) {
			next.Claim = task.Claim{ID: original.WorkID, SessionID: original.SessionID}
		}},
		{"intent not reset", func(_ *task.Record, next *task.Record) { next.ClaimAttempted = true }},
		{"next state not claiming", func(_ *task.Record, next *task.Record) { next.State = task.Closed }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := before
			next := after
			next.ClaimPollHistory = append([]task.PollObservation(nil), after.ClaimPollHistory...)
			tt.change(&previous, &next)
			if preservesClaimEvidence(previous, next) {
				t.Fatal("unproven retirement accepted")
			}
		})
	}
}

func TestGraphRetirementAcceptsOnlyNewExactHistorySuffix(t *testing.T) {
	t.Parallel()
	original := ownedObservation()
	original.State = "stopped"
	original.SessionID = "old_session"
	before := workflow.Member{ID: "member", ExecutionID: "execution", Attempt: 1, ClaimObservation: &original}
	receipt := original
	receipt.Disposition = "closed_predecessor"
	later := task.PollObservation{Failure: "transport_error"}
	next := before
	next.ClaimObservation = &later
	next.ClaimPollHistory = []task.PollObservation{receipt}
	if !preservesMember(before, next) {
		t.Fatal("new exact retirement plus later poll projection rejected")
	}
	duplicate := next
	duplicate.ClaimPollHistory = []task.PollObservation{receipt, receipt}
	if preservesMember(before, duplicate) {
		t.Fatal("duplicate retirement in a single projection accepted")
	}
	before.ClaimPollHistory = []task.PollObservation{receipt}
	if preservesMember(before, next) {
		t.Fatal("old history row cleared a later current observation")
	}
}

func TestPauseRetainedSandboxDoesNotRetainNativeQueueOwnership(t *testing.T) {
	t.Parallel()
	old := queueRecord()
	old.State, old.StopRequested = task.Closed, true
	old.ParentID, old.WorkItemID, old.Attempt, old.ExecutionBackend = "task", "member", 1, "temporal"
	old.PauseStage, old.ResourcesRetained = task.PauseRetained, true
	original := ownedObservation()
	old.ClaimObservation = &original
	old.Claim = task.Claim{ID: original.WorkID, SessionID: original.SessionID}
	if queueHeld(old) {
		t.Fatal("clearing the secret discarded the original owned poll evidence")
	}
	next := queueRecord()
	next.ID, next.SessionID = "new", "session_new"
	next.ParentID, next.WorkItemID, next.Attempt, next.ExecutionBackend = old.ParentID, old.WorkItemID, 2, old.ExecutionBackend
	poll := original
	poll.State = "stopped"
	next.ClaimObservation = &poll
	state := State{
		Graph: workflow.Record{
			ID: old.ParentID,
			Members: []workflow.Member{{
				ID: old.WorkItemID, ExecutionID: next.ID, SessionID: next.SessionID, Attempt: next.Attempt, Workflow: next.Workflow,
				PriorExecutions: []workflow.ExecutionRef{{ID: old.ID, SessionID: old.SessionID, Attempt: old.Attempt, ResourcesRetained: true}},
			}},
		},
		Executions: map[string]task.Record{old.ID: old, next.ID: next},
	}
	if result, found, err := state.predecessorClaim(next, poll, "closed_predecessor"); err != nil || !found || result.ID != old.ID {
		t.Fatalf("known stopped predecessor was not classified: id=%q found=%v err=%v", result.ID, found, err)
	}
	old.PauseStage, old.ResourcesRetained = "", false
	old.ClaimAttempted, old.ClaimObservation = false, nil
	old.CreateAttempted, old.CleanupVerified = true, true
	state.Executions[old.ID] = old
	if _, found, err := state.predecessorClaim(next, poll, "closed_predecessor"); err != nil || !found {
		t.Fatalf("verified cleanup predecessor missing: %v", err)
	}
	old.CleanupVerified = false
	state.Executions[old.ID] = old
	if _, found, err := state.predecessorClaim(next, poll, "closed_predecessor"); err != nil || found {
		t.Fatalf("unverified cleanup authorized retirement: %v", err)
	}
}

func TestUnpolledWorkIdentityRequiresDurableDiscoveryBeforeRetirement(t *testing.T) {
	t.Parallel()
	now := time.Now()
	state, fixture := executionClaimFixture(now)
	before := state.Executions[fixture.ID]
	before.ClaimAttempted = false
	before.CreateAttempted = true
	before.StopRequested = true
	before.State = task.Stopping
	state.Executions[before.ID] = before
	discovered := before
	discovered.Claim = task.Claim{ID: "queued-work", SessionID: before.SessionID}
	for name, mutate := range map[string]func(*task.Record, *task.Record){
		"active":          func(old, next *task.Record) { old.StopRequested, next.StopRequested = false, false },
		"foreign session": func(_, next *task.Record) { next.Claim.SessionID = "foreign" },
		"secret":          func(_, next *task.Record) { next.Claim.Secret = claimSecretFixture },
		"new poll":        func(_, next *task.Record) { next.ClaimAttempted = true },
		"launch":          func(_, next *task.Record) { next.ComputeAttempted = true },
		"wrong provider":  func(old, _ *task.Record) { old.Workflow.Binding.Provider = "openai" },
		"hosted":          func(old, _ *task.Record) { old.Workflow.Binding.Mode = task.ProviderHosted },
	} {
		t.Run(name, func(t *testing.T) {
			old, next := before, discovered
			mutate(&old, &next)
			if preservesClaimEvidence(old, next) {
				t.Fatal("invalid cleanup discovery accepted")
			}
		})
	}
	for name, mutate := range map[string]func(*task.Record){
		"discovery and closure":               func(r *task.Record) { r.State = task.Closed },
		"early verification":                  func(r *task.Record) { r.CleanupVerified = true },
		"combined discovery and verification": func(r *task.Record) { r.State = task.Closed; r.CleanupVerified = true },
	} {
		next := discovered
		mutate(&next)
		if preservesClaimEvidence(before, next) {
			t.Fatalf("accepted %s", name)
		}
	}
	saved, err := state.apply(claimUpdate(discovered), now)
	if err != nil {
		t.Fatal(err)
	}
	persisted := saved.privateExecution()
	for name, mutate := range map[string]func(*task.Record){
		"poll":         func(r *task.Record) { r.ClaimAttempted = true },
		"compute":      func(r *task.Record) { r.ComputeAttempted = true },
		"heartbeat":    func(r *task.Record) { r.Claim.ExpectedLastHeartbeat = "new" },
		"substitution": func(r *task.Record) { r.Claim.ID = "another" },
		"secret":       func(r *task.Record) { r.Claim.Secret = claimSecretFixture },
		"retained":     func(r *task.Record) { r.State = task.Closed; r.ResourcesRetained = true; r.CleanupVerified = true },
	} {
		next := persisted
		mutate(&next)
		if preservesClaimEvidence(persisted, next) {
			t.Fatalf("cleanup discovery allowed %s", name)
		}
	}
	closed := persisted
	closed.State = task.Closed
	closed.CleanupVerified = true
	final, err := state.apply(claimUpdate(closed), now)
	if err != nil {
		t.Fatal(err)
	}
	record := final.privateExecution()
	if !cleanupRetirementEligible(record) || record.Claim != discovered.Claim || record.ClaimAttempted || record.ClaimAcknowledged || record.ClaimObservation != nil || queueHeld(record) {
		t.Fatal("cleanup failed to preserve identity or invented poll evidence")
	}
	unverified := record
	unverified.CleanupVerified = false
	if preservesClaimEvidence(record, unverified) || preservesClaimEvidence(unverified, record) {
		t.Fatal("closed record changed verification after release")
	}
}

func TestClosedQueueAfterCreateRequiresVerificationBeforeRelease(t *testing.T) {
	t.Parallel()
	r := queueRecord()
	r.State, r.ExecutionBackend = task.Closed, "temporal"
	r.ClaimAttempted, r.StopRequested = false, true
	r.SessionID = ""
	if queueHeld(r) {
		t.Fatal("pristine reservation was quarantined")
	}
	r.CreateAttempted = true
	if !queueHeld(r) {
		t.Fatal("missing session after create released reservation")
	}
	r.SessionID = "session_prior"
	r.Claim = task.Claim{ID: "queued_work", SessionID: r.SessionID}
	before := r
	before.State = task.Stopping
	if !queueHeld(r) || preservesClaimEvidence(before, r) {
		t.Fatal("unverified shutdown released reservation")
	}
	r.ResourcesRetained = true
	if !queueHeld(r) || !preservesClaimEvidence(before, r) {
		t.Fatal("inspection must remain available with reservation held")
	}
	before = r
	before.PurgeRequested = true
	r.PurgeRequested, r.ResourcesRetained, r.CleanupVerified = true, false, true
	if queueHeld(r) || !preservesClaimEvidence(before, r) {
		t.Fatal("verified purge failed to release reservation")
	}
	before.PurgeRequested = false
	if preservesClaimEvidence(before, r) {
		t.Fatal("unrequested purge minted cleanup evidence")
	}
	r.PauseStage = task.PauseDeleting
	if queueHeld(r) {
		t.Fatal("verified deletion kept reservation")
	}
	r.SessionID = ""
	if !queueHeld(r) {
		t.Fatal("invalid verified receipt released reservation")
	}
}

func TestCreationCannotSeedQueueEvidence(t *testing.T) {
	t.Parallel()
	for name, seed := range map[string]func(*task.Record){
		"session":      func(r *task.Record) { r.SessionID = "session_old" },
		"work":         func(r *task.Record) { r.Claim = task.Claim{ID: "work_old", SessionID: "session_old"} },
		"poll":         func(r *task.Record) { o := ownedObservation(); r.ClaimObservation = &o },
		"history":      func(r *task.Record) { r.ClaimPollHistory = []task.PollObservation{emptyObservation()} },
		"acknowledged": func(r *task.Record) { r.ClaimAcknowledged = true },
		"verified":     func(r *task.Record) { r.CleanupVerified = true },
	} {
		t.Run(name, func(t *testing.T) {
			r := queueRecord()
			r.State, r.SessionID, r.ClaimAttempted = task.Accepted, "", false
			s := State{Executions: map[string]task.Record{r.ID: r}}
			// A repeated create normally replays the original execution.
			req := Request{Kind: "create-execution", Execution: &r}
			if _, err := s.apply(req, time.Now()); err != nil {
				t.Fatal(err)
			}
			seed(&r)
			if _, err := s.apply(req, time.Now()); err != task.ErrInvalid {
				t.Fatal("prepopulated queue evidence accepted")
			}
		})
	}
}
