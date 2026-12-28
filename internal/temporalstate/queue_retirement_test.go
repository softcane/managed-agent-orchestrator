package temporalstate

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func nativeQueueAuthorityFixture(binding task.Binding) task.Binding {
	binding.RuntimeScope = strings.Repeat("a", 64)
	binding.QueueScope = strings.Repeat("b", 64)
	return binding
}

func TestClosedQueueWorkReceiptRequiresSettledNativeOwnership(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*task.Record)
		valid  bool
	}{
		{name: "original owned work", valid: true},
		{name: "ack without original observation", change: func(r *task.Record) { r.ClaimObservation = nil; r.ClaimAcknowledged = true }},
		{name: "active execution", change: func(r *task.Record) { r.State = task.Running }},
		{name: "retained work", change: func(r *task.Record) { r.ResourcesRetained = true }},
		{name: "native inspection retention", change: func(r *task.Record) { r.ResourcesRetained = true; r.Workflow.InspectionRetention = true }},
		{name: "retained paused workspace after native shutdown", change: func(r *task.Record) { r.ResourcesRetained = true; r.PauseStage = task.PauseRetained }, valid: true},
		{name: "missing runtime scope", change: func(r *task.Record) { r.Workflow.Binding.RuntimeScope = "" }},
		{name: "invalid queue scope", change: func(r *task.Record) { r.Workflow.Binding.QueueScope = "invalid" }},
		{name: "discovered for cleanup", change: func(r *task.Record) { r.ClaimObservation = nil }},
		{name: "ambiguous original poll", change: func(r *task.Record) { r.ClaimObservation = &task.PollObservation{Failure: "transport_error"} }},
		{name: "foreign work", change: func(r *task.Record) { r.ClaimObservation.WorkID = "unowned" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			prior := queueRecord()
			prior.Workflow.Binding = nativeQueueAuthorityFixture(prior.Workflow.Binding)
			prior.ParentID, prior.ExecutionBackend, prior.State = "prior", durable.Backend, task.Closed
			original := ownedObservation()
			prior.ClaimObservation = &original
			prior.Claim = task.Claim{ID: original.WorkID, SessionID: original.SessionID, Secret: "fixture-private"}
			if tt.change != nil {
				tt.change(&prior)
			}
			receipt := queueRetirement(prior)
			if (receipt != nil) != tt.valid {
				t.Fatalf("valid receipt=%t, want %t", receipt != nil, tt.valid)
			}
			if receipt != nil && (receipt.WorkID != prior.Claim.ID || receipt.Namespace != prior.Namespace ||
				receipt.ExecutionID != prior.ID || receipt.AuthorityDigest != nativeQueueAuthorityDigest(prior.Workflow.Binding)) {
				t.Fatal("receipt did not preserve the exact prior identity")
			}
		})
	}
}

func TestCrossTaskRetirementRechecksAuthorityAfterProof(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		afterProof func(*State)
		unverified bool
		want       error
	}{
		{name: "must have proof", unverified: true, want: task.ErrConflict},
		{name: "cancel received while verifying", afterProof: func(s *State) { s.Durable.DesiredState = durable.Cancelled }, want: task.ErrConflict},
		{name: "new revision while verifying", afterProof: func(s *State) {
			current := s.Executions["new"]
			current.Revision++
			s.Executions[current.ID] = current
		}, want: task.ErrConflict},
		{name: "fence lost while verifying", afterProof: func(s *State) { delete(s.Locks, "new") }, want: task.ErrConflict},
		{name: "verified current attempt"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			current := queueRecord()
			current.Workflow.Binding = nativeQueueAuthorityFixture(current.Workflow.Binding)
			current.ID, current.SessionID, current.ParentID, current.WorkItemID = "new", "session_new", "task_new", "member"
			current.ExecutionBackend, current.Attempt, current.Revision = durable.Backend, 1, 2
			poll := ownedObservation()
			poll.State = "stopped"
			current.ClaimObservation = &poll
			s := New(workflow.Record{ID: current.ParentID, Namespace: current.Namespace, ExecutionBackend: durable.Backend, Deadline: now.Add(time.Hour)}, "digest")
			s.Executions[current.ID] = current
			s.Locks[current.ID] = Lock{Owner: "writer", Until: now.Add(time.Minute)}
			s.Durable.WorkItems = []durable.WorkItem{{ID: current.WorkItemID, ActiveAttempt: 1,
				Attempts: []durable.Attempt{{Generation: 1, ExecutionID: current.ID}}}}
			classified := poll
			classified.Disposition = task.CrossTaskRetiredDisposition
			next := current
			next.ClaimObservation, next.ClaimAttempted = nil, false
			next.ClaimPollHistory = []task.PollObservation{classified}
			req := Request{Kind: "execution", Execution: &next, Revision: current.Revision, Owner: "writer"}
			lookup, allowed := s.crossTaskRetirement(req, now)
			if !allowed || lookup.WorkID != poll.WorkID || lookup.ExecutionID != current.ID {
				t.Fatal("lookup did not use the exact persisted poll")
			}
			req.verifiedRetirement = !tt.unverified
			if tt.afterProof != nil {
				tt.afterProof(s)
			}
			_, err := s.saveExecution(req, now)
			if !errors.Is(err, tt.want) {
				t.Fatalf("save error = %v, want %v", err, tt.want)
			}
			stored := s.Executions[current.ID]
			if tt.want != nil && (!stored.ClaimAttempted || stored.ClaimObservation == nil || len(stored.ClaimPollHistory) != 0) {
				t.Fatal("rejected update cleared or modified the original poll")
			}
			if tt.want == nil && (stored.ClaimAttempted || stored.ClaimObservation != nil || len(stored.ClaimPollHistory) != 1) {
				t.Fatal("verified update did not persist the retirement before resetting the poll")
			}
		})
	}
}

func TestCleanupRetirementRequiresVerifiedShutdownWithoutPollAuthority(t *testing.T) {
	t.Parallel()
	r := queueRecord()
	r.Workflow.Binding = nativeQueueAuthorityFixture(r.Workflow.Binding)
	r.ParentID, r.ExecutionBackend, r.State = "prior", durable.Backend, task.Closed
	r.Claim = task.Claim{ID: "queued_work", SessionID: r.SessionID}
	r.ClaimAttempted = false
	r.StopRequested, r.CreateAttempted, r.CleanupVerified = true, true, true
	r.ClaimPollHistory = []task.PollObservation{emptyObservation()}
	if proof := queueRetirement(r); proof == nil || proof.WorkID != r.Claim.ID || proof.SessionID != r.SessionID {
		t.Fatal("verified cleanup lost work identity")
	}
	if task.ReceivedOwnedClaim(r) || task.HasClaimSecretEvidence(r) {
		t.Fatal("cleanup fabricated an original response")
	}
	for name, mutate := range map[string]func(*task.Record){
		"open":                     func(r *task.Record) { r.State = task.Stopping },
		"unverified":               func(r *task.Record) { r.CleanupVerified = false },
		"retained":                 func(r *task.Record) { r.ResourcesRetained = true },
		"paused":                   func(r *task.Record) { r.PauseStage = task.PauseRetained },
		"no stop":                  func(r *task.Record) { r.StopRequested = false },
		"no creation":              func(r *task.Record) { r.CreateAttempted = false },
		"foreign session":          func(r *task.Record) { r.Claim.SessionID = "different" },
		"invalid work":             func(r *task.Record) { r.Claim.ID = "bad/id" },
		"pending poll after empty": func(r *task.Record) { r.ClaimAttempted = true },
		"lost transport":           func(r *task.Record) { r.ClaimObservation = &task.PollObservation{Failure: "transport_error"} },
		"ambiguous history":        func(r *task.Record) { r.ClaimPollHistory = []task.PollObservation{ownedObservation()} },
		"worker":                   func(r *task.Record) { r.Worker.WorkerID = "worker" },
		"acknowledged":             func(r *task.Record) { r.ClaimAcknowledged = true },
		"compute":                  func(r *task.Record) { r.ComputeAttempted = true },
		"heartbeat":                func(r *task.Record) { r.Claim.ExpectedLastHeartbeat = "observed" },
		"secret":                   func(r *task.Record) { r.Claim.Secret = claimSecretFixture },
	} {
		candidate := r
		mutate(&candidate)
		if queueRetirement(candidate) != nil {
			t.Fatalf("issued cleanup receipt despite %s", name)
		}
	}
}
