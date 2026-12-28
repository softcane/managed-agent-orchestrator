//go:build formal

package temporalstate

import (
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

func TestFormalCancellation(t *testing.T) {
	type boundary struct {
		History, Identity                              string
		Attempted, Closed, Verified, Eligible, Release bool
	}
	rows := formal.Check[boundary](t, "Cancellation", "INVARIANTS NoTheft Bound SafeRelease Export\nPROPERTY Progress")
	if len(rows) != 54 {
		t.Fatalf("expected 54 cancellation combinations, got %d", len(rows))
	}
	for row := range rows {
		r := queueRecord()
		r.Workflow.Binding = nativeQueueAuthorityFixture(r.Workflow.Binding)
		r.ParentID, r.ExecutionBackend = "parent", "temporal"
		r.CreateAttempted, r.StopRequested, r.ClaimAttempted = true, true, row.Attempted
		r.CleanupVerified = row.Verified
		if row.Closed {
			r.State = task.Closed
		}
		switch row.Identity {
		case "missing":
		case "exact":
			r.Claim = task.Claim{ID: "work_old", SessionID: r.SessionID}
		case "foreign":
			r.Claim = task.Claim{ID: "work_old", SessionID: "session_other"}
		default:
			t.Fatalf("unexpected identity %q", row.Identity)
		}
		switch row.History {
		case "none":
		case "empty":
			r.ClaimPollHistory = []task.PollObservation{emptyObservation()}
		case "retired":
			o := ownedObservation()
			o.WorkID, o.SessionID = "work_prior", "session_prior"
			o.State, o.Disposition = "stopped", task.CrossTaskRetiredDisposition
			r.ClaimPollHistory = []task.PollObservation{o}
		default:
			t.Fatalf("unexpected history %q", row.History)
		}
		if cleanupRetirementEligible(r) != row.Eligible || (queueRetirement(r) != nil) != row.Eligible {
			t.Fatalf("cleanup retirement disagrees with model for %+v", row)
		}
		checkRelease(t, r, row.Release)
	}
	formal.Reject(t, "Cancellation", "releaseOnClose", "SafeRelease")
	formal.Reject(t, "Cancellation", "ignoreIntent", "NoTheft")
	formal.Reject(t, "Cancellation", "oldEmpty", "NoTheft")
	formal.Reject(t, "Cancellation", "wrongSession", "Bound")
	formal.Reject(t, "Cancellation", "early", "Bound")
	formal.Reject(t, "Cancellation", "none", "NoDelivery")
}
