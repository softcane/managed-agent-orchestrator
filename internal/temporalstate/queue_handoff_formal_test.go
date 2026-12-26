//go:build formal

package temporalstate

import (
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

func TestFormalQueueHandoff(t *testing.T) {
	type boundary struct {
		Wire, Receipt string
		Release       bool
	}
	rows := formal.Check[boundary](t, "QueueHandoff",
		"INVARIANTS NoTheft RetiredSafely SuccessorOwns NoGuess Export\nPROPERTY ReleaseProgress AdmissionProgress")
	if len(rows) != 7 {
		t.Fatalf("expected seven post-cleanup evidence combinations, got %d", len(rows))
	}
	for row := range rows {
		// Check the existing client using only facts available to it. Never
		// populate an original observation from a cleanup lookup or the wire.
		r := queueRecord()
		r.State, r.StopRequested = task.Closed, true
		r.Claim = task.Claim{ID: "work_old", SessionID: r.SessionID}
		switch row.Receipt {
		case "original":
			o := ownedObservation()
			r.ClaimObservation = &o
		case "foreign":
			o := ownedObservation()
			o.SessionID = "another_session"
			r.ClaimObservation = &o
		case "earlier":
			r.ClaimPollHistory = []task.PollObservation{emptyObservation()}
		case "buffered", "none", "journal":
			// No external receipt store exists in today's orchestrator.
		default:
			t.Fatalf("unexpected receipt %q", row.Receipt)
		}
		checkRelease(t, r, row.Receipt == "original")
		if row.Release != (row.Receipt == "original" || row.Receipt == "journal") {
			t.Fatalf("unexpected proposed release for %+v", row)
		}
	}

	for _, tc := range []struct{ fault, invariant string }{
		{"cleanupOnly", "NoTheft"},
		{"oldReceipt", "NoTheft"},
		{"alias", "NoTheft"},
		{"wrongItem", "RetiredSafely"},
		{"timeout", "RetiredSafely"},
		{"forceOnly", "RetiredSafely"},
		{"lateRelease", "SuccessorOwns"},
		{"duplicateRequest", "NoTheft"},
		// Positive witnesses. Negating these paths must fail.
		{"none", "NoRecoveredHandoff"},
		{"none", "NoIsolatedAdmission"},
	} {
		formal.Reject(t, "QueueHandoff", tc.fault, tc.invariant)
	}
	// A permanent loss of evidence precludes unconditional same-queue reuse.
	formal.RejectProgress(t, "QueueHandoff", "none", "AlwaysReuse")
}
