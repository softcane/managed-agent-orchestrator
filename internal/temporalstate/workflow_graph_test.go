package temporalstate

import (
	"slices"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestMemberResultRevision(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		role       string
		closeAfter bool
		change     func(*workflow.Record)
		want       bool
	}{
		{"worker correction", "analyst", false, appendCorrection, true},
		{"coordinator follow-up", "coordinator", false, appendCorrection, true},
		{"closed after first result", "analyst", true, appendCorrection, false},
		{"change accepted close policy", "analyst", true, func(next *workflow.Record) {
			next.Members[0].Workflow.CloseAfterResult = false
			appendCorrection(next)
		}, false},
		{"handshake step", "analyst", false, func(next *workflow.Record) {
			next.Members[0].AwaitingResponse = true
		}, true},
		{"overwrite accepted runtime environment", "analyst", false, func(next *workflow.Record) {
			next.Members[0].RuntimeEnvironmentID = "replacement"
		}, false},
		{"repoint to previously saved result", "analyst", false, func(next *workflow.Record) {
			next.Members[0].ResultID = "first"
		}, false},
		{"change outcome without correction", "analyst", false, func(next *workflow.Record) {
			next.Members[0].Outcome = "limited"
		}, false},
		{"append result for another member", "analyst", false, func(next *workflow.Record) {
			appendCorrection(next)
			next.Results[len(next.Results)-1].MemberID = "other"
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			member := workflow.Member{
				ID: "member", Role: tt.role, ResultID: "second", Outcome: "success", State: task.Running,
				RuntimeEnvironmentID: "original", Workflow: task.Workflow{CloseAfterResult: tt.closeAfter},
			}
			previous := workflow.Record{
				Members: []workflow.Member{member},
				Results: []workflow.ResultRef{
					{ID: "first", MemberID: member.ID, Role: member.Role, Outcome: member.Outcome},
					{ID: "second", MemberID: member.ID, Role: member.Role, Outcome: member.Outcome},
				},
			}
			next := previous
			next.Members = slices.Clone(previous.Members)
			next.Results = slices.Clone(previous.Results)
			tt.change(&next)
			if got := preservesWorkflowGraph(previous, next); got != tt.want {
				t.Fatalf("preserves graph = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestDeliveryResponseEvidence(t *testing.T) {
	t.Parallel()
	previous := workflow.Delivery{RequiresResponse: true, Confirmed: true}
	next := previous
	next.Responded = true
	if !preservesDelivery(previous, next) {
		t.Fatal("could not persist first response evidence")
	}
	if preservesDelivery(next, previous) {
		t.Fatal("could clear persisted response evidence")
	}
	previous = next
	next.RequiresResponse = false
	if preservesDelivery(previous, next) {
		t.Fatal("could edit the accepted response requirement")
	}
}

func appendCorrection(next *workflow.Record) {
	member := &next.Members[0]
	member.ResultID = "third"
	member.Outcome = "limited"
	next.Results = append(next.Results, workflow.ResultRef{
		ID: member.ResultID, MemberID: member.ID, Role: member.Role, Outcome: member.Outcome,
	})
}

func TestReplyDispatchLedgerRequiresProofBeforeRetry(t *testing.T) {
	t.Parallel()
	record := func(attempted bool, dispatches, proofs int64) workflow.Record {
		return workflow.Record{
			Workflow: task.Workflow{ContractVersion: task.DeadlineContract},
			Actions: []workflow.Action{{ID: "reply", ReplyAttempted: attempted,
				ReplyDispatches: dispatches, ReplyNotDispatched: proofs}},
		}
	}
	fresh := record(false, 0, 0)
	dispatch := record(true, 1, 0)
	proved := record(true, 1, 1)
	retry := record(true, 2, 1)
	legacyAmbiguous := record(true, 0, 0)
	for _, tc := range []struct {
		name           string
		previous, next workflow.Record
		allowed        bool
	}{
		{"first intent", fresh, dispatch, true},
		{"definitive no-dispatch proof", dispatch, proved, true},
		{"idempotent proof save", proved, proved, true},
		{"retry after proof", proved, retry, true},
		{"retry ambiguous dispatch", dispatch, record(true, 2, 0), false},
		{"proof without intent", fresh, record(false, 0, 1), false},
		{"intent and proof same write", fresh, proved, false},
		{"clear attempted bit", dispatch, fresh, false},
		{"clear proof", proved, dispatch, false},
		{"infer proof for historical ambiguity", legacyAmbiguous, proved, false},
		{"retry historical ambiguity", legacyAmbiguous, dispatch, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if allowed := preservesWorkflowGraph(tc.previous, tc.next); allowed != tc.allowed {
				t.Fatalf("allowed %t, want %t", allowed, tc.allowed)
			}
		})
	}
	if newGraphWorkAllowed(proved, retry, time.Now()) {
		t.Fatal("retry granted after original deadline")
	}
	if !newGraphWorkAllowed(dispatch, proved, time.Now()) {
		t.Fatal("original no-dispatch proof blocked after original deadline")
	}
}
