package temporalstate

import (
	"errors"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestCreationFailurePreservesOriginalDispatchEvidence(t *testing.T) {
	t.Parallel()
	intent := task.Record{State: task.Creating, CreateAttempted: true, Workflow: task.Workflow{Binding: task.Binding{Provider: "openai"}}}
	rejected := intent
	rejected.CreateFailure = &task.SessionCreateFailure{Stage: "dispatch", HTTPStatus: 400, Category: "invalid_request", DefinitelyNotCreated: true}
	rejected.State, rejected.Reason = task.Held, "session_create_rejected"
	if !preservesEvidence(intent, rejected) {
		t.Fatal("original rejection was not accepted")
	}
	if preservesEvidence(task.Record{}, rejected) {
		t.Fatal("rejection was accepted without persisted dispatch intent")
	}
	closed := rejected
	closed.State, closed.Reason, closed.StopRequested = task.Closed, "", true
	if !preservesEvidence(rejected, closed) {
		t.Fatal("closing a definitively rejected attempt lost its diagnostic")
	}
	closed.CreateFailure = nil
	if preservesEvidence(rejected, closed) {
		t.Fatal("definitive rejection evidence was cleared")
	}
	conflicting := rejected
	conflicting.SessionID = "session"
	if preservesEvidence(rejected, conflicting) {
		t.Fatal("verified session was attached to definitively rejected create")
	}
	ambiguous := intent
	ambiguous.CreateFailure = &task.SessionCreateFailure{Stage: "dispatch", Category: "transport_error"}
	ambiguous.Reason = "session_create_unconfirmed"
	if !preservesEvidence(intent, ambiguous) {
		t.Fatal("transport ambiguity diagnostic was rejected")
	}
	unresolved := ambiguous
	unresolved.State, unresolved.StopRequested = task.Closed, true
	if preservesEvidence(ambiguous, unresolved) {
		t.Fatal("ambiguous outcome closed without identity reconciliation")
	}
	recovered := ambiguous
	recovered.SessionID, recovered.State, recovered.Reason = "recovered", task.Running, ""
	if !preservesEvidence(ambiguous, recovered) {
		t.Fatal("original ambiguous diagnostic prevented identity reconciliation")
	}
	forged := ambiguous
	forged.CreateFailure = rejected.CreateFailure
	if preservesEvidence(ambiguous, forged) {
		t.Fatal("ambiguous outcome was reclassified without original evidence")
	}
}

func TestCreationFailureProjectionRequiresMatchingExecution(t *testing.T) {
	t.Parallel()
	failure := &task.SessionCreateFailure{Stage: "dispatch", HTTPStatus: 403, Category: "forbidden", DefinitelyNotCreated: true}
	member := workflow.Member{ID: "member", ExecutionID: "current", Attempt: 1, Materialized: true}
	before := workflow.Record{ID: "task", Members: []workflow.Member{member}}
	member.CreateFailure = failure
	after := workflow.Record{ID: "task", Members: []workflow.Member{member}}
	state := State{Executions: map[string]task.Record{"current": {ID: "current", WorkItemID: "member", ParentID: "task", Attempt: 1}}}
	if err := state.validateCreateFailureProjections(before, after); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("unbacked projection returned %v", err)
	}
	child := state.Executions["current"]
	child.CreateFailure = failure
	state.Executions["current"] = child
	if err := state.validateCreateFailureProjections(before, after); err != nil {
		t.Fatal(err)
	}
	if preservesMember(member, before.Members[0]) {
		t.Fatal("member update removed the saved failure evidence")
	}
}
