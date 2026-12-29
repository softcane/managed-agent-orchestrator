package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type terminalWorkerRuntime struct {
	task.QueueRuntime
	task.TeamRuntime
	calls       []task.ToolCall
	listErr     error
	closeErr    error
	closes      int
	stops       int
	beforeClose func()
}

func (*terminalWorkerRuntime) ValidateBinding(task.Binding) error { return nil }
func (r *terminalWorkerRuntime) ListCalls(context.Context, task.CreateRequest, string) ([]task.ToolCall, error) {
	return r.calls, r.listErr
}
func (r *terminalWorkerRuntime) Close(context.Context, task.CreateRequest, string) error {
	if r.beforeClose != nil {
		r.beforeClose()
	}
	r.closes++
	return r.closeErr
}
func (r *terminalWorkerRuntime) StopWork(context.Context, task.Binding, task.Claim) error {
	r.stops++
	return nil
}

type terminalWorkerCompute struct{ deletes int }

func (*terminalWorkerCompute) Ensure(context.Context, task.Record) (task.SandboxObservation, error) {
	return task.SandboxObservation{}, task.ErrUnavailable
}
func (c *terminalWorkerCompute) Delete(context.Context, task.Record) (bool, error) {
	c.deletes++
	return true, nil
}

type terminalWorkerGraph struct {
	*fixtureWorkflowStore
	result Result
}

func (s *terminalWorkerGraph) Result(_ context.Context, namespace, id, resultID string) (Result, error) {
	if namespace != s.result.Namespace || id != s.result.TaskID || resultID != s.result.ID {
		return Result{}, task.ErrNotFound
	}
	return s.result, nil
}

func terminalWorkerFixture() (Record, task.Record, Result, task.ToolCall) {
	r := temporalRecord()
	r.Members[0].Materialized = true
	r.Members[0].State = task.Running
	r.Members[0].SessionID = "lead-session"
	worker := Member{ID: "worker", Role: "analyst", ExecutionID: executionID("worker", 1), Attempt: 1, Materialized: true, State: task.Running, SessionID: "worker-session", ResultID: "incomplete-result", Outcome: "incomplete", Workflow: task.Workflow{Role: "analyst", Binding: task.Binding{Provider: "anthropic", Mode: task.OrchestratorManaged, EnvironmentID: "shared-queue"}}}
	r.Members = append(r.Members, worker, Member{ID: "sibling", Role: "analyst", ExecutionID: executionID("sibling", 1), Attempt: 1, State: task.Accepted, Workflow: worker.Workflow})
	call := task.ToolCall{ID: "result-call", TurnID: "turn-1", Name: "workflow_result", Arguments: `{"complete_task":false,"outcome":"incomplete","outputs":[],"limitations":"Saved partial work; request a follow-up assignment."}`}
	actionID := "action-" + hash([]string{r.ID, worker.ExecutionID, call.TurnID, call.ID})[:32]
	result := Result{ID: worker.ResultID, TaskID: r.ID, Namespace: r.Namespace, MemberID: worker.ID, Role: worker.Role, Outcome: worker.Outcome, Limitations: "Saved partial work; request a follow-up assignment.", ActionID: actionID}
	r.Results = []ResultRef{resultRef(result)}
	r.Actions = []Action{{ID: actionID, MemberID: worker.ID, ExecutionID: worker.ExecutionID, ReplyAttempted: true, Held: true, Reason: "reply_outcome_unknown", Reply: task.ToolReply{Call: call, Content: encode(map[string]string{"result_id": result.ID, "acceptance": "committed"})}}}
	enqueueResult(&r, result)
	child := task.Record{ID: worker.ExecutionID, WorkItemID: worker.ID, ParentID: r.ID, Attempt: 1, ExecutionBackend: "temporal", Namespace: r.Namespace, State: task.Running, Workflow: worker.Workflow, SessionID: worker.SessionID, RuntimeConnected: true, RuntimeTerminal: true, Deadline: r.Deadline, ClaimAttempted: true, ClaimAcknowledged: true, Claim: task.Claim{ID: "worker-work", SessionID: worker.SessionID, Secret: "fixture-work-secret"}, ClaimObservation: &task.PollObservation{Received: true, WorkID: "worker-work", SessionID: worker.SessionID, EnvironmentID: "shared-queue", State: "queued", SecretPresent: true, HTTPStatus: 200}}
	return r, child, result, call
}

func TestTerminalSavedResultRequestsCleanup(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name          string
		terminal      bool
		pending       bool
		newCall       bool
		changedCall   bool
		changedNumber bool
		listErr       error
		incoming      bool
		wantStop      bool
		wantRecovery  bool
	}{
		{name: "terminal incomplete result", terminal: true, wantStop: true},
		{name: "same saved result pending native reply", terminal: true, pending: true, wantStop: true},
		{name: "running idle worker stays open"},
		{name: "new verified call must first be processed", terminal: true, newCall: true},
		{name: "changed saved call remains held", terminal: true, changedCall: true},
		{name: "large integer argument differs exactly", terminal: true, changedNumber: true},
		{name: "unavailable call history cannot prove settled", terminal: true, listErr: task.ErrUnavailable},
		{name: "unread inbound notification needs recovery", terminal: true, incoming: true, wantStop: true, wantRecovery: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r, child, result, call := terminalWorkerFixture()
			child.RuntimeTerminal = test.terminal
			runtime := &terminalWorkerRuntime{listErr: test.listErr}
			if test.pending {
				runtime.calls = []task.ToolCall{call}
			}
			if test.newCall {
				runtime.calls = []task.ToolCall{{ID: "pending-status", Name: "workflow_status", Arguments: `{}`}}
			}
			if test.changedCall {
				call.Arguments = `{"complete_task":false,"outcome":"success","outputs":[]}`
				runtime.calls = []task.ToolCall{call}
			}
			if test.changedNumber {
				r.Actions[0].Reply.Call.Arguments = `{"value":9007199254740992}`
				call.Arguments = `{"value":9007199254740993}`
				runtime.calls = []task.ToolCall{call}
			}
			if test.incoming {
				r.Deliveries = append(r.Deliveries, Delivery{ID: "inbound", SenderID: "lead", RecipientID: "worker", Message: task.Message{ID: "inbound", Text: "New observation."}})
			}
			originalRefs := append([]ResultRef(nil), r.Results...)
			originalDeliveries := append([]Delivery(nil), r.Deliveries...)
			store := &terminalWorkerGraph{fixtureWorkflowStore: &fixtureWorkflowStore{saved: r}, result: result}
			engine, err := NewEngine(store, fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}, runtime, &terminalWorkerCompute{})
			if err != nil {
				t.Fatal(err)
			}
			engine.Authority = allowedAttempt{}
			engine.Tools = &preparationTools{}
			if err := engine.ProcessTools(t.Context(), r.Namespace, r.ID, "worker", child.ID); err != nil {
				t.Fatal(err)
			}
			worker := store.saved.Members[1]
			if worker.StopRequested != test.wantStop || worker.RecoveryRequested != test.wantRecovery || worker.ResultID != result.ID || worker.Outcome != "incomplete" || worker.Attempt != 1 || len(worker.PriorExecutions) != 0 || !reflect.DeepEqual(store.saved.Results, originalRefs) || !reflect.DeepEqual(store.saved.Deliveries, originalDeliveries) {
				t.Fatal("terminal classification changed saved work or chose the wrong lifecycle")
			}
			if runtime.closes != 0 || runtime.stops != 0 || store.saved.Actions[0].Retired || store.saved.Actions[0].ReplyConfirmed {
				t.Fatal("stop intent performed cleanup or fabricated reply confirmation")
			}
			if test.newCall && len(store.saved.Actions) != 2 {
				t.Fatal("terminal processing discarded a new verified tool call")
			}
		})
	}
}

func TestTerminalCleanupDoesNotClearUnknownClaimFence(t *testing.T) {
	t.Parallel()
	r, child, result, _ := terminalWorkerFixture()
	child.Claim = task.Claim{}
	child.ClaimAcknowledged = false
	child.ClaimObservation = &task.PollObservation{Failure: "transport_error"}
	store := &terminalWorkerGraph{fixtureWorkflowStore: &fixtureWorkflowStore{saved: r}, result: result}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}}
	runtime := &terminalWorkerRuntime{}
	engine, err := NewEngine(store, executions, runtime, &terminalWorkerCompute{})
	if err != nil {
		t.Fatal(err)
	}
	engine.Authority = allowedAttempt{}
	if err := engine.ProcessTools(t.Context(), r.Namespace, r.ID, "worker", child.ID); err != nil {
		t.Fatal(err)
	}
	if err := engine.CleanupMember(t.Context(), r.Namespace, r.ID, "worker", child.ID); err != nil {
		t.Fatal(err)
	}
	saved := executions.records[child.ID]
	if saved.State != task.Held || !saved.ClaimAttempted || saved.ClaimObservation == nil || saved.ClaimObservation.Failure != "transport_error" || saved.Claim.ID != "" || store.saved.Members[1].RecoveryRequested || runtime.stops != 0 {
		t.Fatal("terminal saved result cleared an unresolved claim or authorized unknown work cleanup")
	}

}

type oneShotReplacementRuntime struct {
	*terminalWorkerRuntime
	replies int
}

func (*oneShotReplacementRuntime) HasReply(context.Context, task.CreateRequest, string, task.ToolReply) (bool, error) {
	return false, nil
}
func (r *oneShotReplacementRuntime) SubmitReply(context.Context, task.CreateRequest, string, task.ToolReply) error {
	r.replies++
	return nil
}
func (*oneShotReplacementRuntime) Observe(context.Context, task.CreateRequest, string, task.Claim) (task.Observation, error) {
	return task.Observation{Connected: true}, nil
}

func oneShotReplacementFixture(t *testing.T) (*Engine, *terminalWorkerGraph, *oneShotReplacementRuntime, Delivery) {
	t.Helper()
	r, child, result, _ := terminalWorkerFixture()
	worker := &r.Members[1]
	worker.Workflow.CloseAfterResult = true
	worker.State = task.Closed
	worker.StopRequested = true
	child.Workflow = worker.Workflow
	child.State = task.Closed
	child.StopRequested = true
	child.Claim.Secret = ""
	notification := Delivery{ID: "pending-notification", SenderID: "lead", RecipientID: worker.ID, RecipientExecutionID: worker.ExecutionID, Attempted: true, Held: true, Reason: "message_outcome_unknown", Message: task.Message{ID: "pending-notification", Text: "Use the preserved publication as input."}}
	r.Deliveries = append(r.Deliveries, notification)
	store := &terminalWorkerGraph{fixtureWorkflowStore: &fixtureWorkflowStore{saved: r}, result: result}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}}
	runtime := &oneShotReplacementRuntime{terminalWorkerRuntime: &terminalWorkerRuntime{}}
	engine, err := NewEngine(store, executions, runtime, &terminalWorkerCompute{})
	if err != nil {
		t.Fatal(err)
	}
	engine.Authority = allowedAttempt{}
	engine.Tools = &preparationTools{}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, worker.ID, worker.ExecutionID, "Inspect the durable inbox; the original result remains saved."); err != nil {
		t.Fatal(err)
	}
	current := &store.saved.Members[1]
	current.Materialized = true
	current.State = task.Running
	current.SessionID = "replacement-session"
	replacement := child
	replacement.ID = current.ExecutionID
	replacement.Attempt = current.Attempt
	replacement.SessionID = current.SessionID
	replacement.State = task.Running
	replacement.StopRequested = false
	replacement.RuntimeTerminal = false
	replacement.Claim = task.Claim{ID: "replacement-work", SessionID: current.SessionID, Secret: "fixture-replacement-secret"}
	replacement.ClaimObservation = &task.PollObservation{Received: true, WorkID: replacement.Claim.ID, SessionID: current.SessionID, EnvironmentID: current.Workflow.Binding.EnvironmentID, State: "queued", SecretPresent: true, HTTPStatus: 200}
	executions.records[replacement.ID] = replacement
	for i := range store.saved.Deliveries {
		d := &store.saved.Deliveries[i]
		if d.RecipientID == current.ID && d.SupersededBy == "" {
			d.Attempted = true
			d.Held = true
			d.Reason = "message_outcome_unknown"
			d.RecipientExecutionID = current.ExecutionID
			notification = *d
		}
	}
	runtime.calls = []task.ToolCall{{ID: "replacement-status", Name: "workflow_status", Arguments: `{}`}, {ID: "replacement-read", Name: "workflow_read_message", Arguments: encode(messageReadInput{MessageID: notification.ID})}}
	return engine, store, runtime, notification
}

func TestOneShotReplacementCanReadInboxWithoutReopeningEffects(t *testing.T) {
	t.Parallel()
	engine, store, runtime, notification := oneShotReplacementFixture(t)
	r := store.saved
	current := r.Members[1]
	if err := engine.ProcessTools(t.Context(), r.Namespace, r.ID, current.ID, current.ExecutionID); err != nil {
		t.Fatal(err)
	}
	for _, action := range store.saved.Actions[1:] {
		if action.Reply.IsError {
			t.Fatal("one-shot result blocked read-only status or inbox access")
		}
	}
	if len(store.saved.Actions) != 3 || DeliveryReceived(store.saved, notification) {
		t.Fatal("read-only calls were not saved normally or an unconfirmed read counted as received")
	}
	if err := engine.Reply(t.Context(), r.Namespace, r.ID); err != nil {
		t.Fatal(err)
	}
	if !DeliveryReceived(store.saved, notification) || runtime.replies != 2 {
		t.Fatal("acknowledged one-shot inbox read did not settle its notification")
	}
	for _, name := range []string{"workflow_result", "workflow_delegate", "workflow_message"} {
		content, result, err := engine.effect(t.Context(), &store.saved, current, "rejected-effect", task.ToolCall{Name: name, Arguments: `{}`})
		if !errors.Is(err, errAssignmentComplete) || result != nil || content != "" {
			t.Fatalf("expected completed assignment to block %s, got %v", name, err)
		}
	}
	if resultReplied(store.saved, current.ID) {
		t.Fatal("archived uncertain result reply was falsely confirmed")
	}
	if !temporalResultSettled(store.saved, current.ID) {
		t.Fatal("exact retired result receipt was not recognized for automatic cleanup")
	}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, current.ID, current.ExecutionID); err != nil {
		t.Fatal(err)
	}
	saved := store.saved.Members[1]
	if saved.State != task.Closed || saved.ResultID != current.ResultID || saved.Outcome != "incomplete" || saved.Attempt != 2 || runtime.closes != 1 || runtime.stops != 1 {
		t.Fatal("settled one-shot replacement did not clean up without revising its original result")
	}
	if store.saved.Actions[0].ReplyConfirmed || !store.saved.Actions[0].Retired {
		t.Fatal("automatic cleanup changed historical native acknowledgement evidence")
	}
}

func TestOneShotAutomaticCleanupRequiresExactArchivedResultAndReceivedInbox(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		alter       func(*Record)
		acknowledge bool
	}{
		{name: "wrong archived execution", acknowledge: true, alter: func(r *Record) { r.Members[1].PriorExecutions[0].ID = "not-the-result-execution" }},
		{name: "archive is not strictly prior", acknowledge: true, alter: func(r *Record) { r.Members[1].PriorExecutions[0].Attempt = r.Members[1].Attempt }},
		{name: "receipt refers to stale result", acknowledge: true, alter: func(r *Record) {
			r.Actions[0].Reply.Content = encode(map[string]string{"result_id": "other-result", "acceptance": "committed"})
		}},
		{name: "receipt is an error", acknowledge: true, alter: func(r *Record) { r.Actions[0].Reply.IsError = true }},
		{name: "notification read remains unacknowledged"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			engine, store, runtime, _ := oneShotReplacementFixture(t)
			r := store.saved
			current := r.Members[1]
			if err := engine.ProcessTools(t.Context(), r.Namespace, r.ID, current.ID, current.ExecutionID); err != nil {
				t.Fatal(err)
			}
			if test.acknowledge {
				if err := engine.Reply(t.Context(), r.Namespace, r.ID); err != nil {
					t.Fatal(err)
				}
			}
			if test.alter != nil {
				test.alter(&store.saved)
			}
			if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, current.ID, current.ExecutionID); err != nil {
				t.Fatal(err)
			}
			if store.saved.Members[1].StopRequested || store.saved.Members[1].State == task.Closed || runtime.closes != 0 || runtime.stops != 0 {
				t.Fatal("insufficient archived-result or inbox evidence authorized automatic cleanup")
			}
		})
	}
}

func (*terminalWorkerRuntime) Capabilities(b task.Binding) task.Capabilities {
	return task.Capabilities{Queue: b.Provider == "anthropic" && task.UsesSandbox(b), Cancellation: true, Recovery: true}
}

func TestTerminalCoordinatorRetiresFinalReplyOnlyAfterClosure(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := &r.Members[0]
	m.Materialized, m.State, m.SessionID = true, task.Running, "lead-session"
	m.Workflow.Binding = task.Binding{Provider: "openai", Mode: task.ProviderHosted}
	m.ResultID, m.Outcome = "final", "success"
	r.LatestResultID, r.CompletedRevision, r.State = m.ResultID, r.WorkRevision, "completed"
	call := task.ToolCall{ID: "final-call", TurnID: "turn", Name: "workflow_result", Arguments: `{"complete_task":true,"outcome":"success"}`}
	actionID := "action-" + hash([]string{r.ID, m.ExecutionID, call.TurnID, call.ID})[:32]
	result := Result{ID: m.ResultID, ActionID: actionID, MemberID: m.ID, Role: m.Role, Outcome: m.Outcome, CompleteTask: true, Namespace: r.Namespace, TaskID: r.ID}
	r.Results = []ResultRef{resultRef(result)}
	r.Actions = []Action{{ID: actionID, MemberID: m.ID, ExecutionID: m.ExecutionID, Held: true, ReplyAttempted: true,
		Reason: "reply_outcome_unknown", Reply: task.ToolReply{Call: call, Content: `{"result_id":"final","acceptance":"committed"}`}}}
	child := task.Record{ID: m.ExecutionID, WorkItemID: m.ID, ParentID: r.ID, Attempt: 1, ExecutionBackend: "temporal",
		Namespace: r.Namespace, State: task.Running, Workflow: m.Workflow, SessionID: m.SessionID, Deadline: r.Deadline,
		RuntimeConnected: true, RuntimeTerminal: true, Reason: "provider_session_terminal"}
	store := &terminalWorkerGraph{fixtureWorkflowStore: &fixtureWorkflowStore{saved: r}, result: result}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}}
	runtime := &terminalWorkerRuntime{calls: []task.ToolCall{call}}
	engine, err := NewEngine(store, executions, runtime, &terminalWorkerCompute{})
	if err != nil {
		t.Fatal(err)
	}
	engine.Authority = allowedAttempt{}
	if err := engine.ProcessTools(t.Context(), r.Namespace, r.ID, m.ID, child.ID); err != nil {
		t.Fatal(err)
	}
	current := store.saved.Members[0]
	if !current.StopRequested || current.RecoveryRequested || store.saved.Actions[0].Retired || runtime.closes != 0 {
		t.Fatal("terminal coordinator must request cleanup while preserving the pending reply")
	}
	if err := engine.CleanupMember(t.Context(), r.Namespace, r.ID, m.ID, child.ID); err != nil {
		t.Fatal(err)
	}
	saved := store.saved
	if saved.Members[0].State != task.Closed || saved.Members[0].Attempt != 1 || runtime.closes != 1 ||
		!saved.HasCurrentFinalResult() || !saved.Actions[0].Retired || saved.Actions[0].ReplyConfirmed {
		t.Fatal("expected a closed execution, preserved final result and retired unconfirmed reply")
	}
}
