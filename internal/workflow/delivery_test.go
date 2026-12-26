package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type deliveryRuntime struct {
	task.TeamRuntime
	evidence  bool
	replies   int
	messages  int
	onSubmit  func()
	submitErr error
}

func (r *deliveryRuntime) HasReply(context.Context, task.CreateRequest, string, task.ToolReply) (bool, error) {
	return r.evidence, nil
}

func (r *deliveryRuntime) HasMessage(context.Context, task.CreateRequest, string, task.Message) (bool, error) {
	return r.evidence, nil
}

func (r *deliveryRuntime) SubmitReply(context.Context, task.CreateRequest, string, task.ToolReply) error {
	r.replies++
	if r.onSubmit != nil {
		r.onSubmit()
	}
	return r.submitErr
}

func (r *deliveryRuntime) SendMessage(context.Context, task.CreateRequest, string, task.Message) error {
	r.messages++
	if r.onSubmit != nil {
		r.onSubmit()
	}
	return r.submitErr
}

func TestHeldSendsRequirePositiveReadback(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.Actions = []Action{{
		ID: "pending-action", MemberID: "worker", ExecutionID: executionID("worker", 1), Held: true, Reason: "reply_evidence_conflict",
		Reply: task.ToolReply{Call: task.ToolCall{ID: "pending-call", Name: "workflow_status"}},
	}}
	r.Deliveries = []Delivery{inboundQuestion(false)}
	r.Deliveries[0].Held = true
	r.Deliveries[0].Reason = "message_evidence_conflict"
	store := &fixtureWorkflowStore{saved: r}
	runtime := &deliveryRuntime{}
	e := Engine{
		Now: time.Now, store: store, runtime: runtime, Authority: allowedAttempt{},
		executions: fixtureExecutionStore{records: map[string]task.Record{executionID("worker", 1): {RuntimeConnected: true}}},
	}
	check := func() {
		t.Helper()
		if err := e.replyActions(t.Context(), &r); err != nil {
			t.Fatal(err)
		}
		if err := e.deliver(t.Context(), &r); err != nil {
			t.Fatal(err)
		}
		if runtime.replies != 0 || runtime.messages != 0 || r.Actions[0].ReplyAttempted || r.Deliveries[0].Attempted {
			t.Fatal("a held effect authorized a new provider mutation")
		}
	}
	check()
	if store.saves != 0 || !r.Actions[0].Held || !r.Deliveries[0].Held {
		t.Fatal("absent evidence cleared a hold")
	}
	runtime.evidence = true
	check()
	if store.saves == 0 || !store.saved.Actions[0].ReplyConfirmed || !store.saved.Deliveries[0].Confirmed ||
		store.saved.Actions[0].Held || store.saved.Deliveries[0].Held {
		t.Fatal("positive history did not durably resolve the held effects")
	}
}

func TestDeliveryWaitsForProviderConnection(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.Deliveries = []Delivery{inboundQuestion(false)}
	store := &fixtureWorkflowStore{saved: r}
	runtime := &deliveryRuntime{}
	executions := map[string]task.Record{executionID("worker", 1): {}}
	e := Engine{
		Now: time.Now, store: store, runtime: runtime, Authority: allowedAttempt{},
		executions: fixtureExecutionStore{records: executions},
	}
	if err := e.deliver(t.Context(), &r); err != nil {
		t.Fatal(err)
	}
	if runtime.messages != 0 || store.saves != 0 || r.Deliveries[0].Attempted {
		t.Fatal("session identity alone authorized a message send")
	}
	executions[executionID("worker", 1)] = task.Record{RuntimeConnected: true}
	if err := e.deliver(t.Context(), &r); err != nil {
		t.Fatal(err)
	}
	if runtime.messages != 1 || store.saves == 0 || !store.saved.Deliveries[0].Attempted {
		t.Fatal("connected recipient did not receive one durably attempted send")
	}
}

func TestAmbiguousSendsStillRequirePositiveReadback(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.Actions = []Action{{
		ID: "reply", MemberID: "worker", ExecutionID: executionID("worker", 1),
		Reply: task.ToolReply{Call: task.ToolCall{ID: "status-call", Name: "workflow_status"}},
	}}
	r.Deliveries = []Delivery{inboundQuestion(false)}
	store := &fixtureWorkflowStore{saved: r}
	runtime := &deliveryRuntime{submitErr: task.ErrUnknown}
	e := Engine{
		Now: time.Now, store: store, runtime: runtime, Authority: allowedAttempt{},
		executions: fixtureExecutionStore{records: map[string]task.Record{executionID("worker", 1): {RuntimeConnected: true}}},
	}
	scan := func() {
		t.Helper()
		if err := e.replyActions(t.Context(), &r); err != nil {
			t.Fatal(err)
		}
		if err := e.deliver(t.Context(), &r); err != nil {
			t.Fatal(err)
		}
	}
	scan()
	scan()
	if r.Actions[0].ReplyConfirmed || r.Deliveries[0].Confirmed || !r.Actions[0].Held || !r.Deliveries[0].Held {
		t.Fatal("ambiguous mutation did not remain held")
	}
	runtime.evidence = true
	scan()
	if runtime.replies != 1 || runtime.messages != 1 || !store.saved.Actions[0].ReplyConfirmed ||
		!store.saved.Deliveries[0].Confirmed || store.saved.Actions[0].Held || store.saved.Deliveries[0].Held {
		t.Fatal("history recovery repeated a mutation or failed to persist confirmation")
	}
}

func TestRefreshStateCannotReopenStaleCompletion(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.State = "running"
	r.WorkRevision++
	refreshState(&r)
	if r.State == "completed" || r.LatestResultID != "final-old" {
		t.Fatal("new work reused an old completion or lost saved result evidence")
	}
}

type expiryAfterIntentStore struct {
	*fixtureWorkflowStore
	expire func()
}

func (s expiryAfterIntentStore) Save(ctx context.Context, r Record, revision int64) (Record, error) {
	saved, err := s.fixtureWorkflowStore.Save(ctx, r, revision)
	s.expire()
	return saved, err
}

func TestDeadlineContractDeadlineFencesReplyAndDeliveryAfterIntentCommit(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"reply", "delivery"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			now := time.Now()
			r := causalRecord()

			r.Deadline = now.Add(time.Second)
			r.Actions = []Action{{ID: "reply", MemberID: "worker", ExecutionID: executionID("worker", 1)}}
			r.Deliveries = []Delivery{inboundQuestion(false)}
			runtime := &deliveryRuntime{}
			store := expiryAfterIntentStore{fixtureWorkflowStore: &fixtureWorkflowStore{saved: r}, expire: func() { now = r.Deadline }}
			e := Engine{
				Now: func() time.Time { return now }, store: store, runtime: runtime, Authority: allowedAttempt{},
				executions: fixtureExecutionStore{records: map[string]task.Record{executionID("worker", 1): {RuntimeConnected: true}}},
			}
			scan := e.replyActions
			if operation == "delivery" {
				scan = e.deliver
			}
			if err := scan(t.Context(), &r); !errors.Is(err, task.ErrConflict) || store.saves != 1 {
				t.Fatalf("deadline fence did not engage after intent: saves=%d error=%v", store.saves, err)
			}
			if runtime.messages != 0 || runtime.replies != 0 {
				t.Fatal("provider mutation slipped past deadline")
			}
		})
	}
}

func TestDeadlineContractReplyRetriesOnlyProvenNondispatch(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		err  error
		safe bool
	}{
		{name: "pre-dispatch", err: errors.Join(task.ErrNotDispatched, task.ErrUnavailable), safe: true},
		{name: "ambiguous", err: task.ErrUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r := causalRecord()

			r.Deadline = time.Now().Add(time.Hour)
			r.Actions = []Action{{ID: "reply", MemberID: "worker", ExecutionID: executionID("worker", 1)}}
			store := &fixtureWorkflowStore{saved: r}
			runtime := &deliveryRuntime{submitErr: test.err}
			e := Engine{Now: time.Now, store: store, runtime: runtime, Authority: allowedAttempt{}}
			if err := e.replyActions(t.Context(), &r); err != nil {
				t.Fatal(err)
			}
			action := store.saved.Actions[0]
			if !action.ReplyAttempted || action.ReplyDispatches != 1 || (action.ReplyNotDispatched == 1) != test.safe {
				t.Fatalf("unexpected dispatch ledger: %+v", action)
			}

			runtime.submitErr = nil
			r = store.saved
			if err := e.replyActions(t.Context(), &r); err != nil {
				t.Fatal(err)
			}
			action = store.saved.Actions[0]
			if test.safe {
				if runtime.replies != 2 || action.ReplyDispatches != 2 || action.ReplyNotDispatched != 1 || !action.ReplyConfirmed {
					t.Fatalf("proof did not permit a safe retry: attempts=%d action=%+v", runtime.replies, action)
				}
			} else if runtime.replies != 1 || !action.Held || action.ReplyConfirmed {
				t.Fatalf("ambiguous reply was retried or not held: attempts=%d action=%+v", runtime.replies, action)
			}
		})
	}
}
