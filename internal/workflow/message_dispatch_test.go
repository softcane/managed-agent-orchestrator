package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestMessageRetriesOnlyWithSavedNondispatchProof(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		err       error
		wantSends int
	}{
		{name: "preflight failure", err: errors.Join(task.ErrNotDispatched, task.ErrUnavailable), wantSends: 2},
		{name: "lost POST response", err: task.ErrUnknown, wantSends: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			record := causalRecord()
			record.Workflow.ContractVersion = task.DeadlineContract
			record.Deadline = time.Now().Add(time.Hour)
			record.Deliveries = []Delivery{inboundQuestion(false)}
			store := &fixtureWorkflowStore{saved: record}
			runtime := &deliveryRuntime{submitErr: tc.err}
			executions := fixtureExecutionStore{records: map[string]task.Record{"worker": {RuntimeConnected: true}}}
			newEngine := func() Engine {
				return Engine{Now: time.Now, store: store, runtime: runtime, Authority: allowedAttempt{}, executions: executions}
			}
			engine := newEngine()
			if err := engine.deliver(t.Context(), &record); err != nil {
				t.Fatal(err)
			}
			runtime.submitErr = nil
			engine = newEngine()
			record = store.saved
			if err := engine.deliver(t.Context(), &record); err != nil {
				t.Fatal(err)
			}
			if runtime.messages != tc.wantSends {
				t.Fatalf("got %d send calls after reload, want %d", runtime.messages, tc.wantSends)
			}
			if tc.wantSends == 1 {
				if !store.saved.Deliveries[0].Held || store.saved.Deliveries[0].Confirmed {
					t.Fatal("ambiguous delivery did not remain held")
				}
				runtime.evidence = true
				record = store.saved
				if err := engine.deliver(t.Context(), &record); err != nil {
					t.Fatal(err)
				}
			}
			if runtime.messages != tc.wantSends || !store.saved.Deliveries[0].Confirmed || store.saved.Deliveries[0].Held {
				t.Fatal("message was not confirmed without an extra dispatch")
			}
		})
	}
}

type rejectMessageAttempt struct{}

func (rejectMessageAttempt) AttemptAllowed(context.Context, string, string, string, int64) error {
	return task.ErrConflict
}

func TestMessageRetryHonorsAttemptAuthority(t *testing.T) {
	t.Parallel()
	record := causalRecord()
	record.Workflow.ContractVersion = task.DeadlineContract
	record.Deadline = time.Now().Add(time.Hour)
	delivery := inboundQuestion(false)
	delivery.Attempted = true
	delivery.Dispatches = 1
	delivery.NotDispatched = 1
	record.Deliveries = []Delivery{delivery}
	store := &fixtureWorkflowStore{saved: record}
	runtime := &deliveryRuntime{}
	engine := Engine{Now: time.Now, store: store, runtime: runtime, Authority: rejectMessageAttempt{},
		executions: fixtureExecutionStore{records: map[string]task.Record{"worker": {RuntimeConnected: true}}}}
	if err := engine.deliver(t.Context(), &record); err != nil {
		t.Fatal(err)
	}
	if runtime.messages != 0 || store.saves != 0 {
		t.Fatal("proof allowed retry without fresh attempt authority")
	}
}

func TestMessageAcknowledgementCannotConfirmReplacedExecution(t *testing.T) {
	t.Parallel()
	record := causalRecord()
	delivery := inboundQuestion(false)
	delivery.RecipientExecutionID = "prior"
	record.Deliveries = []Delivery{delivery}
	record.Members[1].ExecutionID = "replacement"
	store := &fixtureWorkflowStore{saved: record}
	engine := Engine{Now: time.Now, store: store}
	if err := engine.confirmDeliveryAccepted(t.Context(), &record, delivery); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("stale confirmation got %v, want conflict", err)
	}
	if store.saves != 0 {
		t.Fatal("stale confirmation changed durable delivery")
	}
}

func TestTeamRevisionUsesRecoveredMessageReceipt(t *testing.T) {
	t.Parallel()
	record := causalRecord()
	record.Workflow.ContractVersion = task.DeadlineContract
	record.LatestResultID = ""
	record.Members[0].ExecutionID = "lead-execution"
	record.Members[1].ExecutionID = "worker-execution"
	store := &fixtureWorkflowStore{saved: record}
	runtime := &deliveryRuntime{submitErr: errors.Join(task.ErrNotDispatched, task.ErrUnavailable)}
	engine := Engine{Now: time.Now, store: store, runtime: runtime, Authority: allowedAttempt{},
		executions: fixtureExecutionStore{records: map[string]task.Record{
			"lead-execution": {RuntimeConnected: true}, "worker-execution": {RuntimeConnected: true},
		}}}
	_, _, err := engine.message(&record, record.Members[0], "review-1",
		`{"member_id":"worker","text":"The draft did not prove exact revision selection. Please revise the test."}`)
	if err != nil {
		t.Fatal(err)
	}
	requestID := record.Deliveries[0].ID
	if err := engine.deliver(t.Context(), &record); err != nil {
		t.Fatal(err)
	}
	record = store.saved
	if _, _, err := engine.result(&record, record.Members[1], "revised", parsedResult(t, "analyst", []string{requestID}, nil)); err == nil {
		t.Fatal("revision accepted before there was a receipt for its request")
	}
	runtime.submitErr = nil
	if err := engine.deliver(t.Context(), &record); err != nil {
		t.Fatal(err)
	}
	record = store.saved
	if _, _, err := engine.result(&record, record.Members[1], "revised", parsedResult(t, "analyst", nil, nil)); err == nil {
		t.Fatal("revision accepted without response correlation")
	}
	_, revised, err := engine.result(&record, record.Members[1], "revised", parsedResult(t, "analyst", []string{requestID}, nil))
	if err != nil || revised == nil {
		t.Fatalf("recovered correction could not be answered: %v", err)
	}
	if err := engine.deliver(t.Context(), &record); err != nil {
		t.Fatal(err)
	}
	record = store.saved
	if _, _, err := engine.result(&record, record.Members[0], "stale-final", parsedResult(t, "coordinator", nil, []string{"analysis-old"})); err == nil {
		t.Fatal("completion still accepted the old result")
	}
	_, final, err := engine.result(&record, record.Members[0], "final", parsedResult(t, "coordinator", nil, []string{revised.ID}))
	if err != nil || final == nil || !record.HasCurrentFinalResult() {
		t.Fatalf("completion with new evidence failed: %v", err)
	}
	if runtime.messages != 3 || len(record.Deliveries) != 2 || !record.Deliveries[0].Responded || !record.Deliveries[1].Confirmed {
		t.Fatal("expected preparation attempt, one correction, and one result handoff")
	}
}

type messageAttemptAuthority struct {
	revoked bool
}

func (a *messageAttemptAuthority) AttemptAllowed(_ context.Context, namespace, taskID, memberID string, attempt int64) error {
	if a.revoked || namespace != "research" || taskID != "team" || memberID != "worker" || attempt != 2 {
		return task.ErrConflict
	}
	return nil
}

type messageAuthorizationRuntime struct {
	deliveryRuntime
	authority *messageAttemptAuthority
}

func (r *messageAuthorizationRuntime) SendMessage(ctx context.Context, _ task.CreateRequest, _ string, _ task.Message) error {
	// Model an authority change after starting the adapter's preflight.
	r.authority.revoked = true
	if err := task.CheckMessageDispatch(ctx); err != nil {
		return task.MutationNotDispatched(err)
	}
	r.messages++
	return nil
}

func TestMessageDispatchAuthorizationSurvivesToAdapter(t *testing.T) {
	t.Parallel()
	record := causalRecord()
	record.Workflow.ContractVersion = task.DeadlineContract
	record.Deadline = time.Now().Add(time.Hour)
	record.Members[1].Attempt = 2
	record.Deliveries = []Delivery{inboundQuestion(false)}
	store := &fixtureWorkflowStore{saved: record}
	authority := &messageAttemptAuthority{}
	runtime := &messageAuthorizationRuntime{authority: authority}
	engine := Engine{Now: time.Now, store: store, runtime: runtime, Authority: authority,
		executions: fixtureExecutionStore{records: map[string]task.Record{"worker": {RuntimeConnected: true}}}}
	if err := engine.deliver(t.Context(), &record); err != nil {
		t.Fatal(err)
	}
	delivery := store.saved.Deliveries[0]
	if runtime.messages != 0 || delivery.Confirmed || delivery.Dispatches != 1 || delivery.NotDispatched != 1 {
		t.Fatalf("revocation did not persist exact non-dispatch proof: %+v", delivery)
	}
}
