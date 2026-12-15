package workflow

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type inboxRuntime struct {
	*deliveryRuntime
	calls          []task.ToolCall
	messageLookups int
}

func (r *inboxRuntime) ListCalls(context.Context, task.CreateRequest, string) ([]task.ToolCall, error) {
	return r.calls, nil
}
func (r *inboxRuntime) HasMessage(context.Context, task.CreateRequest, string, task.Message) (bool, error) {
	r.messageLookups++
	return false, nil
}

func inboxFixture() (Record, Delivery) {
	r := causalRecord()
	r.ExecutionBackend = "temporal"
	r.Members[0].ExecutionID = "lead-execution"
	r.Members[0].Attempt = 1
	r.Members[1].ExecutionID = "worker-execution"
	r.Members[1].Attempt = 1
	d := Delivery{ID: "message-exact", SenderID: "worker", RecipientID: "lead", RecipientExecutionID: "lead-execution", RequiresResponse: true, Attempted: true, Held: true, Reason: "message_outcome_unknown", Message: task.Message{ID: "message-exact", Text: "Original bytes: α\r\n\t  café <&>\n"}}
	r.Deliveries = []Delivery{d}
	return r, d
}

func confirmedRead(r Record, d Delivery) Action {
	m, _ := member(r, d.RecipientID)
	return Action{ID: "read-action", MemberID: d.RecipientID, ExecutionID: m.ExecutionID, ReplyConfirmed: true, Reply: task.ToolReply{Call: task.ToolCall{ID: "read-call", Name: "workflow_read_message", Arguments: encode(messageReadInput{MessageID: d.ID})}, Content: encode(messageView(d))}}
}

func TestAcknowledgedInboxReadReceivesUnknownNativeSendWithoutFakingAck(t *testing.T) {
	t.Parallel()
	r, d := inboxFixture()
	r.State = "held"
	r.WorkRevision++
	r.Members[0].AwaitingResponse = true
	store := &fixtureWorkflowStore{saved: r}
	runtime := &inboxRuntime{deliveryRuntime: &deliveryRuntime{}, calls: []task.ToolCall{{ID: "read-call", Name: "workflow_read_message", Arguments: encode(messageReadInput{MessageID: d.ID})}}}
	engine := Engine{store: store, runtime: runtime, Authority: allowedAttempt{}, Tools: &preparationTools{}, executions: fixtureExecutionStore{records: map[string]task.Record{"lead-execution": {RuntimeConnected: true}}}, Now: time.Now}
	if err := engine.callsFor(t.Context(), &r, "lead"); err != nil {
		t.Fatal(err)
	}
	if len(r.Actions) != 1 || r.Actions[0].Reply.IsError {
		t.Fatal("recipient read was not saved as a normal successful tool action")
	}
	var savedRead messageReadView
	if err := json.Unmarshal([]byte(r.Actions[0].Reply.Content), &savedRead); err != nil {
		t.Fatal(err)
	}
	if savedRead.Text != d.Message.Text || savedRead.MessageID != d.ID || savedRead.SenderID != d.SenderID {
		t.Fatal("inbox read changed immutable message bytes or identity")
	}
	if DeliveryReceived(r, d) || validateResponses(r, "lead", []string{d.ID}) == nil {
		t.Fatal("saved read request was treated as an acknowledged delivery")
	}
	if err := checkCompletion(r, map[string]bool{"analysis-old": true}, ""); err == nil {
		t.Fatal("completion accepted an unacknowledged inbox read")
	}
	if err := engine.replyActions(t.Context(), &r); err != nil {
		t.Fatal(err)
	}
	if !DeliveryReceived(r, d) || runtime.replies != 1 {
		t.Fatal("accepted native tool reply did not establish inbox receipt")
	}
	if err := validateResponses(r, "lead", []string{d.ID}); err != nil {
		t.Fatal(err)
	}
	_, result, err := engine.result(&r, r.Members[0], "final-action", parsedResult(t, "coordinator", []string{d.ID}, []string{"analysis-old"}))
	if err != nil || result == nil {
		t.Fatalf("acknowledged inbox answer could not complete: %v", err)
	}
	refreshState(&r)
	if r.State != "completed" || unconfirmedInbound(r, "lead") {
		t.Fatal("receipt and correlated response did not release completion")
	}
	if err := engine.deliver(t.Context(), &r); err != nil {
		t.Fatal(err)
	}
	saved := r.Deliveries[0]
	if saved.Confirmed || !saved.Held || saved.Reason != d.Reason || saved.Message != d.Message || runtime.messages != 0 || runtime.messageLookups != 0 {
		t.Fatal("alternate receipt rewrote native uncertainty or retried native message delivery")
	}
}

func TestInboxReadEnforcesRecipientTaskAndAttempt(t *testing.T) {
	t.Parallel()
	r, d := inboxFixture()
	args := encode(messageReadInput{MessageID: d.ID})
	for _, test := range []struct {
		name   string
		record Record
		member Member
		args   string
	}{
		{name: "wrong recipient", record: r, member: r.Members[1], args: args},
		{name: "different task", record: Record{ID: "other-task", Members: r.Members}, member: r.Members[0], args: args},
		{name: "stale attempt", record: r, member: Member{ID: "lead", ExecutionID: "stale-execution"}, args: args},
		{name: "caller cannot choose task", record: r, member: r.Members[0], args: `{"message_id":"message-exact","task_id":"other-task"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			content, _, err := readMessage(test.record, test.member, test.args)
			if err == nil || content != "" {
				t.Fatal("unauthorized inbox read returned message content")
			}
		})
	}
}

func TestDeliveryReceiptRequiresExactConfirmedReadEvidence(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		change func(*Record, *Delivery, *Action)
	}{
		{name: "unconfirmed reply", change: func(_ *Record, _ *Delivery, a *Action) { a.ReplyConfirmed = false }},
		{name: "error reply", change: func(_ *Record, _ *Delivery, a *Action) { a.Reply.IsError = true }},
		{name: "retired read", change: func(_ *Record, _ *Delivery, a *Action) { a.Retired = true }},
		{name: "contradictory read evidence", change: func(_ *Record, _ *Delivery, a *Action) { a.Held = true }},
		{name: "wrong recipient", change: func(_ *Record, _ *Delivery, a *Action) { a.MemberID = "worker" }},
		{name: "unknown stale execution", change: func(_ *Record, _ *Delivery, a *Action) { a.ExecutionID = "stale" }},
		{name: "wrong message", change: func(_ *Record, _ *Delivery, a *Action) { a.Reply.Call.Arguments = `{"message_id":"other"}` }},
		{name: "duplicate argument", change: func(_ *Record, _ *Delivery, a *Action) {
			a.Reply.Call.Arguments = `{"message_id":"message-exact","message_id":"message-exact"}`
		}},
		{name: "different body", change: func(_ *Record, d *Delivery, a *Action) {
			v := messageView(*d)
			v.Text = "normalized"
			a.Reply.Content = encode(v)
		}},
		{name: "different sender", change: func(_ *Record, d *Delivery, a *Action) {
			v := messageView(*d)
			v.SenderID = "someone-else"
			a.Reply.Content = encode(v)
		}},
		{name: "superseded original", change: func(_ *Record, d *Delivery, _ *Action) { d.SupersededBy = "new-message" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r, d := inboxFixture()
			action := confirmedRead(r, d)
			test.change(&r, &d, &action)
			r.Deliveries[0] = d
			r.Actions = []Action{action}
			if DeliveryReceived(r, d) {
				t.Fatal("unverified read evidence established delivery")
			}
			if err := validateResponses(r, d.RecipientID, []string{d.ID}); err == nil {
				t.Fatal("unverified or superseded message accepted in responding_to")
			}
		})
	}
}

func TestStatusExposesOnlyRecipientPendingInboxMetadata(t *testing.T) {
	t.Parallel()
	r, d := inboxFixture()
	r.Deliveries = append(r.Deliveries, Delivery{ID: "other-message", SenderID: "lead", RecipientID: "worker", Message: task.Message{ID: "other-message", Text: "private other body"}})
	status := statusPage(r, "lead", 0)
	var view struct {
		Inbox []struct {
			MessageID        string `json:"message_id"`
			SenderID         string `json:"sender_id"`
			RequiresResponse bool   `json:"requires_response"`
		} `json:"inbox"`
	}
	if err := json.Unmarshal([]byte(status), &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Inbox) != 1 || view.Inbox[0].MessageID != d.ID || view.Inbox[0].SenderID != d.SenderID || !view.Inbox[0].RequiresResponse || strings.Contains(status, "other-message") || strings.Contains(status, d.Message.Text) {
		t.Fatal("status failed to expose scoped discoverable inbox metadata")
	}
}

func TestReplacementKeepsHistoricalReadButRenewsOutstandingResponse(t *testing.T) {
	t.Parallel()
	for _, responseRequired := range []bool{false, true} {
		t.Run(map[bool]string{false: "received notification", true: "outstanding response"}[responseRequired], func(t *testing.T) {
			t.Parallel()
			r, d := inboxFixture()
			d.RequiresResponse = responseRequired
			r.Deliveries[0] = d
			r.Actions = []Action{confirmedRead(r, d)}
			r.Members[0].State = task.Closed
			r.Members[0].StopRequested = true
			r.Members[0].Materialized = true
			old := r.Members[0]
			store := &fixtureWorkflowStore{saved: r}
			engine := Engine{store: store, executions: fixtureExecutionStore{records: map[string]task.Record{old.ExecutionID: {ID: old.ExecutionID, State: task.Closed}}}, Now: time.Now}
			if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, old.ID, old.ExecutionID, "Continue with saved evidence."); err != nil {
				t.Fatal(err)
			}
			saved := store.saved
			if responseRequired {
				if len(saved.Deliveries) != 2 || saved.Deliveries[0].SupersededBy != saved.Deliveries[1].ID || DeliveryReceived(saved, saved.Deliveries[1]) {
					t.Fatal("outstanding response did not receive a fresh unread delivery ID")
				}
				if validateResponses(saved, "lead", []string{d.ID}) == nil {
					t.Fatal("historical read authorized an obsolete response ID")
				}
			} else if len(saved.Deliveries) != 1 || !DeliveryReceived(saved, saved.Deliveries[0]) || saved.Deliveries[0].Confirmed {
				t.Fatal("replacement copied or lost an acknowledged historical notification")
			}
		})
	}
}
