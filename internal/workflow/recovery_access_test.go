package workflow

import (
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestRecoveryResultAccess(t *testing.T) {
	r := causalRecord()
	r.LatestResultID = ""
	original := r.Members[0]
	r.Members[0].Workflow.Fallback = &task.Fallback{Allow: []string{"Results"}}
	current := PortableReplacement(r, r.Members[0])
	current.Attempt++
	current.ExecutionID = executionID(current.ID, current.Attempt)
	r.Members[0] = current
	saved := Result{
		Namespace: r.Namespace, TaskID: r.ID, ID: "analysis-old", WorkKey: "private-key",
		RespondingTo: []string{"private-message-id"},
		Outputs:      []Output{{Name: "summary", Kind: "text", Content: "approved"}},
	}
	store := &researchStore{results: map[string]Result{saved.ID: saved}}
	e := Engine{Now: time.Now, store: store, Tools: &preparationTools{}}
	read := task.ToolCall{Name: "workflow_read_result", Arguments: `{"result_id":"analysis-old"}`}
	body, _, err := e.effect(t.Context(), &r, current, "read", read)
	if err != nil || !strings.Contains(body, "approved") || strings.Contains(body, "private-") {
		t.Errorf("result-only read exposed delegation or message metadata, or lost approved content: %v", err)
	}
	if _, _, err := e.effect(t.Context(), &r, original, "stale", read); err == nil {
		t.Error("replaced execution could read the original result")
	}
	if strings.Contains(statusPage(r, "absent", 0), saved.ID) {
		t.Error("unknown status recipient received task results")
	}
	call := task.ToolCall{Name: "workflow_result", Arguments: successfulResult(false, saved.RespondingTo, nil)}
	if _, _, err := e.effect(t.Context(), &r, current, "respond", call); err != errDataDenied {
		t.Errorf("known message ID reached response validation: %v", err)
	}
	current.Workflow.Fallback.Allow = []string{}
	call.Arguments = successfulResult(false, nil, []string{saved.ID})
	if _, _, err := e.effect(t.Context(), &r, current, "submit", call); err != errDataDenied {
		t.Errorf("reference to a denied result reached submission: %v", err)
	}
	current.Workflow.Fallback = &task.Fallback{Allow: []string{"Results"}, ResultNames: []string{"summary"}}
	r.Members[0] = current
	if _, result, err := e.effect(t.Context(), &r, current, "cite", call); err != nil || result == nil {
		t.Fatalf("approved result reference was denied: %v", err)
	}
}

func TestRecoveryCarriedDeliveryGrants(t *testing.T) {
	r, d := inboxFixture()
	m := &r.Members[0]
	m.Checkpoint = &Checkpoint{}
	m.Workflow.Fallback = &task.Fallback{Allow: []string{"Results"}}
	r.Deliveries[0].OriginDeliveryID = d.ID
	r.Deliveries[0].ID = "recovery-peer"
	r.Deliveries = append(r.Deliveries, Delivery{
		OriginDeliveryID: "handoff-source", ID: "recovery-result", RecipientID: m.ID,
		Message: task.Message{Text: "accepted result ID"},
	})
	status := statusPage(r, m.ID, 0)
	if strings.Contains(status, "recovery-peer") || !strings.Contains(status, "recovery-result") {
		t.Fatal("inbox classified carried deliveries by the replacement ID")
	}
	if _, _, err := readMessage(r, *m, `{"message_id":"recovery-peer"}`); err == nil {
		t.Fatal("known carried message ID bypassed the Messages grant")
	}
	m.Workflow.Fallback.Allow = []string{"Messages"}
	if _, _, err := readMessage(r, *m, `{"message_id":"recovery-result"}`); err == nil {
		t.Fatal("known carried handoff ID bypassed the Results grant")
	}
}

func TestRecoveryResponseVisibility(t *testing.T) {
	t.Parallel()
	r, d := inboxFixture()
	r.LatestResultID = ""
	r.Deliveries[0].Confirmed = true
	r.Deliveries[0].Held = false
	m := &r.Members[0]
	m.Checkpoint = &Checkpoint{}
	m.Workflow.Fallback = &task.Fallback{Allow: []string{"Messages"}}
	r.Deliveries = append(r.Deliveries,
		Delivery{ID: "recovery-notice", OriginDeliveryID: "handoff-source", RecipientID: m.ID, SenderID: "worker"},
		Delivery{ID: "other-member", RecipientID: "worker", SenderID: m.ID},
	)
	e := Engine{Now: time.Now, Tools: &preparationTools{}}
	for _, name := range []string{"workflow_message", "workflow_result"} {
		t.Run(name, func(t *testing.T) {
			reply := func(id string) error {
				args := successfulResult(false, []string{id}, nil)
				if name == "workflow_message" {
					args = encode(map[string]string{"member_id": "worker", "text": "Received.", "in_reply_to": id})
				}
				graph := r
				graph.Members = append([]Member(nil), r.Members...)
				graph.Deliveries = append([]Delivery(nil), r.Deliveries...)
				_, _, err := e.effect(t.Context(), &graph, *m, "reply", task.ToolCall{Name: name, Arguments: args})
				return err
			}
			unknown := reply("absent")
			if unknown == nil {
				t.Fatal("accepted unknown reply ID")
			}
			for _, id := range []string{"recovery-notice", "other-member"} {
				if err := reply(id); err == nil || err.Error() != unknown.Error() {
					t.Errorf("reply disclosed hidden ID %q: %v", id, err)
				}
			}
			if err := reply(d.ID); err != nil {
				t.Errorf("permitted peer response rejected: %v", err)
			}
		})
	}
}
