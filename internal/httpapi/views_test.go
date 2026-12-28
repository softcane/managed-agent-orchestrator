package httpapi

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestDeliveryViewKeepsNativeUncertaintyAfterInboxReceipt(t *testing.T) {
	t.Parallel()
	record := workflow.Record{
		ID: "team-inbox", Members: []workflow.Member{{ID: "recipient", ExecutionID: "execution"}},
		Deliveries: []workflow.Delivery{{ID: "message", SenderID: "sender", RecipientID: "recipient", Attempted: true, Held: true, Reason: "message_outcome_unknown", Message: task.Message{ID: "message", Text: "private message"}}},
		Actions: []workflow.Action{{ID: "read", MemberID: "recipient", ExecutionID: "execution", ReplyConfirmed: true,
			Reply: task.ToolReply{Call: task.ToolCall{Name: "workflow_read_message", Arguments: `{"message_id":"message"}`}, Content: `{"message_id":"message","sender_id":"sender","recipient_id":"recipient","text":"private message","requires_response":false}`}}},
	}
	for _, confirmed := range []bool{false, true} {
		record.Actions[0].ReplyConfirmed = confirmed
		for _, view := range []workflowResponse{durableGraphView(record)} {
			if len(view.Deliveries) != 1 {
				t.Fatal("delivery missing from status")
			}
			d := view.Deliveries[0]
			if d.LogicalReceived != confirmed || d.Confirmed || !d.Held || d.Reason != "message_outcome_unknown" {
				t.Fatalf("status conflated logical receipt with native confirmation: %+v", d)
			}
			raw, err := json.Marshal(view)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "private message") {
				t.Fatal("status exposed private message content")
			}
		}
	}
	record.Deliveries[0].SupersededBy = "replacement"
	view := durableGraphView(record).Deliveries[0]
	if view.LogicalReceived || view.SupersededBy != "replacement" {
		t.Fatal("superseded message receipt remained authoritative")
	}
}

func TestRepositoryStatusExposesPinnedVersionsWithoutCredentialReferences(t *testing.T) {
	record := workflow.Record{Repositories: map[string]task.RepositorySnapshot{"study": {URL: "https://github.com/acme/study.git", RequestedRef: "main", Revision: strings.Repeat("a", 40), CredentialRef: &task.SecretReference{Name: "private-git-secret", Key: "token"}}}, WorkBoard: &task.WorkBoard{Repository: "study", Path: "tasks/research"}}
	raw, err := json.Marshal(durableGraphView(record))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), strings.Repeat("a", 40)) || !strings.Contains(string(raw), "tasks/research") {
		t.Fatal("status omitted pinned repository or board")
	}
	for _, secret := range []string{"private-git-secret", "credential_ref"} {
		if strings.Contains(string(raw), secret) {
			t.Fatal("status exposed credential reference")
		}
	}
}

func TestCheckpointShowsAttemptIdentityWithoutProviderSettings(t *testing.T) {
	t.Parallel()
	binding := task.Binding{ProfileName: "backup", Provider: "anthropic", Mode: task.ProviderHosted, ProviderConfig: "private-snapshot", WorkerScope: "private-worker"}
	record := workflow.Record{Members: []workflow.Member{{
		ID: "member", Attempt: 2, ExecutionID: "second", Text: "private-goal",
		Workflow:        task.Workflow{Binding: binding, Fallback: &task.Fallback{Binding: binding}},
		Checkpoint:      &workflow.Checkpoint{FromExecution: "first", Destination: "backup", Assignment: "member", ResultIDs: []string{"draft"}, Unresolved: []string{}},
		PriorExecutions: []workflow.ExecutionRef{{ID: "first", Attempt: 1, Provider: "openai", ProfileName: "source"}},
	}}}
	raw, err := json.Marshal(durableGraphView(record))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "private-") {
		t.Fatal("provider configuration or input reached status")
	}
	for _, field := range []string{`"from_execution":"first"`, `"result_ids":["draft"]`, `"provider":"openai"`, `"provider":"anthropic"`, `"destination":"backup"`, `"execution_id":"second"`} {
		if !strings.Contains(string(raw), field) {
			t.Fatalf("missing public recovery field %s", field)
		}
	}
}
