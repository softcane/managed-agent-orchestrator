//go:build formal

package workflow

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

type fallbackCase struct {
	Source, Shutdown, Effect, Topic, Denial string
	Policy, Attempt                         int64
	Cancelled, Grant                        bool
}

func TestFormalFallback(t *testing.T) {
	tests := formal.Check[fallbackCase](t, "Fallback",
		"INVARIANTS Approved Fenced WithinLimit Accounted DataAllowed FrozenDestination DispatchUsesCheckpoint Export")
	for tt := range tests {
		r := fallbackFixture(tt)
		// Encode and decode the persisted graph before evaluating recovery.
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var saved Record
		if err := json.Unmarshal(raw, &saved); err != nil {
			t.Fatal(err)
		}
		m := saved.Members[0]
		if got := RecoveryBlock(saved, m); got != tt.Denial {
			t.Fatalf("recovery decision = %q, want %q for %+v", got, tt.Denial, tt)
		}
		if tt.Denial == "" {
			checkPortableReplacement(t, saved, m)
		}
	}

	for _, tt := range []struct{ fault, invariant string }{
		{"unauthorized", "Approved"},
		{"unfenced", "Fenced"},
		{"unbounded", "WithinLimit"},
		{"forgetEffect", "Accounted"},
		{"disclose", "DataAllowed"},
		{"reread", "FrozenDestination"},
		{"noCheckpoint", "DispatchUsesCheckpoint"},
		{"none", "NoOpenAIToAnthropic"},
		{"none", "NoAnthropicToOpenAI"},
	} {
		formal.Reject(t, "Fallback", tt.fault, tt.invariant)
	}
}

func fallbackFixture(c fallbackCase) Record {
	m := Member{
		ID: "assignment", ExecutionID: "previous", Attempt: c.Attempt, Role: "coordinator",
		State: task.Running, Text: "private input",
		Workflow: task.Workflow{Binding: task.Binding{Provider: c.Source, ProfileName: "primary"}},
	}
	switch c.Shutdown {
	case "stopping":
		m.State, m.StopRequested = task.Stopping, true
	case "retained":
		m.State, m.StopRequested, m.ResourcesRetained = task.Closed, true, true
	case "closed":
		m.State, m.StopRequested = task.Closed, true
	case "closedWithoutStop":
		m.State = task.Closed
	}
	r := Record{
		ID: "original-task", StopRequested: c.Cancelled, Deadline: time.Unix(100, 0).UTC(),
		Results: []ResultRef{{ID: "accepted-result", MemberID: m.ID}},
	}
	if c.Policy != 0 {
		destination := "openai"
		if c.Source == destination {
			destination = "anthropic"
		}
		m.Workflow.Fallback = &task.Fallback{
			ProfileName: "frozen-profile", MaxAttempts: c.Policy,
			Binding: task.Binding{Provider: destination, ProfileName: "frozen-profile", AgentID: "frozen-agent"},
			Allow:   []string{},
		}
	}
	if c.Effect == "replyUnknown" {
		r.Actions = []Action{{MemberID: m.ID, ExecutionID: m.ExecutionID, ReplyAttempted: true, ReplyDispatches: 1}}
	}
	if c.Effect == "deliveryUnknown" {
		r.Deliveries = []Delivery{{ID: "outgoing", SenderID: m.ID, RecipientID: "peer", Attempted: true, Dispatches: 1}}
	}
	if c.Effect == "retiredReplyUnknown" {
		r.Actions = []Action{{MemberID: m.ID, ExecutionID: "older", Retired: true, ReplyAttempted: true, ReplyDispatches: 1}}
	}
	if c.Effect == "supersededDeliveryUnknown" {
		r.Deliveries = []Delivery{{ID: "earlier", SupersededBy: "new", RecipientID: m.ID, Attempted: true, Dispatches: 1}}
	}
	var dataClass string
	switch c.Topic {
	case "message":
		r.Deliveries = append(r.Deliveries, Delivery{ID: "message", RecipientID: m.ID})
		dataClass = "Messages"
	case "result":
		r.Deliveries = append(r.Deliveries, Delivery{ID: "handoff-result", RecipientID: m.ID})
		dataClass = "Results"
	case "workspace":
		r.Repositories = map[string]task.RepositorySnapshot{"checkout": {}}
		dataClass = "Workspace"
	case "dependency":
		m.Dependencies = []string{"peer-result"}
		dataClass = "Results"
	}
	if dataClass != "" && c.Grant && m.Workflow.Fallback != nil {
		m.Workflow.Fallback.Allow = []string{dataClass}
	}
	r.Members = []Member{m}
	return r
}

func checkPortableReplacement(t *testing.T, r Record, previous Member) {
	t.Helper()
	got := PortableReplacement(r, previous)
	if got.Workflow.Binding.ProfileName != previous.Workflow.Fallback.ProfileName ||
		got.Workflow.Binding.AgentID != previous.Workflow.Fallback.Binding.AgentID ||
		got.Workflow.Binding.Provider == previous.Workflow.Binding.Provider ||
		got.ID != previous.ID || got.Checkpoint == nil ||
		got.Checkpoint.FromExecution != previous.ExecutionID || got.Checkpoint.Destination != got.Workflow.Binding.ProfileName ||
		got.Checkpoint.Assignment != previous.ID || !got.Checkpoint.Deadline.Equal(r.Deadline) ||
		strings.Contains(got.Text, previous.Text) {
		t.Fatalf("replacement does not preserve the admitted destination and permitted checkpoint: %+v", got)
	}
	if (len(got.Checkpoint.ResultIDs) == 1) != got.Allows("Results") {
		t.Fatalf("checkpoint has unexpected result visibility: %+v", got.Checkpoint)
	}
}

type formalReceipt struct {
	Worker, State string
	Sequence      int64
}

func (r formalReceipt) taskReceipt() task.WorkerReceipt {
	return task.WorkerReceipt{WorkerID: r.Worker, State: r.State, Sequence: r.Sequence}
}

func TestFormalWorkerReceipt(t *testing.T) {
	type transition struct {
		Previous, Next formalReceipt
		Accepted       bool
	}
	rows := formal.Check[transition](t, "WorkerReceipt", "INVARIANTS PermanentStop FixedOwner FreshSequence Export")
	if len(rows) != 169 {
		t.Fatalf("expected all 169 receipt pairs, got %d", len(rows))
	}
	for row := range rows {
		if got := task.ValidWorkerTransition(row.Previous.taskReceipt(), row.Next.taskReceipt()); got != row.Accepted {
			t.Fatalf("worker receipt transition = %t for %+v", got, row)
		}
	}
	formal.Reject(t, "WorkerReceipt", "reopen", "PermanentStop")
	formal.Reject(t, "WorkerReceipt", "move", "FixedOwner")
	formal.Reject(t, "WorkerReceipt", "stale", "FreshSequence")
	formal.Reject(t, "WorkerReceipt", "none", "StopBeforeRunningReachable")
}
