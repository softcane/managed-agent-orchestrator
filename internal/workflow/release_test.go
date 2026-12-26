package workflow

import (
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestReleasePersistsWorkerStopWithoutStoppingTeam(t *testing.T) {
	t.Parallel()
	r := releasableWorkflow()
	store := &fixtureWorkflowStore{}
	e := Engine{
		Now: time.Now, store: store, Tools: &preparationTools{},
		executions: fixtureExecutionStore{records: map[string]task.Record{
			executionID("lead", 1): {RuntimeConnected: true}, executionID("worker", 1): {RuntimeConnected: true},
		}},
		runtime: fixtureRuntime{calls: map[string][]task.ToolCall{
			"lead-session": {{ID: "release", Name: "workflow_release", Arguments: `{"member_id":"worker"}`}},
		}},
	}
	if err := e.callsFor(t.Context(), &r, ""); err != nil {
		t.Fatal(err)
	}
	if store.saves == 0 || !store.saved.Members[1].StopRequested || store.saved.StopRequested ||
		store.saved.Members[0].StopRequested || store.saved.Members[1].ResultID != "analysis-old" {
		t.Fatal("worker release did not persist scoped cleanup and retain evidence")
	}
	actions := store.saved.Actions
	if len(actions) != 2 || actions[1].Reply.IsError || actions[1].Reply.Call.Name != "workflow_release" {
		t.Fatal("worker release did not persist a successful tool reply")
	}
}

func TestReleaseRequiresOwnershipAndSettledResult(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		sender Member
		target string
		setup  func(*Record)
		allow  bool
	}{
		{
			name: "delegating member", sender: Member{ID: "delegate", Role: "reviewer"}, target: "worker",
			setup: func(r *Record) {
				r.Members[1].ParentMemberID = "delegate"
				r.Members = append(r.Members, Member{ID: "delegate", Role: "reviewer"})
			},
			allow: true,
		},
		{
			name: "unrelated member", sender: Member{ID: "peer", Role: "reviewer"}, target: "worker",
			setup: func(r *Record) { r.Members = append(r.Members, Member{ID: "peer", Role: "reviewer"}) },
		},
		{name: "coordinator cannot release own session", sender: Member{ID: "lead", Role: "coordinator"}, target: "lead"},
		{
			name: "result reply not confirmed", sender: Member{ID: "lead", Role: "coordinator"}, target: "worker",
			setup: func(r *Record) { r.Actions[0].ReplyConfirmed = false },
		},
		{
			name:   "result confirmed but another accepted reply pending",
			sender: Member{ID: "lead", Role: "coordinator"}, target: "worker",
			setup: func(r *Record) {
				r.Actions = append(r.Actions, Action{
					ID: "pending-status", MemberID: "worker",
					Reply: task.ToolReply{Call: task.ToolCall{ID: "status-call", Name: "workflow_status"}},
				})
			},
		},
		{
			name:   "prior result confirmed but current revision not confirmed",
			sender: Member{ID: "lead", Role: "coordinator"}, target: "worker",
			setup: func(r *Record) {
				r.Members[1].ResultID = "analysis-revised"
				r.Actions = append(r.Actions, Action{
					ID: "revised-result", MemberID: "worker",
					Reply: task.ToolReply{
						Call:    task.ToolCall{ID: "revised-result-call", Name: "workflow_result"},
						Content: `{"result_id":"analysis-revised","acceptance":"committed"}`,
					},
				})
			},
		},
		{
			name: "outstanding response", sender: Member{ID: "lead", Role: "coordinator"}, target: "worker",
			setup: func(r *Record) {
				r.Members[1].AwaitingResponse = true
				r.Deliveries = append(r.Deliveries, inboundQuestion(true))
			},
		},
		{
			name: "unconfirmed inbound delivery", sender: Member{ID: "lead", Role: "coordinator"}, target: "worker",
			setup: func(r *Record) { r.Deliveries = append(r.Deliveries, inboundQuestion(false)) },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := releasableWorkflow()
			if tt.setup != nil {
				tt.setup(&r)
			}
			e := Engine{}
			_, _, err := e.releaseMember(&r, tt.sender, encode(map[string]string{"member_id": tt.target}))
			if (err == nil) != tt.allow {
				t.Fatalf("release error = %v, want acceptance %t", err, tt.allow)
			}
			if r.Members[0].StopRequested || r.StopRequested || r.Members[1].StopRequested != tt.allow {
				t.Fatal("release changed an unauthorized lifecycle flag")
			}
		})
	}
}

func releasableWorkflow() Record {
	r := causalRecord()
	r.Actions = []Action{{
		ID: "worker-result", MemberID: "worker", ReplyConfirmed: true,
		Reply: task.ToolReply{
			Call:    task.ToolCall{ID: "result-call", Name: "workflow_result"},
			Content: `{"result_id":"analysis-old","acceptance":"committed"}`,
		},
	}}
	return r
}
