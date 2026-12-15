package temporalexec

import (
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestUnpushedPauseWorkspaceWaitsAfterSuccessAndPurgesOnExplicitCleanup(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.WorkspaceRetention = true
	s.record.State = "completed"
	g.record.State = "closed"
	g.record.Members = []graph.Member{{ID: "member", ExecutionID: "current", State: task.Closed, PriorExecutions: []graph.ExecutionRef{{ID: "old", Attempt: 1, ResourcesRetained: true}}}}
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.KeepOpen || !snapshot.WaitForCommand || len(snapshot.Members) != 0 {
		t.Fatalf("late edits must remain available: %+v %v", snapshot, err)
	}
	service := a.Commands.(*durable.Service)
	if _, _, err := service.Command(t.Context(), "ns", "task", "caller", "discard", durable.CommandInput{Kind: "cleanup"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || snapshot.Closed || len(snapshot.Members) != 1 || !snapshot.Members[0].Purge || snapshot.Members[0].ExecutionID != "old" {
		t.Fatalf("cleanup missed retained predecessor: %+v %v", snapshot, err)
	}
	ref := snapshot.Members[0]
	if err := a.Cleanup(t.Context(), MemberInput{Task: input, MemberID: ref.ID, ExecutionID: ref.ExecutionID, Purge: ref.Purge}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.Closed || snapshot.KeepOpen {
		t.Fatalf("verified deletion did not release retention: %+v %v", snapshot, err)
	}
}

func TestCancellationDiscardsRetainedPauseWorkspaceWithoutSecondCommand(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.WorkspaceRetention = true
	g.record.Members = []graph.Member{{ID: "member", ExecutionID: "current", State: task.Closed, PriorExecutions: []graph.ExecutionRef{{ID: "old", Attempt: 1, ResourcesRetained: true}}}}
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	service := a.Commands.(*durable.Service)
	if _, _, err := service.Command(t.Context(), "ns", "task", "caller", "cancel", durable.CommandInput{Kind: "cancel"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || snapshot.Closed || len(snapshot.Members) != 1 || !snapshot.Members[0].Purge {
		t.Fatalf("cancel did not schedule retained compute: %+v %v", snapshot, err)
	}
	ref := snapshot.Members[0]
	if err := a.Cleanup(t.Context(), MemberInput{Task: input, MemberID: ref.ID, ExecutionID: ref.ExecutionID, Purge: ref.Purge}); err != nil {
		t.Fatal(err)
	}
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.Closed || snapshot.KeepOpen {
		t.Fatalf("cancel remains blocked after disposal: %+v %v", snapshot, err)
	}
}
