package temporalstate

import (
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestCancelledGitTaskCannotArchiveBeforeRetainedWorkspaceDeletion(t *testing.T) {
	s := finalArchiveFixture()
	s.Durable.WorkspaceRetention = true
	s.Durable.DesiredState = durable.Cancelled
	s.Durable.State = durable.Cancelled
	s.Graph.StopRequested = true
	s.Graph.Members = []graph.Member{{ID: "m", ExecutionID: "e", Attempt: 1, State: task.Closed, ResourcesRetained: true}}
	s.Executions["e"] = task.Record{ID: "e", Namespace: s.Graph.Namespace, ParentID: s.Graph.ID, WorkItemID: "m", Attempt: 1, State: task.Closed, ResourcesRetained: true, PauseStage: task.PauseRetained}
	if s.isFinalArchive(s.Graph.Namespace, s.Graph.ID) {
		t.Fatal("archive accepted before workspace deletion")
	}
	s.Graph.Members[0].ResourcesRetained = false
	execution := s.Executions["e"]
	execution.ResourcesRetained = false
	execution.PurgeRequested = true
	s.Executions["e"] = execution
	if !s.isFinalArchive(s.Graph.Namespace, s.Graph.ID) {
		t.Fatal("explicit cancellation required another cleanup command after confirmed deletion")
	}
}
