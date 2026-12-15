package temporalexec

import (
	"os"
	"path/filepath"
	"testing"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestReplayOperatorHistories checks privately exported histories before an
// explicit worker-version migration. No workflow or provider is started.
func TestReplayOperatorHistories(t *testing.T) {
	directory := os.Getenv("ORCHESTRATOR_REPLAY_HISTORY_DIR")
	if directory == "" {
		t.Skip("set ORCHESTRATOR_REPLAY_HISTORY_DIR to exported Temporal JSON histories")
	}
	paths, err := filepath.Glob(filepath.Join(directory, "*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatal("no exported histories available")
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			history := &historypb.History{}
			if err := protojson.Unmarshal(raw, history); err != nil {
				t.Fatal(err)
			}
			if len(history.Events) == 0 || history.Events[0].GetWorkflowExecutionStartedEventAttributes() == nil {
				t.Fatal("history has no workflow start")
			}
			started := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(TaskWorkflow, workflow.RegisterOptions{Name: TaskWorkflowName})
			replayer.RegisterWorkflowWithOptions(WorkItemWorkflow, workflow.RegisterOptions{Name: WorkWorkflowName})
			if err := replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{
				OriginalExecution: workflow.Execution{ID: started.WorkflowId, RunID: started.OriginalExecutionRunId},
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
