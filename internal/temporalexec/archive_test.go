package temporalexec

import (
	"context"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestTaskDoesNotCloseDuringArchiveOutage(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var attempts int
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{}, nil },
		func(context.Context, TaskInput) (Snapshot, error) { return Snapshot{Closed: true}, nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, TaskInput) error { return nil })
	env.RegisterActivityWithOptions(func(_ context.Context, input TaskInput) error {
		if input.State != nil {
			t.Error("activity received the entire workflow state")
		}
		attempts++
		if attempts == 1 {
			return temporal.NewNonRetryableApplicationError("archive unavailable", "unavailable", nil)
		}
		return nil
	}, activity.RegisterOptions{Name: activityArchive})
	state := temporalstate.New(graph.Record{ID: "task", Namespace: "namespace"}, "digest")
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "namespace", TaskID: "task", State: state, PollInterval: time.Second})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 {
		t.Fatalf("archive attempts=%d; workflow must stay open until persistence succeeds", attempts)
	}
}
