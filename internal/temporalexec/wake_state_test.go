package temporalexec

import (
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestCommandBetweenSnapshotAndWaitDoesNotPark(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) (time.Duration, error) {
		started := workflow.Now(ctx)
		// Activity observed revision 4. A human answer was durably accepted before
		// the snapshot result reached the workflow, advancing current state to 5.
		state := &temporalstate.State{Durable: durable.Task{Revision: 5}}
		err := waitForStateCommand(ctx, state, 4, workflow.GetSignalChannel(ctx, WakeSignal), started.Add(time.Hour))
		return workflow.Now(ctx).Sub(started), err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var elapsed time.Duration
	if err := env.GetWorkflowResult(&elapsed); err != nil {
		t.Fatal(err)
	}
	if elapsed != 0 {
		t.Fatalf("accepted command was parked for %v", elapsed)
	}
}
