package workflow_test

import (
	"context"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/coordination"
	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type evidenceStore struct {
	durable.Store
	record durable.Task
}

func (s evidenceStore) Get(context.Context, string, string) (durable.Task, error) {
	return s.record, nil
}

func TestPendingHumanQuestionBlocksNextEffectInSameNativeBatch(t *testing.T) {
	t.Parallel()
	state := durable.Task{ID: "team", Namespace: "research", ContractVersion: task.DeadlineContract, Deadline: time.Now().Add(time.Hour), DesiredState: durable.Running, State: durable.Running,
		WorkItems: []durable.WorkItem{{ID: "lead", Role: "coordinator", ActiveAttempt: 1, Attempts: []durable.Attempt{{Generation: 1, ExecutionID: "exec"}}}},
		Plans:     []durable.Plan{{ID: "plan", Text: "Wait for caller scope decision"}},
		Questions: []durable.Question{{ID: "question", MemberID: "lead", WorkItemIDs: []string{"lead"}}},
	}
	service, err := durable.NewService(evidenceStore{record: state})
	if err != nil {
		t.Fatal(err)
	}
	tools := coordination.Tools{Records: service}
	graph := workflow.Record{ID: state.ID, Namespace: state.Namespace, Workflow: task.Workflow{Policy: &task.Policy{RequireSavedPlan: true}}}
	member := workflow.Member{ID: "lead", Role: "coordinator", Attempt: 1, ExecutionID: "exec"}
	for _, name := range []string{"workflow_delegate"} {
		t.Run(name, func(t *testing.T) {
			if err := tools.Validate(t.Context(), graph, member, task.ToolCall{Name: name, Arguments: `{}`}); err == nil {
				t.Fatal("effectful tool passed while its work item awaited a human answer")
			}
		})
	}
}
