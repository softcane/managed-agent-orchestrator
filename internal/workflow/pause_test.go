package workflow

import (
	"context"
	"errors"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestPauseRetainsPredecessorAcrossResumeAndCancellation(t *testing.T) {
	t.Parallel()
	e, store, executions, runtime := claimRecoveryFixture(t, nil, "")
	r := store.saved
	m := r.Members[0]
	child := executions.records[m.ExecutionID]
	child.Workflow.Binding.Provider = "openai"
	child.State = task.Running
	child.ClaimAttempted = false
	child.ComputeAttempted = true
	child.SandboxName = "predecessor-sandbox"
	executions.records[m.ExecutionID] = child
	store.saved.Members[0].Workflow = child.Workflow
	store.saved.Members[0].State = task.Running
	wrote := false
	runtime.beforeClose = func() { wrote = true }
	verify := func(context.Context) error {
		if wrote {
			return task.ErrConflict
		}
		return nil
	}
	authorize := func(context.Context) (int64, error) { return 7, nil }
	ctx := t.Context()
	if err := e.SuspendWorkspace(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID, false, authorize, verify); err != nil {
		t.Fatal(err)
	}
	stopped := store.saved.Members[0]
	if stopped.State != task.Closed || stopped.Reason != task.PauseWorkspaceRetainedReason ||
		!stopped.ResourcesRetained || !stopped.StopRequested {
		t.Fatal("late edits did not retain the stopped attempt")
	}
	if err := e.ReplaceMember(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID, "remote Git branch"); err != nil {
		t.Fatal(err)
	}
	resumed := store.saved.Members[0]
	if resumed.ExecutionID == m.ExecutionID || resumed.State != task.Accepted || resumed.ResourcesRetained ||
		len(resumed.PriorExecutions) != 1 || !resumed.PriorExecutions[0].ResourcesRetained || resumed.PriorExecutions[0].SandboxName != child.SandboxName {
		t.Fatal("resume did not preserve the old sandbox separately from the fresh attempt")
	}
	if err := e.SuspendWorkspace(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID, false, authorize, verify); !errors.Is(err, task.ErrConflict) || runtime.closes != 1 {
		t.Fatalf("stale suspension reached the replacement: %v", err)
	}
	if err := e.RequestStop(ctx, r.Namespace, r.ID); err != nil {
		t.Fatal(err)
	}
	if err := e.PurgeRetainedMember(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if store.saved.Members[0].PriorExecutions[0].ResourcesRetained || executions.records[m.ExecutionID].ResourcesRetained ||
		!executions.records[m.ExecutionID].PurgeRequested || runtime.closes != 1 {
		t.Fatal("explicit cancellation did not purge the retained predecessor")
	}
}

func TestCompletedMemberCleanupDoesNotRestartWorkspaceSuspension(t *testing.T) {
	for _, cut := range []string{"graph stop saved", "child stop saved", "child closed before graph projection"} {
		t.Run(cut, func(t *testing.T) {
			e, store, executions, _ := claimRecoveryFixture(t, nil, "")
			r := store.saved
			m := r.Members[0]
			child := executions.records[m.ExecutionID]
			child.Workflow.Binding.Provider = "openai"
			child.ClaimAttempted = false
			child.ComputeAttempted = true
			child.State = task.Stopping
			store.saved.Members[0].Workflow = child.Workflow
			store.saved.Members[0].State = task.Stopping
			if cut == "graph stop saved" {
				store.saved.Members[0].StopRequested = true
			} else {
				child.StopRequested = true
			}
			if cut == "child closed before graph projection" {
				child.State = task.Closed
			}
			executions.records[m.ExecutionID] = child
			authorize := func(context.Context) (int64, error) {
				t.Fatal("ordinary stop tried to authorize a pause")
				return 0, nil
			}
			verify := func(context.Context) error {
				t.Fatal("ordinary stop tried to read a potentially deleted workspace")
				return nil
			}
			err := e.SuspendWorkspace(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, false, authorize, verify)
			if !errors.Is(err, task.ErrOrdinaryMemberStop) {
				t.Fatalf("normal teardown incorrectly entered suspension: %v", err)
			}
			if err := e.CleanupMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
				t.Fatal(err)
			}
			if store.saved.Members[0].State != task.Closed {
				t.Fatal("ordinary cleanup did not finish")
			}
		})
	}
}

func TestPersistedWorkspaceSuspensionFinishesAfterResume(t *testing.T) {
	e, store, executions, _ := claimRecoveryFixture(t, nil, "")
	r := store.saved
	m := r.Members[0]
	child := executions.records[m.ExecutionID]
	child.Workflow.Binding.Provider = "openai"
	child.ClaimAttempted = false
	child.ComputeAttempted = true
	child.State = task.Stopping
	child.StopRequested = true
	child.PauseStage = task.PauseDeleting
	child.PauseRevision = 7
	executions.records[m.ExecutionID] = child
	store.saved.Members[0].Workflow = child.Workflow
	store.saved.Members[0].State = task.Stopping
	store.saved.Members[0].StopRequested = true
	authorize := func(context.Context) (int64, error) {
		t.Fatal("durable suspension reauthorized after resume")
		return 0, nil
	}
	verify := func(context.Context) error { t.Fatal("verified deletion retried workspace access"); return nil }
	if err := e.SuspendWorkspace(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, false, authorize, verify); err != nil {
		t.Fatal(err)
	}
	if store.saved.Members[0].State != task.Closed || store.saved.Members[0].Reason != task.PauseWorkspaceClosedReason {
		t.Fatal("durable suspension did not finish for replacement")
	}
}
