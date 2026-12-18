//go:build integration

package durablejourney_test

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestCrossTaskRetiresExactStoppedWork(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	start := func(key string) (string, workflow.Member) {
		t.Helper()
		receipt := decode[durable.Receipt](t, f.taskRequest(http.MethodPost, "", key, f.repositorySubmission(), http.StatusAccepted))
		id := receipt.TaskID
		t.Cleanup(func() {
			_ = f.temporal.TerminateWorkflow(f.ctx, durable.TemporalWorkflowID(f.namespace, id), "", "owned cross-task journey teardown")
		})
		coordinator := f.running(id, "coordinator")
		f.inject(coordinator, "plan", "workflow_plan", map[string]any{"text": "Delegate the fixture work.", "work_item_ids": []string{}})
		f.reply(coordinator, "plan")
		f.inject(coordinator, "delegate", "workflow_delegate", map[string]any{"role": "worker", "text": "Run the fixture.", "work_key": "implementation", "repositories": repositoryAliases()})
		f.reply(coordinator, "delegate")
		return id, coordinator
	}
	priorID, _ := start("prior-claim-task")
	prior := f.running(priorID, "worker")
	if prior.ClaimObservation == nil || prior.ClaimObservation.WorkID == "" {
		t.Fatal("prior worker lacks an original owned work receipt")
	}
	f.workspace.dirtyAfterNativeStop.Store(&prior.ExecutionID)
	f.taskRequest(http.MethodPost, "/"+priorID+"/commands", "pause-prior", durable.CommandInput{Kind: "pause"}, http.StatusAccepted)
	f.until("prior task pauses with native work retired and its workspace retained", func() bool {
		for _, member := range f.graph(priorID).Members {
			if member.ID == prior.ID && member.State == task.Closed && member.ResourcesRetained &&
				member.Reason == task.PauseWorkspaceRetainedReason {
				return f.commandState(priorID, "pause-prior") == durable.Applied
			}
		}
		return false
	})
	path := filepath.Join(f.checkoutDirectory(prior, "calculator"), "retained-change.txt")
	if data, err := os.ReadFile(path); err != nil || string(data) != "unsaved work" {
		t.Fatalf("pause did not keep the prior workspace: %v", err)
	}

	f.retiredSessionPresent.Store(&prior.SessionID)
	f.staleClaim.Store(prior.ClaimObservation)
	nextID, _ := start("next-claim-task")
	f.until("successor holds while the prior native session is still readable", func() bool {
		for _, member := range f.graph(nextID).Members {
			if member.Role != "worker" {
				continue
			}
			if member.State == task.Running || len(member.ClaimPollHistory) != 0 {
				t.Fatal("successor accepted retirement while prior native session readback returned 200")
			}
			if member.State == task.Held && member.Reason == "work_claim_outcome_unknown" && member.ClaimObservation != nil {
				return member.ClaimObservation.WorkID == prior.ClaimObservation.WorkID
			}
		}
		return false
	})
	// Stop overriding the simulated provider; the exact deleted session now returns 404.
	f.retiredSessionPresent.Store(nil)
	f.until("new task admits its own work after the exact foreign stopped receipt", func() bool {
		for _, member := range f.graph(nextID).Members {
			if member.Role != "worker" {
				continue
			}

			if member.State != task.Running || member.ClaimObservation == nil {
				return false
			}
			if member.ClaimObservation.WorkID == prior.ClaimObservation.WorkID || member.ClaimObservation.SessionID != member.SessionID {
				t.Fatal("successor admitted the stale receipt instead of its own work")
			}
			for _, receipt := range member.ClaimPollHistory {
				if receipt.WorkID == prior.ClaimObservation.WorkID && receipt.SessionID == prior.SessionID &&
					receipt.State == "stopped" && receipt.Disposition == task.CrossTaskRetiredDisposition {
					return true
				}
			}
			t.Fatal("successor started a fresh poll without retaining the retired stale receipt")
		}
		return false
	})
	f.taskRequest(http.MethodPost, "/"+nextID+"/commands", "cancel-next", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("successor task closes", func() bool { return f.graph(nextID).State == "closed" })
	if data, err := os.ReadFile(path); err != nil || string(data) != "unsaved work" {
		t.Fatalf("successor destroyed the retired owner's retained files: %v", err)
	}
	f.taskRequest(http.MethodPost, "/"+priorID+"/commands", "cancel-prior", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("prior task cancels and purges the retained workspace", func() bool {
		_, err := os.Stat(path)
		return f.graph(priorID).State == "closed" && os.IsNotExist(err)
	})
}
