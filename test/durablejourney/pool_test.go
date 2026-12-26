//go:build integration

package durablejourney_test

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func (f *fixture) submitPooled(i int) string {
	body := f.repositorySubmission()
	body["workflow"] = "pooled-team"
	id := decode[durable.Receipt](f.t, f.taskRequest(http.MethodPost, "", fmt.Sprintf("pool-%d", i), body, http.StatusAccepted)).TaskID
	coordinator := f.running(id, "coordinator")
	f.inject(coordinator, "plan", "workflow_plan", map[string]any{"text": "Delegate the fixture work.", "work_item_ids": []string{}})
	f.reply(coordinator, "plan")
	f.inject(coordinator, "delegate", "workflow_delegate", map[string]any{"role": "worker", "work_key": "implementation", "repositories": repositoryAliases(), "text": "Run the fixture."})
	f.reply(coordinator, "delegate")
	return id
}

func (f *fixture) pooledWorker(id, env string) workflow.Member {
	m := f.running(id, "worker")
	if m.RuntimeEnvironmentID != env || m.ClaimObservation == nil || m.ClaimObservation.EnvironmentID != env || m.ClaimObservation.SessionID != m.SessionID {
		f.t.Fatal("pooled worker does not own the expected native session and claim")
	}
	return m
}

func (f *fixture) cancelPooled(id string) {
	f.lifecycle(id, "cancel")
	f.until("pool cleanup", func() bool {
		return f.status(id).State == durable.Cancelled && f.commandState(id, "cancel") == durable.Applied
	})
}

func TestEnvironmentPool(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	primary := f.catalog.claudeEnvironment
	a := f.submitPooled(1)
	first := f.pooledWorker(a, primary)
	b := f.submitPooled(2)
	second := f.pooledWorker(b, primary+"_standby")
	if first.SessionID == second.SessionID {
		t.Fatal("pool shared provider sessions")
	}
	f.restart()
	f.waitStatusAfterRestart(b)
	if m := f.pooledWorker(b, primary+"_standby"); m.SessionID != second.SessionID {
		t.Fatal("restart moved the selected worker")
	}
	f.inject(second, "status", "workflow_status", map[string]any{})
	f.reply(second, "status")
	c := f.submitPooled(3)
	f.until("both environments occupied", func() bool {
		for _, m := range f.graph(c).Members {
			if m.Role == "worker" {
				if m.SessionID != "" || m.State == task.Running {
					t.Fatal("started a third Claude session without capacity")
				}
				return m.Reason == "waiting_for_environment"
			}
		}
		return false
	})
	if f.stats().Creates != 5 {
		t.Fatal("pool exhaustion triggered extra provider creates")
	}
	f.cancelPooled(b)
	f.pooledWorker(c, primary+"_standby")
	f.cancelPooled(a)
	f.cancelPooled(c)
	if stats := f.stats(); stats.Creates != 6 || stats.Deletes != 6 {
		t.Fatalf("expected six sessions and complete cleanup, got %d/%d", stats.Creates, stats.Deletes)
	}
}
