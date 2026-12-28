//go:build integration

package durablejourney_test

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func (f *fixture) delegateResearch(id string, coordinator workflow.Member, draftID string) workflow.Member {
	f.t.Helper()
	f.inject(coordinator, "start_analysis", "workflow_delegate", map[string]any{
		"role": "analyst", "work_key": "analysis", "text": researchGoal,
		"dependencies": []string{draftID}, "repositories": []string{},
	})
	f.reply(coordinator, "start_analysis")
	first := f.researchAttempt(id, "analyst", 1)
	must(f.t, setNativeActivity(f.ctx, f.provider.URL, f.provider.Client(), first.SessionID, first.RuntimeEnvironmentID, "active"))
	return first
}

func TestCancelDelegatedRecoveryDuringShutdown(t *testing.T) {
	t.Parallel()
	f := newExecutionFixture(t, true, nil)
	id := f.submitResearch("research-delegated-reverse")
	parent := f.researchAttempt(id, "coordinator", 1)
	draftID, accepted := f.saveResearchDraft(id, parent)
	first := f.delegateResearch(id, parent, draftID)
	fault := f.terminateSession(first, true)
	f.until("analyst shutdown held before replacement", func() bool {
		analyst := f.graph(id).Members[1]
		return fault.attempts.Load() > 0 && analyst.State == task.Held && analyst.Reason == "session_cleanup_pending"
	})
	f.lifecycle(id, "cancel")
	f.until("cancel recorded while analyst shutdown remains unverified", func() bool {
		return f.status(id).DesiredState == durable.Cancelled
	})
	f.restart()
	f.waitStatusAfterRestart(id)
	graph := f.graph(id)
	if f.status(id).State == durable.Cancelled || f.stats().Creates != 2 ||
		graph.Members[1].ExecutionID != first.ExecutionID || graph.Members[1].Checkpoint != nil {
		t.Fatal("cancellation completed early or recovery escaped the shutdown fence")
	}
	fault.enabled.Store(false)
	f.until("cancelled task and both owned sessions closed", func() bool {
		return f.status(id).State == durable.Cancelled && f.stats().Deletes == 2
	})
	stats := f.stats()
	if stats.Creates != 2 || stats.ReusableDeletes != 0 || stats.Sends != 0 ||
		!bytes.Equal(accepted, f.taskRequest(http.MethodGet, "/"+id+"/results/"+draftID, "", nil, http.StatusOK)) {
		t.Fatal("cancelled analyst was replaced, sent a message or changed accepted evidence")
	}
	f.writeResearchEvidence("delegated-cancel", map[string]any{
		"task_id": id, "accepted_result_id": draftID, "analyst_execution": first.ExecutionID,
		"restart_during_shutdown": true, "stats": stats,
	})
}

func TestDelegatedRecoveryAccessAndExhaustion(t *testing.T) {
	t.Parallel()
	f := newExecutionFixture(t, true, nil)
	id := f.submitResearch("research-delegated")
	parent := f.researchAttempt(id, "coordinator", 1)

	// A named output grant permits result IDs, but never a source-only body.
	f.inject(parent, "private_plan", "workflow_plan", map[string]any{"text": researchNotes, "work_item_ids": []string{}})
	f.reply(parent, "private_plan")
	f.inject(parent, "source_only", "workflow_result", success("source", researchSource))
	sourceID := decode[map[string]string](t, []byte(f.reply(parent, "source_only").Content))["result_id"]
	if sourceID == "" {
		t.Fatal("missing source-only result")
	}
	draftID, _ := f.saveResearchDraft(id, parent)
	first := f.delegateResearch(id, parent, draftID)
	f.terminateSession(first, false)
	second := f.researchAttempt(id, "analyst", 2)
	f.destinationResearchInput(first, second, draftID)
	f.readResearchCheckpoint(second, draftID)

	for _, probe := range []struct {
		caller   workflow.Member
		id, name string
		args     map[string]any
	}{
		{second, "read_source", "workflow_read_result", map[string]any{"result_id": sourceID}},
		{second, "read_plan", "workflow_evidence", map[string]any{"kind": "plans", "limit": 1}},
		{second, "delegate_again", "workflow_delegate", map[string]any{"role": "analyst", "text": "Read the source."}},
		{parent, "send_source", "workflow_message", map[string]any{"member_id": second.ID, "text": researchSource, "expect_response": false}},
	} {
		f.inject(probe.caller, probe.id, probe.name, probe.args)
		reply := f.replyWithError(probe.caller, probe.id, true)
		denial := decode[map[string]string](t, []byte(reply.Content))
		if len(denial) != 1 || denial["error"] != "data unavailable to this attempt" {
			t.Fatalf("unexpected denial for %s", probe.id)
		}
	}
	f.inject(second, "list_results", "workflow_evidence", map[string]any{"kind": "results", "limit": 1})
	page := f.reply(second, "list_results").Content
	if !strings.Contains(page, sourceID) || strings.Contains(page, researchSource) || strings.Contains(page, researchNotes) {
		t.Fatal("result page omitted an authorized ID or exposed a private body")
	}
	f.terminateSession(second, false)
	f.until("both analyst attempts exhausted and closed", func() bool {
		g := f.graph(id)
		return g.State == "held" && g.Reason == "execution_attempts_exhausted" && f.stats().Deletes == 2
	})
	f.restart()
	f.waitStatusAfterRestart(id)
	graph := f.graph(id)
	if len(graph.Members) != 2 || graph.Members[0].ExecutionID != parent.ExecutionID ||
		graph.Members[1].ExecutionID != second.ExecutionID || graph.Members[1].Attempt != 2 ||
		graph.Reason != "execution_attempts_exhausted" || len(graph.Deliveries) != 0 {
		t.Fatal("restart changed the exhausted assignment or retained a denied delivery")
	}
	f.lifecycle(id, "cancel")
	f.until("cleanup after exhaustion", func() bool {
		return f.status(id).State == durable.Cancelled && f.stats().Deletes == 3
	})
	stats := f.stats()
	if stats.Creates != 3 || stats.Peak != 2 || stats.Sends != 0 || stats.ReusableDeletes != 0 {
		t.Fatal("attempt exhaustion or data denial caused an additional effect")
	}
	f.writeResearchEvidence("delegated-exhaustion", map[string]any{
		"task_id": id, "reason": graph.Reason, "source_only_result_id": sourceID,
		"denied": []string{"read_source", "read_plan", "delegate_again", "send_source"}, "stats": stats,
	})
}
