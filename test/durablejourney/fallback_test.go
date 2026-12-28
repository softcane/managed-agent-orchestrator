//go:build integration

package durablejourney_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

const (
	researchGoal   = "Research goal containing original private input."
	researchSample = "Approved summary of the research sources."
	researchSource = "Unapproved original research source."
	researchNotes  = "Unapproved notes about how the source was obtained."
)

func (c fixtureCatalog) researchWorkflow(namespace, name string) (task.Workflow, bool) {
	var primary, target string
	switch name {
	case "managed-openai-to-claude":
		primary, target = "coordinator", "worker"
	case "managed-claude-to-openai":
		primary, target = "worker", "coordinator"
	case "research-openai-to-claude":
		primary, target = "hosted-openai", "hosted-claude"
	case "research-claude-to-openai":
		primary, target = "hosted-claude", "hosted-openai"
	case "research-hosted", "research-delegated", "research-delegated-reverse":
		primary = "hosted-openai"
	case "research-external":
		primary = "external-openai"
	default:
		return task.Workflow{}, false
	}
	binding, _ := c.ResolveProfile(context.Background(), namespace, primary)
	spec := task.Workflow{
		Name: name, UID: "fixture-" + name, Generation: 1, Timeout: 5 * time.Minute,
		Binding: binding, OutputKinds: map[string]string{"brief": "text", "source": "text"},
	}
	if task.UsesSandbox(binding) {
		spec.Policy = &task.Policy{RequireSavedPlan: true}
	}
	if target != "" {
		spec.Fallback = &task.Fallback{
			ProfileName: target, MaxAttempts: 2, Allow: []string{"Results"}, ResultNames: []string{"brief"},
		}
	}
	if name == "research-delegated" || name == "research-delegated-reverse" {
		source, destination := "hosted-openai", "hosted-claude"
		if name == "research-delegated-reverse" {
			source, destination = destination, source
		}
		spec.Roles = []task.Role{{
			Name: "analyst", ProfileName: source, Instructions: "Analyze the accepted research evidence.",
			OutputKinds: map[string]string{"finding": "text"}, CloseAfterResult: true,
			Fallback: &task.Fallback{ProfileName: destination, MaxAttempts: 2, Allow: []string{"Results"}, ResultNames: []string{"brief"}},
		}}
		spec.RequiredWork = []task.WorkItem{{Key: "analysis", Role: "analyst"}}
	}
	return spec, true
}

type sessionDeleteFault struct {
	path     string
	enabled  atomic.Bool
	attempts atomic.Int32
}

func (f *fixture) submitResearch(template string) string {
	f.t.Helper()
	receipt := f.taskRequest(http.MethodPost, "", template, map[string]any{
		"workflow": template, "goal": researchGoal, "checkout": []string{},
	}, http.StatusAccepted)
	return decode[durable.Receipt](f.t, receipt).TaskID
}

func (f *fixture) researchAttempt(id, role string, attempt int64) workflow.Member {
	f.t.Helper()
	var found workflow.Member
	f.until("research "+role+" starts with native session", func() bool {
		for _, current := range f.graph(id).Members {
			if current.Role == role && current.Attempt == attempt && current.State == task.Running && current.SessionID != "" {
				found = current
				return true
			}
		}
		return false
	})
	return found
}

func (f *fixture) execution(id, executionID string) task.Record {
	f.t.Helper()
	record, err := f.db.Get(temporalstate.WithTask(f.ctx, f.namespace, id), f.namespace, executionID)
	must(f.t, err)
	return record
}

func (f *fixture) saveResearchDraft(id string, first workflow.Member) (string, []byte) {
	f.t.Helper()
	draft := success("brief", researchSample)
	draft["outputs"] = append(draft["outputs"].([]map[string]string),
		map[string]string{"name": "source", "kind": "text", "content": researchSource})
	draft["limitations"] = researchNotes
	f.inject(first, "research_draft", "workflow_result", draft)
	saved := decode[struct {
		ID string `json:"result_id"`
	}](f.t, []byte(f.reply(first, "research_draft").Content))
	if saved.ID == "" {
		f.t.Fatal("no accepted research draft")
	}
	f.until("original provider acknowledged the saved draft", func() bool {
		graph := f.graph(id)
		return slices.ContainsFunc(graph.Actions, func(a workflow.Action) bool {
			return a.ExecutionID == first.ExecutionID && a.Reply.Call.ID == "research_draft" && a.ReplyConfirmed
		})
	})
	path := "/" + id + "/results/" + saved.ID
	return saved.ID, f.taskRequest(http.MethodGet, path, "", nil, http.StatusOK)
}

func (f *fixture) destinationResearchInput(first, second workflow.Member, draftID string) string {
	f.t.Helper()
	var sourceClosed bool
	var delivered string
	for _, session := range f.sessions() {
		switch session.ID {
		case first.SessionID:
			sourceClosed = session.Deleted
		case second.SessionID:
			delivered = session.Input
		}
	}
	if !sourceClosed {
		f.t.Fatal("replacement reached the destination before verified source shutdown")
	}
	if second.Continuation == "" || !strings.Contains(delivered, second.Continuation) || !strings.Contains(delivered, draftID) ||
		strings.Contains(delivered, researchGoal) || strings.Contains(delivered, researchSource) || strings.Contains(delivered, researchNotes) {
		f.t.Fatal("destination received an incorrect initial checkpoint or restricted input")
	}
	return delivered
}

func (f *fixture) readResearchCheckpoint(m workflow.Member, draftID string) string {
	f.t.Helper()
	f.inject(m, "read_checkpoint_result", "workflow_read_result", map[string]any{"result_id": draftID})
	content := f.reply(m, "read_checkpoint_result").Content
	result := decode[workflow.Result](f.t, []byte(content))
	if result.ID != draftID || len(result.Outputs) != 1 || result.Outputs[0].Name != "brief" ||
		result.Outputs[0].Content != researchSample || result.Limitations != "" {
		f.t.Fatal("destination result read did not enforce the named output grant")
	}
	return content
}

func (f *fixture) terminateSession(first workflow.Member, blockDelete bool) *sessionDeleteFault {
	f.t.Helper()
	fault := &sessionDeleteFault{path: "/v1/agents/sessions/" + first.SessionID}
	if first.Workflow.Binding.Provider == "anthropic" {
		fault.path = "/v1/sessions/" + first.SessionID
	}
	fault.enabled.Store(blockDelete)
	f.deleteFault.Store(fault)
	must(f.t, setNativeActivity(f.ctx, f.provider.URL, f.provider.Client(), first.SessionID, "", "failed"))
	return fault
}

func TestDurableCrossProviderRecovery(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		destination string
		managed     bool
	}{
		{name: "managed-openai-to-claude", destination: "anthropic", managed: true},
		{name: "managed-claude-to-openai", destination: "openai", managed: true},
		{name: "research-openai-to-claude", destination: "anthropic"},
		{name: "research-claude-to-openai", destination: "openai"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newExecutionFixture(t, !test.managed, nil)
			id := f.submitResearch(test.name)
			first := f.researchAttempt(id, "coordinator", 1)
			deadline := f.status(id).Deadline
			wantReplies := 6
			if test.managed {
				f.inject(first, "plan", "workflow_plan", map[string]any{"text": "Save approved research before comparing it.", "work_item_ids": []string{}})
				f.reply(first, "plan")
				wantReplies++
			}
			draftID, accepted := f.saveResearchDraft(id, first)
			f.restart()
			f.waitStatusAfterRestart(id)
			if test.managed {
				f.workspace.failedExecution.Store(&first.ExecutionID)
			} else {
				f.terminateSession(first, false)
			}

			second := f.researchAttempt(id, "coordinator", 2)
			graph := f.graph(id)
			checkpoint := second.Checkpoint
			if first.ID != second.ID || first.ExecutionID == second.ExecutionID || first.SessionID == second.SessionID ||
				second.Workflow.Binding.Provider != test.destination || len(second.PriorExecutions) != 1 {
				t.Fatalf("recovery did not replace the exact logical assignment: first=%s second=%s", first.ExecutionID, second.ExecutionID)
			}
			previous := second.PriorExecutions[0]
			if previous.ID != first.ExecutionID || previous.SessionID != first.SessionID ||
				previous.Provider != first.Workflow.Binding.Provider || previous.ProfileName != first.Workflow.Binding.ProfileName {
				t.Fatalf("prior execution lost original provider identity: %+v", previous)
			}
			if checkpoint == nil || checkpoint.Assignment != first.ID || checkpoint.FromExecution != first.ExecutionID ||
				checkpoint.Destination != second.Workflow.Binding.ProfileName || !slices.Contains(checkpoint.ResultIDs, draftID) ||
				len(checkpoint.Unresolved) != 0 || !checkpoint.Deadline.Equal(deadline) {
				t.Fatalf("replacement checkpoint omitted accepted recovery evidence: %+v", checkpoint)
			}
			execution := f.execution(id, second.ExecutionID)
			if graph.ID != id || !graph.Deadline.Equal(deadline) || !execution.Deadline.Equal(deadline) || execution.ComputeAttempted != test.managed {
				t.Fatal("replacement changed original task lifetime or compute mode")
			}
			wantPolls := 0
			if test.managed {
				wantPolls = 1
				f.until("replacement worker released", func() bool { return f.workspace.released(second.ExecutionID) })
				if previous.RecoveryCause != "sandbox_container_terminated" || f.workspace.released(first.ExecutionID) {
					t.Fatal("failed worker was not replaced on fresh managed compute")
				}
			}
			delivered := f.destinationResearchInput(first, second, draftID)
			result := f.readResearchCheckpoint(second, draftID)
			for _, probe := range []struct {
				id, name string
				args     map[string]any
			}{
				{id: "read_events", name: "workflow_evidence", args: map[string]any{"kind": "events", "limit": 1}},
				{id: "send_message", name: "workflow_message", args: map[string]any{"member_id": first.ID, "text": "Check earlier messages", "expect_response": false}},
				{id: "review_workspace", name: "workflow_review", args: map[string]any{}},
			} {
				f.inject(second, probe.id, probe.name, probe.args)
				denial := decode[map[string]string](t, []byte(f.replyWithError(second, probe.id, true).Content))
				if denial["error"] != "data unavailable to this attempt" {
					t.Fatalf("restricted tool %s did not enforce the recovery grant: %v", probe.name, denial)
				}
			}

			final := success("brief", "The replacement used the approved summary to finish the research.", draftID)
			final["outputs"] = append(final["outputs"].([]map[string]string),
				map[string]string{"name": "source", "kind": "text", "content": "The original source is held separately."})
			final["complete_task"] = true
			f.inject(second, "complete_research", "workflow_result", final)
			f.reply(second, "complete_research")
			f.until("completed research and both native sessions deleted", func() bool {
				return f.status(id).State == "completed" && f.stats().Deletes == 2
			})
			stats := f.stats()
			if stats.Creates != 2 || stats.Peak != 1 || stats.Replies != wantReplies || stats.QueuePolls != wantPolls || stats.Sends != 0 || stats.ReusableDeletes != 0 || !bytes.Equal(accepted,
				f.taskRequest(http.MethodGet, "/"+id+"/results/"+draftID, "", nil, http.StatusOK)) {
				t.Fatal("recovery duplicated execution, claimed a hosted queue, or changed accepted evidence")
			}
			f.writeResearchEvidence(test.name, map[string]any{
				"task_id": id, "temporal_workflow_id": durable.TemporalWorkflowID(f.namespace, id), "deadline": deadline, "accepted_result_id": draftID,
				"first": previous, "second_execution": second.ExecutionID, "checkpoint": checkpoint,
				"destination_input": delivered, "destination_result_read": json.RawMessage(result), "stats": stats,
			})
		})
	}
}

func TestDurableDelegatedProviderRecovery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		template, source, destination, evidence string
	}{
		{"research-delegated", "openai", "anthropic", "delegated-provider-recovery"},
		{"research-delegated-reverse", "anthropic", "openai", "delegated-provider-recovery-reverse"},
	} {
		t.Run(tc.source+"-to-"+tc.destination, func(t *testing.T) {
			t.Parallel()
			f := newExecutionFixture(t, true, nil)
			id := f.submitResearch(tc.template)
			coordinator := f.researchAttempt(id, "coordinator", 1)
			deadline := f.status(id).Deadline
			draftID, accepted := f.saveResearchDraft(id, coordinator)
			f.inject(coordinator, "delegate_analysis", "workflow_delegate", map[string]any{
				"role": "analyst", "work_key": "analysis", "text": researchGoal, "dependencies": []string{draftID}, "repositories": []string{},
			})
			delegation := decode[map[string]string](t, []byte(f.reply(coordinator, "delegate_analysis").Content))
			first := f.researchAttempt(id, "analyst", 1)
			if first.ID != delegation["member_id"] || first.ParentMemberID != coordinator.ID || first.Workflow.Binding.Provider != tc.source {
				t.Fatal("coordinator did not launch the accepted analyst")
			}
			must(t, setNativeActivity(f.ctx, f.provider.URL, f.provider.Client(), first.SessionID, first.RuntimeEnvironmentID, "active"))
			f.terminateSession(first, false)
			second := f.researchAttempt(id, "analyst", 2)
			checkpoint := second.Checkpoint
			if second.ID != first.ID || second.ExecutionID == first.ExecutionID || second.SessionID == first.SessionID ||
				second.ParentMemberID != coordinator.ID || second.WorkKey != first.WorkKey || second.Workflow.Binding.Provider != tc.destination ||
				!slices.Equal(second.Dependencies, []string{draftID}) || len(second.PriorExecutions) != 1 ||
				second.PriorExecutions[0].ID != first.ExecutionID || checkpoint == nil || checkpoint.Assignment != first.ID ||
				checkpoint.FromExecution != first.ExecutionID || checkpoint.Destination != second.Workflow.Binding.ProfileName ||
				len(checkpoint.Unresolved) != 0 || !slices.Contains(checkpoint.ResultIDs, draftID) || !checkpoint.Deadline.Equal(deadline) {
				t.Fatalf("analyst replacement lost its assignment, prerequisite, or lifetime: %+v", checkpoint)
			}
			delivered := f.destinationResearchInput(first, second, draftID)
			f.restart()
			f.waitStatusAfterRestart(id)
			resumed := f.researchAttempt(id, "analyst", 2)
			if resumed.ExecutionID != second.ExecutionID || resumed.SessionID != second.SessionID || resumed.Checkpoint == nil ||
				resumed.Checkpoint.FromExecution != first.ExecutionID || !resumed.Checkpoint.Deadline.Equal(deadline) {
				t.Fatal("worker restart lost or replaced the selected analyst attempt")
			}
			destinationRead := f.readResearchCheckpoint(resumed, draftID)
			f.inject(second, "finish_analysis", "workflow_result", success("finding", "The analysis used the approved source summary.", draftID))
			analystResult := decode[map[string]string](t, []byte(f.reply(second, "finish_analysis").Content))["result_id"]
			if analystResult == "" {
				t.Fatal("replacement saved no analyst result")
			}
			f.until("replacement result handoff is confirmed for the original coordinator", func() bool {
				graph := f.graph(id)
				return slices.ContainsFunc(graph.Deliveries, func(d workflow.Delivery) bool {
					return d.SenderID == first.ID && d.RecipientID == coordinator.ID && strings.Contains(d.Message.Text, analystResult) && workflow.DeliveryReceived(graph, d)
				})
			})
			final := success("brief", "The coordinator accepted the replacement analyst's research.", analystResult)
			final["outputs"] = append(final["outputs"].([]map[string]string),
				map[string]string{"name": "source", "kind": "text", "content": "Approved source summary."})
			final["complete_task"] = true
			f.inject(coordinator, "finish_delegated_research", "workflow_result", final)
			f.reply(coordinator, "finish_delegated_research")
			f.until("delegated research completes and every native session is deleted", func() bool {
				return f.status(id).State == "completed" && f.stats().Deletes == 3
			})
			graph := f.graph(id)
			stats := f.stats()
			if len(graph.Members) != 2 || graph.Members[0].ExecutionID != coordinator.ExecutionID || !graph.Deadline.Equal(deadline) ||
				stats.Creates != 3 || stats.Peak != 2 || stats.Replies != 5 || stats.Sends != 1 || stats.QueuePolls != 0 || stats.ReusableDeletes != 0 || !bytes.Equal(accepted,
				f.taskRequest(http.MethodGet, "/"+id+"/results/"+draftID, "", nil, http.StatusOK)) {
				t.Fatal("analyst replacement changed the parent execution, replayed an effect, or changed accepted evidence")
			}
			f.writeResearchEvidence(tc.evidence, map[string]any{
				"source_provider": first.Workflow.Binding.Provider, "destination_provider": second.Workflow.Binding.Provider,
				"deadline": deadline, "accepted_result_id": draftID, "restart_verified": true,
				"task_id": id, "coordinator_execution": coordinator.ExecutionID, "first_execution": first.ExecutionID,
				"second_execution": second.ExecutionID, "checkpoint": checkpoint, "analyst_result_id": analystResult,
				"destination_input": delivered, "destination_result_read": json.RawMessage(destinationRead), "stats": stats,
			})
		})
	}
}

func TestDurableProviderRecoveryHolds(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		template    string
		blockDelete bool
	}{
		{name: "fallback-disabled", template: "research-hosted"},
		{name: "shutdown-unverified", template: "research-openai-to-claude", blockDelete: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newExecutionFixture(t, true, nil)
			id := f.submitResearch(test.template)
			first := f.researchAttempt(id, "coordinator", 1)
			draftID, accepted := f.saveResearchDraft(id, first)
			fault := f.terminateSession(first, test.blockDelete)
			f.until("saved recovery decision or unverified shutdown", func() bool {
				graph := f.graph(id)
				if test.blockDelete {
					return fault.attempts.Load() > 0 && graph.Members[0].State == task.Held && graph.Members[0].Reason == "session_cleanup_pending"
				}
				return graph.State == "held" && graph.Reason == "fallback_disabled"
			})
			f.restart()
			f.waitStatusAfterRestart(id)
			graph := f.graph(id)
			stats := f.stats()
			if stats.Creates != 1 || graph.Members[0].ExecutionID != first.ExecutionID ||
				graph.Members[0].Checkpoint != nil || test.blockDelete && stats.Deletes != 0 {
				t.Fatal("unapproved recovery reached a destination")
			}
			if !bytes.Equal(accepted, f.taskRequest(http.MethodGet, "/"+id+"/results/"+draftID, "", nil, http.StatusOK)) {
				t.Fatal("recovery hold changed accepted evidence")
			}
			f.taskRequest(http.MethodPost, "/"+id+"/commands", "research-cancel",
				durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
			f.until("cancellation fences recovery before the cleanup fault is lifted", func() bool {
				return f.status(id).DesiredState == durable.Cancelled
			})
			fault.enabled.Store(false)
			f.until("research cancellation and owned provider cleanup", func() bool {
				return f.status(id).State == durable.Cancelled && f.stats().Deletes == 1
			})
			if f.stats().Creates != 1 {
				t.Fatal("cancellation dispatched a provider fallback")
			}
			f.writeResearchEvidence(test.name, map[string]any{"task_id": id, "reason": graph.Members[0].Reason, "stats": f.stats()})
		})
	}
}

func (f *fixture) writeResearchEvidence(name string, evidence any) {
	f.t.Helper()
	body, err := json.MarshalIndent(evidence, "", "  ")
	must(f.t, err)
	must(f.t, os.WriteFile(filepath.Join(f.evidence, name+".json"), body, 0600))
}

func TestDurableTerminalCoordinatorAfterFinalCommit(t *testing.T) {
	t.Parallel()
	f := newExecutionFixture(t, true, nil)
	id := f.submitResearch("research-openai-to-claude")
	first := f.researchAttempt(id, "coordinator", 1)
	path := "/v1/agents/sessions/" + first.SessionID + "/events"
	f.rejectEventsPath.Store(&path)
	final := success("brief", "Accepted final comparison.")
	final["outputs"] = append(final["outputs"].([]map[string]string),
		map[string]string{"name": "source", "kind": "text", "content": researchSource})
	final["complete_task"] = true
	f.inject(first, "final_commit", "workflow_result", final)
	f.until("final result committed and its reply uncertain", func() bool {
		g := f.graph(id)
		return g.HasCurrentFinalResult() && len(g.Actions) == 1 && g.Actions[0].Held && !g.Actions[0].ReplyConfirmed
	})
	before := f.graph(id)
	f.terminateSession(first, false)
	f.until("terminal session closed without opening the fallback", func() bool {
		return f.status(id).State == "completed" && f.stats().Deletes == 1
	})
	g := f.graph(id)
	if g.LatestResultID != before.LatestResultID || len(g.Actions) != 1 || !g.Actions[0].Retired || g.Actions[0].ReplyConfirmed ||
		g.Actions[0].ReplyDispatches != 1 || g.Members[0].State != task.Closed || g.Members[0].ExecutionID != first.ExecutionID ||
		f.stats().Creates != 1 || f.stats().Replies != 0 {
		t.Fatal("terminal cleanup changed the result, retried an uncertain reply or replaced completed work")
	}
}

func TestCancelManagedClaudeBeforeFirstPoll(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	gate := newGate(t)
	f.claudeCreateGate.Store(gate)
	submit := func(key string) string {
		t.Helper()
		receipt := f.taskRequest(http.MethodPost, "", key, map[string]any{
			"workflow": "managed-claude-to-openai", "goal": researchGoal, "checkout": []string{},
		}, http.StatusAccepted)
		return decode[durable.Receipt](t, receipt).TaskID
	}
	id := submit("cancel-before-poll")
	gate.wait(t)
	session := f.sessions()[0]
	state := func() string {
		body, err := fixtureWireRequest(f.ctx, f.provider.URL, f.provider.Client(), http.MethodPost,
			"/fixture/claude-work-status", map[string]string{"session": session.ID}, http.StatusOK)
		must(t, err)
		return decode[struct {
			State string `json:"state"`
		}](t, body).State
	}
	if state() != "queued" || f.polls.Load() != 0 {
		t.Fatal("expected queued work before session creation reply")
	}
	f.lifecycle(id, "cancel")
	gate.requirePending(t)
	gate.open()
	f.until("cancel applied and managed session closed", func() bool {
		return f.status(id).State == durable.Cancelled && f.graph(id).State == "closed"
	})
	m := f.graph(id).Members[0]
	child := f.execution(id, m.ExecutionID)
	if f.polls.Load() != 0 || f.stats().Creates != 1 || f.stats().Deletes != 1 || state() != "stopped" ||
		child.Claim.ID != "work_"+session.ID || child.Claim.SessionID != session.ID || child.ClaimAttempted ||
		!child.CleanupVerified || child.ClaimAcknowledged || child.ComputeAttempted || child.Claim.Secret != "" {
		t.Fatal("cancellation must discover and stop only the queued work, without polling or launching it")
	}

	nextID := submit("reuse-after-cancel")
	next := f.researchAttempt(nextID, "coordinator", 1)
	owned := f.execution(nextID, next.ExecutionID)
	if next.SessionID == session.ID || owned.Claim.ID != "work_"+next.SessionID || owned.Claim.SessionID != next.SessionID ||
		!owned.ClaimAcknowledged || !owned.ComputeAttempted || state() != "stopped" {
		t.Fatal("successor must acknowledge and launch only its own work")
	}
	if len(next.ClaimPollHistory) != 1 {
		t.Fatal("expected exactly one retired delivery before the successor's own work")
	}
	stale := next.ClaimPollHistory[0]
	if stale.WorkID != child.Claim.ID || stale.SessionID != session.ID || stale.EnvironmentID != next.RuntimeEnvironmentID ||
		stale.State != "stopped" || stale.Disposition != task.CrossTaskRetiredDisposition {
		t.Fatal("successor did not retain the exact stopped delivery from the cancelled task")
	}
	f.lifecycle(nextID, "cancel")
	f.until("successor closes", func() bool {
		return f.status(nextID).State == durable.Cancelled && f.graph(nextID).State == "closed"
	})
	stats := f.stats()
	if stats.QueuePolls != 2 || stats.StoppedAckAttempts != 0 || stats.Creates != 2 || stats.Deletes != 2 || stats.ReusableDeletes != 0 {
		t.Fatal("expected one stopped delivery, one fresh delivery and cleanup of both owned sessions")
	}
}
