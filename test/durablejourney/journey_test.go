//go:build integration

package durablejourney_test

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalexec"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalworker "go.temporal.io/sdk/worker"
	temporalworkflow "go.temporal.io/sdk/workflow"
)

// TestDurableHTTPJourney uses real Temporal, encrypted artifacts, the public HTTP API,
// native HTTP adapters, and deliberately scripted provider simulators. It proves
// Git recovery across restarts and simulated provider sequencing.
func TestDurableHTTPJourney(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	submit := f.repositorySubmission()
	original := f.taskRequest(http.MethodPost, "", "submission", submit, http.StatusAccepted)
	receipt := decode[durable.Receipt](t, original)
	id := receipt.TaskID
	initial, err := f.temporal.DescribeWorkflow(f.ctx, durable.TemporalWorkflowID(f.namespace, id), "")
	must(t, err)
	initialRunID := initial.RawResponse.WorkflowExecutionInfo.Execution.RunId
	if !bytes.Equal(original, f.taskRequest(http.MethodPost, "", "submission", submit, http.StatusAccepted)) {
		t.Fatal("task retry changed original receipt")
	}
	t.Cleanup(func() {
		_ = f.temporal.TerminateWorkflow(f.ctx, durable.TemporalWorkflowID(f.namespace, id), "", "owned journey teardown")
	})
	f.request(f.api, http.MethodGet, "/v1/namespaces/other/tasks/"+id, "", nil, http.StatusNotFound)

	coordinator := f.running(id, "coordinator")
	status := decode[struct {
		TemporalWorkflowID string `json:"temporal_workflow_id"`
	}](t, f.taskRequest(http.MethodGet, "/"+id, "", nil, http.StatusOK))
	workflowID := durable.TemporalWorkflowID(f.namespace, id)
	if status.TemporalWorkflowID != workflowID {
		t.Fatalf("HTTP task Temporal workflow ID = %q, want %q", status.TemporalWorkflowID, workflowID)
	}
	f.until("Temporal workflow state is readable using the HTTP workflow ID", func() bool {
		value, err := f.temporal.QueryWorkflow(f.ctx, status.TemporalWorkflowID, "", temporalexec.StateQuery)
		var state temporalexec.State
		return err == nil && value.Get(&state) == nil && state.Episode > 0
	})
	f.inject(coordinator, "plan", "workflow_plan", map[string]any{"text": "Have the worker repair the fixture, preserve files and objections, then ask a separately assigned reviewer to inspect that exact revision.", "work_item_ids": []string{}, "objections": []string{"Simulated inference does not prove agent implementation"}, "abandoned": []string{}})
	f.reply(coordinator, "plan")
	f.assertPinned(id)
	// Move the branches after admission. The worker must start from the older
	// admitted objects and its task branch must leave the new upstream tips intact.
	upstream := f.advanceUpstream()
	f.inject(coordinator, "delegate_worker", "workflow_delegate", map[string]any{"role": "worker", "text": "Repair the fixture and save exact files. Ask the caller before widening scope.", "work_key": "implementation", "repositories": repositoryAliases()})
	f.reply(coordinator, "delegate_worker")
	worker := f.running(id, "worker")
	if worker.Workflow.Binding.Provider != "anthropic" || coordinator.Workflow.Binding.Provider != "openai" {
		t.Fatal("mixed-provider assignments were not preserved")
	}
	f.assertCheckout(worker, f.baseCommits)
	pushed := f.repairAndPush(worker)
	f.assertRemote(pushed, upstream)

	strangerID := decode[durable.Receipt](t, f.taskRequest(http.MethodPost, "", "foreign-task", submit, http.StatusAccepted)).TaskID
	stranger := f.running(strangerID, "coordinator")
	f.assertCheckout(stranger, upstream)
	f.taskRequest(http.MethodPost, "/"+strangerID+"/commands", "cancel-foreign", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("foreign task cleanup", func() bool {
		return f.status(strangerID).State == durable.Cancelled &&
			f.commandState(strangerID, "cancel-foreign") == durable.Applied
	})

	deadline := f.graph(id).Deadline
	if got := deadline.Sub(f.graph(id).CreatedAt).Minutes(); got != 10 {
		t.Fatalf("deadline elapsed duration = %v minutes, want 10", got)
	}

	f.inject(worker, "scope_question", "workflow_question", map[string]any{"text": "Use the narrower scope for this fixture?", "work_item_ids": []string{worker.ID}})
	f.reply(worker, "scope_question")
	var question durable.Question
	f.until("durable pending question", func() bool {
		r := f.status(id)
		if len(r.Questions) != 1 {
			return false
		}
		question = r.Questions[0]
		return question.CommandID == ""
	})
	questions := decode[struct {
		Items []durable.Question `json:"items"`
	}](t, f.taskRequest(http.MethodGet, "/"+id+"/questions", "", nil, http.StatusOK))
	if len(questions.Items) != 1 || questions.Items[0].ID != question.ID || questions.Items[0].CommandID != "" {
		t.Fatal("HTTP questions collection lacks the pending question")
	}
	oldWorkerExecution := worker.ExecutionID
	before := f.stats()
	f.restart()
	f.waitStatusAfterRestart(id)
	restored := f.status(id)
	if len(restored.Questions) != 1 || restored.Questions[0].ID != question.ID || restored.Questions[0].CommandID != "" {
		t.Fatal("pending question lost across worker/API restart")
	}
	if after := f.stats(); after.Creates != before.Creates {
		t.Fatal("restart recreated an existing native session")
	}
	if restarted := f.graph(id).Deadline; !restarted.Equal(deadline) {
		t.Fatalf("restart changed deadline from %s to %s", deadline, restarted)
	}

	dirtyPause := filepath.Join(f.checkoutDirectory(coordinator, "calculator"), "unsaved.txt")
	must(t, os.WriteFile(dirtyPause, []byte("unsaved"), 0600))
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "pause-dirty", durable.CommandInput{Kind: "pause"}, http.StatusAccepted)
	f.until("pause checks the unsaved working tree", func() bool {
		select {
		case execution := <-f.workspace.verificationConflicts:
			return execution == coordinator.ExecutionID
		default:
			return false
		}
	})
	if f.commandState(id, "pause-dirty") == durable.Applied {
		t.Fatal("pause applied with unsaved changes")
	}
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "resume-dirty", durable.CommandInput{Kind: "resume"}, http.StatusAccepted)
	f.until("resume supersedes the pending dirty pause", func() bool {
		return f.commandState(id, "pause-dirty") == durable.Rejected &&
			f.commandState(id, "resume-dirty") == durable.Applied
	})
	if current := f.running(id, "coordinator"); current.ExecutionID != coordinator.ExecutionID {
		t.Fatal("abandoned pause replaced the coordinator workspace")
	}
	if data, err := os.ReadFile(dirtyPause); err != nil || string(data) != "unsaved" {
		t.Fatalf("pause fence lost unsaved changes: %v", err)
	}
	must(t, os.Remove(dirtyPause))
	pause := f.taskRequest(http.MethodPost, "/"+id+"/commands", "pause", durable.CommandInput{Kind: "pause"}, http.StatusAccepted)
	f.until("pause applied after cleanup", func() bool { return f.commandState(id, "pause") == durable.Applied })
	if !bytes.Equal(pause, f.taskRequest(http.MethodPost, "/"+id+"/commands", "pause", durable.CommandInput{Kind: "pause"}, http.StatusAccepted)) {
		t.Fatal("pause receipt changed after cleanup")
	}
	if stats := f.stats(); stats.Creates != stats.Deletes {
		t.Fatalf("pause left native sessions: %+v", stats)
	}
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "resume", durable.CommandInput{Kind: "resume"}, http.StatusAccepted)
	f.until("coordinator replacement while worker waits without a session", func() bool {
		g := f.graph(id)
		coordinatorReady, workerWaiting := false, false
		for _, m := range g.Members {
			if m.Role == "coordinator" && m.Attempt == 2 {
				coordinatorReady = true
			}
			if m.Role == "worker" && m.State == "closed" && m.Attempt == 1 {
				workerWaiting = true
			}
		}
		return coordinatorReady && workerWaiting
	})
	answerInput := durable.CommandInput{Kind: "answer", QuestionID: question.ID, Text: "Use the narrower scope."}
	answer := f.taskRequest(http.MethodPost, "/"+id+"/commands", "answer", answerInput, http.StatusAccepted)
	f.until("correlated HTTP answer applied", func() bool { return f.commandState(id, "answer") == durable.Applied })
	if !bytes.Equal(answer, f.taskRequest(http.MethodPost, "/"+id+"/commands", "answer", answerInput, http.StatusAccepted)) {
		t.Fatal("answer receipt changed on exact retry")
	}
	coordinator = f.running(id, "coordinator")
	worker = f.running(id, "worker")
	if coordinator.Attempt != 2 || worker.Attempt != 2 {
		t.Fatal("resume did not replace the closed attempts")
	}
	f.assertCheckout(worker, commitIDs(pushed))
	if _, err := os.Stat(f.workspace.directory(oldWorkerExecution)); !os.IsNotExist(err) {
		t.Fatalf("retired author workspace survived pause: %v", err)
	}
	for _, member := range []workflow.Member{coordinator, worker} {
		execution, err := f.db.Get(temporalstate.WithTask(f.ctx, f.namespace, id), f.namespace, member.ExecutionID)
		must(t, err)
		if !execution.Deadline.Equal(deadline) {
			t.Fatalf("replacement deadline %s differs from original %s", execution.Deadline, deadline)
		}
	}

	workerFinal := success("finding", "The fixed revision is saved and the narrower scope is confirmed.")
	workerFinal["repositories"] = pushed
	workerFinal["test_report"] = "Both arithmetic tests passed before push."
	f.inject(worker, "worker_result", "workflow_result", workerFinal)
	f.reply(worker, "worker_result")
	workerResult := f.result(id, "worker")
	originalResult := f.taskRequest(http.MethodGet, "/"+id+"/results/"+workerResult, "", nil, http.StatusOK)
	f.inject(coordinator, "review_before_tester", "workflow_delegate", map[string]any{"role": "reviewer", "text": "This omits the required tester evidence.", "work_key": "review", "dependencies": []string{workerResult}, "repositories": repositoryAliases()})
	f.replyWithError(coordinator, "review_before_tester", true)
	f.inject(coordinator, "delegate_tester", "workflow_delegate", map[string]any{"role": "tester", "text": "Validate the fixture from the worker's exact saved evidence.", "dependencies": []string{workerResult}, "repositories": repositoryAliases()})
	f.reply(coordinator, "delegate_tester")
	tester := f.running(id, "tester")
	f.assertCheckout(tester, f.baseCommits)
	f.checkout(tester, pushed)
	f.runArithmeticTests(tester)
	validated := success("tests", "Both Git fixtures passed at the pushed commits.", workerResult)
	validated["test_report"] = "Both independently executed tests passed."
	f.inject(tester, "tester_result", "workflow_result", validated)
	f.reply(tester, "tester_result")
	testerResult := f.result(id, "tester")

	f.inject(coordinator, "delegate_review", "workflow_delegate", map[string]any{"role": "reviewer", "text": "Review the exact saved fixture and coordinator continuation independently.", "work_key": "review", "dependencies": []string{workerResult, testerResult}, "repositories": repositoryAliases()})
	f.reply(coordinator, "delegate_review")
	reviewer := f.running(id, "reviewer")
	f.assertCheckout(reviewer, f.baseCommits)
	review := map[string]any{
		"result_id": workerResult, "approved": true,
		"findings":    "I inspected the repaired arithmetic and verified the original tests.",
		"test_report": "Both independently executed tests passed.",
	}
	f.inject(reviewer, "review_without_checkout", "workflow_review", review)
	f.replyWithError(reviewer, "review_without_checkout", true)
	f.checkout(reviewer, pushed)
	reviewDirectory := f.checkoutDirectory(reviewer, "calculator")
	f.git(reviewDirectory, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "Unreviewed revision")
	f.inject(reviewer, "review_changed_commit", "workflow_review", review)
	f.replyWithError(reviewer, "review_changed_commit", true)
	f.git(reviewDirectory, "reset", "--hard", pushed["calculator"].Commit)
	f.runArithmeticTests(reviewer)
	f.inject(reviewer, "review_exact_commits", "workflow_review", review)
	verifiedReview := decode[durable.Review](t, []byte(f.reply(reviewer, "review_exact_commits").Content))
	if verifiedReview.ResultID != workerResult || !verifiedReview.Approved {
		t.Fatalf("review failed to bind the accepted author result: %+v", verifiedReview)
	}
	reviewerOutput := success("review", "Both original tests passed independently at the pushed commits.", workerResult, testerResult)
	f.inject(reviewer, "review_result", "workflow_result", reviewerOutput)
	f.reply(reviewer, "review_result")
	reviewResult := f.result(id, "reviewer")
	f.until("saved result deliveries confirmed", func() bool {
		g := f.graph(id)
		for _, a := range g.Actions {
			if !a.ReplyConfirmed && !a.Retired {
				return false
			}
		}
		for _, d := range g.Deliveries {
			if !d.Confirmed && d.SupersededBy == "" {
				return false
			}
		}
		return true
	})
	final := success("brief", "The fixture task resumed from verified files and completed with separately assigned review.", workerResult, testerResult, reviewResult)
	final["repositories"] = pushed
	final["complete_task"] = true
	f.inject(coordinator, "final_result", "workflow_result", final)
	f.reply(coordinator, "final_result")
	f.until("terminal task and confirmed native cleanup", func() bool {
		r := f.status(id)
		return r.State == "completed" && f.stats().Creates == f.stats().Deletes
	})
	if !bytes.Equal(originalResult, f.taskRequest(http.MethodGet, "/"+id+"/results/"+workerResult, "", nil, http.StatusOK)) {
		t.Fatal("original immutable result changed")
	}
	finalState := f.status(id)
	if len(finalState.Plans) != 1 || len(finalState.Reviews) != 1 || len(finalState.WorkItems) != 4 || finalState.Questions[0].AnsweredBy != "external" {
		t.Fatalf("missing final evidence: %+v", finalState)
	}
	finalResult := decode[workflow.Result](t, f.taskRequest(http.MethodGet, "/"+id+"/results/"+f.result(id, "coordinator"), "", nil, http.StatusOK))
	if !maps.Equal(finalResult.Repositories, pushed) {
		t.Fatalf("final result did not retain both verified commits: %+v", finalResult)
	}
	f.assertRemote(pushed, upstream)
	for _, w := range finalState.WorkItems {
		if (w.Role == "coordinator" || w.Role == "worker") && (len(w.Attempts) != 2 || !w.Attempts[0].Revoked) {
			t.Fatalf("replacement fence missing: %+v", w)
		}
	}
	f.taskRequest(http.MethodGet, "/"+id+"/commands", "", nil, http.StatusOK)
	f.taskRequest(http.MethodGet, "/"+id+"/audit", "", nil, http.StatusOK)
	f.taskRequest(http.MethodGet, "/"+id+"/plan", "", nil, http.StatusOK)
	cancelID := decode[durable.Receipt](t, f.taskRequest(http.MethodPost, "", "cancel-task", map[string]any{"checkout": []string{}, "workflow": "repository-team", "goal": "Exercise cancellation while a managed session is active."}, http.StatusAccepted)).TaskID
	f.running(cancelID, "coordinator")
	cancellation := f.taskRequest(http.MethodPost, "/"+cancelID+"/commands", "cancel", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("cancel applied and sessions absent", func() bool {
		return f.status(cancelID).State == durable.Cancelled && f.commandState(cancelID, "cancel") == durable.Applied && f.stats().Creates == f.stats().Deletes
	})
	if !bytes.Equal(cancellation, f.taskRequest(http.MethodPost, "/"+cancelID+"/commands", "cancel", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)) {
		t.Fatal("cancel replay changed receipt")
	}
	// Final evidence must be archived before Temporal closes the parent.
	must(t, f.temporal.GetWorkflow(f.ctx, workflowID, "").Get(f.ctx, nil))
	replayed := f.replayTaskHistory(workflowID, initialRunID)
	// Deleting this owned, closed execution simulates expired Temporal retention.
	_, err = f.temporal.WorkflowService().DeleteWorkflowExecution(f.ctx, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID}})
	must(t, err)
	f.until("closed history removed", func() bool {
		_, err := f.temporal.DescribeWorkflow(f.ctx, workflowID, "")
		return err != nil
	})
	if !bytes.Equal(originalResult, f.taskRequest(http.MethodGet, "/"+id+"/results/"+workerResult, "", nil, http.StatusOK)) {
		t.Fatal("archived original result changed")
	}
	if !bytes.Equal(original, f.taskRequest(http.MethodPost, "", "submission", submit, http.StatusAccepted)) {
		t.Fatal("post-retention retry changed original receipt")
	}
	f.taskRequest(http.MethodPost, "", "submission", map[string]any{"checkout": []string{}, "workflow": "repository-team", "goal": "different"}, http.StatusConflict)
	summary := map[string]any{"scope": "real Temporal and encrypted artifacts, public HTTP API, scripted OpenAI/Anthropic HTTP simulators; local compute fixture and real bare Git remotes", "task": finalState, "cancelled_task": f.status(cancelID), "stats": f.stats(), "worker_api_store_restart": true, "pause_resume_replacements": true, "dirty_pause_superseded_without_losing_changes": true, "original_submission_receipt": json.RawMessage(original), "original_result": json.RawMessage(originalResult), "pinned_commits": f.baseCommits, "pushed_commits": pushed, "upstream_tips": upstream, "temporal_workflow_id": status.TemporalWorkflowID, "temporal_state_query_verified": true, "deadline_preserved": true, "dependency_and_optional_role_evidence": true, "replayed_runs": replayed, "post_retention_results_and_idempotency": true}
	data, err := json.MarshalIndent(summary, "", "  ")
	must(t, err)
	path := filepath.Join(f.evidence, "durable-http-journey.json")
	must(t, os.WriteFile(path, data, 0600))
	t.Logf("durable public HTTP journey passed; evidence %s", path)
}

func (f *fixture) replayTaskHistory(workflowID, initialRunID string) int {
	t := f.t
	t.Helper()
	replayer, err := temporalworker.NewWorkflowReplayerWithOptions(temporalworker.WorkflowReplayerOptions{DataConverter: f.converter})
	must(t, err)
	replayer.RegisterWorkflowWithOptions(temporalexec.TaskWorkflow, temporalworkflow.RegisterOptions{Name: temporalexec.TaskWorkflowName})
	replayed := 0
	for runID := initialRunID; runID != ""; {
		history := &historypb.History{}
		iter := f.temporal.GetWorkflowHistory(f.ctx, workflowID, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			event, err := iter.Next()
			must(t, err)
			history.Events = append(history.Events, event)
		}
		must(t, replayer.ReplayWorkflowHistoryWithOptions(nil, history, temporalworker.ReplayWorkflowHistoryOptions{OriginalExecution: temporalworkflow.Execution{ID: workflowID, RunID: runID}}))
		replayed++
		next := ""
		if len(history.Events) > 0 {
			if continued := history.Events[len(history.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes(); continued != nil {
				next = continued.NewExecutionRunId
			}
		}
		runID = next
	}
	if replayed < 2 {
		t.Fatal("journey did not exercise Continue-As-New replay")
	}
	return replayed
}

func (f *fixture) commandState(id, requestID string) string {
	for _, c := range f.status(id).Commands {
		if c.Receipt.RequestID == requestID {
			return c.State
		}
	}
	return ""
}
func (f *fixture) checkoutDirectory(member workflow.Member, alias string) string {
	return filepath.Join(f.workspace.directory(member.ExecutionID), "repos", alias)
}
func (f *fixture) assertPinned(id string) {
	f.t.Helper()
	pinned := f.graph(id).Repositories
	if len(pinned) != len(f.baseCommits) {
		f.t.Fatalf("admitted %d repositories, want %d", len(pinned), len(f.baseCommits))
	}
	for alias, commit := range f.baseCommits {
		if pinned[alias].Revision != commit {
			f.t.Fatalf("admission pinned %s %s, want %s", alias, pinned[alias].Revision, commit)
		}
	}
}
func (f *fixture) advanceUpstream() map[string]string {
	f.t.Helper()
	tips := make(map[string]string, len(f.repositoryPaths))
	for alias, remote := range f.repositoryPaths {
		other := f.t.TempDir()
		f.git(other, "clone", "-q", remote, ".")
		must(f.t, os.WriteFile(filepath.Join(other, "independent.txt"), []byte("upstream-only change\n"), 0600))
		f.git(other, "add", "independent.txt")
		f.commit(other, "Concurrent upstream work")
		f.git(other, "push", "-q", "origin", "main")
		tips[alias] = f.git(other, "rev-parse", "HEAD")
	}
	return tips
}
func (f *fixture) assertCheckout(member workflow.Member, commits map[string]string) {
	f.t.Helper()
	for alias, want := range commits {
		dir := f.checkoutDirectory(member, alias)
		if got := f.git(dir, "rev-parse", "HEAD"); got != want {
			f.t.Fatalf("%s %s HEAD=%s want %s", member.Role, alias, got, want)
		}
		if dirty := f.git(dir, "status", "--porcelain"); dirty != "" {
			f.t.Fatalf("%s %s checkout dirty: %s", member.Role, alias, dirty)
		}
	}
}
func (f *fixture) result(id, role string) string {
	f.t.Helper()
	var result string
	f.until(role+" result", func() bool {
		for _, m := range f.graph(id).Members {
			if m.Role == role && m.ResultID != "" {
				result = m.ResultID
				return true
			}
		}
		return false
	})
	return result
}
func success(name, content string, references ...string) map[string]any {
	return map[string]any{"outcome": "success", "complete_task": false, "outputs": []map[string]string{{"name": name, "kind": "text", "content": content}}, "references": references}
}

// TestDurableHTTPJourneyPauseBeforeFirstWorker proves that a task paused after
// admission but before its first Activity needs no nonexistent Git checkout or
// replacement session to resume.
func TestDurableHTTPJourneyPauseBeforeFirstWorker(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.workers.Stop()
	f.workers = nil
	receipt := decode[durable.Receipt](t, f.taskRequest(http.MethodPost, "", "early-submit", f.repositorySubmission(), http.StatusAccepted))
	id := receipt.TaskID
	// Server admission and exact retry work with no workers. Run only the workflow
	// poller to accept a validated pause while provider Activities remain stopped.
	replay := decode[durable.Receipt](t, f.taskRequest(http.MethodPost, "", "early-submit", f.repositorySubmission(), http.StatusAccepted))
	if replay != receipt {
		t.Fatal("offline admission retry changed receipt")
	}
	control := temporalworker.New(f.temporal, f.workerOptions.TaskQueue, temporalworker.Options{LocalActivityWorkerOnly: true, DeploymentOptions: temporalworker.DeploymentOptions{UseVersioning: true, Version: temporalworker.WorkerDeploymentVersion{DeploymentName: f.workerOptions.Deployment, BuildID: f.workerOptions.BuildID}, DefaultVersioningBehavior: temporalworkflow.VersioningBehaviorPinned}})
	temporalexec.Register(control, nil, true, false)
	must(t, control.Start())
	t.Cleanup(control.Stop)
	originalExecution := f.graph(id).Members[0].ExecutionID
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "early-pause", durable.CommandInput{Kind: "pause"}, http.StatusAccepted)
	control.Stop()
	f.restart()
	f.until("pause before first execution applied", func() bool { return f.commandState(id, "early-pause") == durable.Applied })
	if f.stats().Creates != 0 {
		t.Fatal("pausing before the worker started created a native session")
	}
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "early-resume", durable.CommandInput{Kind: "resume"}, http.StatusAccepted)
	coordinator := f.running(id, "coordinator")
	if coordinator.Attempt != 1 || coordinator.ExecutionID != originalExecution {
		t.Fatalf("unstarted work incorrectly spent a replacement attempt: %+v", coordinator)
	}
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "early-cancel", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("early-pause task cancelled with confirmed cleanup", func() bool {
		return f.commandState(id, "early-cancel") == durable.Applied && f.status(id).State == durable.Cancelled && f.stats().Creates == f.stats().Deletes
	})
	report, err := json.MarshalIndent(map[string]any{"scope": "real Temporal and encrypted artifacts, public HTTP API, scripted provider", "task": f.status(id), "attempt_preserved": true, "stats": f.stats()}, "", "  ")
	must(t, err)
	must(t, os.WriteFile(filepath.Join(f.evidence, "durable-unstarted-pause.json"), report, 0600))
}

func repositoryAliases() []string {
	return []string{"calculator", "formatter"}
}

func (f *fixture) repairAndPush(member workflow.Member) map[string]task.RepositoryCommit {
	f.t.Helper()
	for _, alias := range repositoryAliases() {
		dir := f.checkoutDirectory(member, alias)
		must(f.t, os.WriteFile(filepath.Join(dir, "calc.sh"), []byte("left=$1; right=$2; echo $((left + right))\n"), 0600))
		f.git(dir, "add", "calc.sh")
		f.commit(dir, "Repair arithmetic in "+alias)
	}
	f.runArithmeticTests(member)
	commits := make(map[string]task.RepositoryCommit, len(f.baseCommits))
	for _, alias := range repositoryAliases() {
		dir := f.checkoutDirectory(member, alias)
		ref := f.git(dir, "symbolic-ref", "HEAD")
		f.git(dir, "push", "origin", "HEAD:"+ref)
		commits[alias] = task.RepositoryCommit{Ref: ref, Commit: f.git(dir, "rev-parse", "HEAD")}
	}
	return commits
}

func (f *fixture) runArithmeticTests(member workflow.Member) {
	f.t.Helper()
	for _, alias := range repositoryAliases() {
		cmd := exec.CommandContext(f.ctx, "/bin/sh", "test_calc.sh")
		cmd.Dir = f.checkoutDirectory(member, alias)
		if out, err := cmd.CombinedOutput(); err != nil {
			f.t.Fatalf("%s failed the test in %s: %v %s", member.Role, alias, err, out)
		}
	}
}

func commitIDs(repositories map[string]task.RepositoryCommit) map[string]string {
	commits := make(map[string]string, len(repositories))
	for alias, revision := range repositories {
		commits[alias] = revision.Commit
	}
	return commits
}

func (f *fixture) checkout(member workflow.Member, repositories map[string]task.RepositoryCommit) {
	f.t.Helper()
	for alias, revision := range repositories {
		dir := f.checkoutDirectory(member, alias)
		f.git(dir, "fetch", "origin", revision.Ref)
		f.git(dir, "switch", "--detach", revision.Commit)
	}
	f.assertCheckout(member, commitIDs(repositories))
}

func (f *fixture) assertRemote(repositories map[string]task.RepositoryCommit, upstream map[string]string) {
	f.t.Helper()
	for alias, revision := range repositories {
		remote := f.repositoryPaths[alias]
		if got := f.git(remote, "rev-parse", revision.Ref); got != revision.Commit {
			f.t.Fatalf("remote %s task ref = %s want %s", alias, got, revision.Commit)
		}
		if got := f.git(remote, "rev-parse", "refs/heads/main"); got != upstream[alias] {
			f.t.Fatalf("task push changed %s main: %s want %s", alias, got, upstream[alias])
		}
	}
}
