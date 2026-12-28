package coordination

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type evidenceGraph struct {
	preparationGraph
	results map[string]workflow.Result
}

func (s evidenceGraph) Result(_ context.Context, namespace, id, resultID string) (workflow.Result, error) {
	result, found := s.results[resultID]
	if !found || namespace != s.record.Namespace || id != s.record.ID {
		return workflow.Result{}, task.ErrNotFound
	}
	return result, nil
}

type remoteEvidence map[task.RepositoryCommit]bool

func (remote remoteEvidence) VerifyCommit(_ context.Context, _ string, repository task.RepositorySnapshot, candidate task.RepositoryCommit) error {
	if repository.URL != "origin-url" || !remote[candidate] {
		return task.ErrNotFound
	}
	return nil
}

type reviewedWorkspace struct {
	Workspace
	commit string
	dirty  bool
}

func (w reviewedWorkspace) CurrentCommit(context.Context, task.Record, string) (string, error) {
	if w.dirty {
		return "", task.ErrConflict
	}
	return w.commit, nil
}

func repoEvidenceFixture(t *testing.T) (*Tools, workflow.Record, *preparationRecords, task.RepositoryCommit) {
	t.Helper()
	deadline := time.Now().Add(time.Hour)
	base := strings.Repeat("a", 40)
	candidate := task.RepositoryCommit{Commit: strings.Repeat("b", 40), Ref: "refs/heads/tasks/team/author"}
	author := workflow.Member{ID: "author", Role: "developer", ExecutionID: "author-execution", Attempt: 1}
	reviewer := workflow.Member{ID: "auditor", Role: "tester", ExecutionID: "review-execution", Attempt: 1}
	reviewer.Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {BaseCommit: base, Branch: "tasks/team/auditor", Access: task.RepositoryWrite}}
	coordinator := workflow.Member{ID: "lead", Role: "coordinator", ExecutionID: "lead-execution", Attempt: 1}
	graph := workflow.Record{
		ID: "team", Namespace: "ns", Deadline: deadline,
		Workflow:     task.Workflow{Policy: &task.Policy{RequireIndependentReview: true}},
		Repositories: map[string]task.RepositorySnapshot{"app": {URL: "origin-url", Revision: base}},
		Members:      []workflow.Member{author, reviewer, coordinator},
		Results:      []workflow.ResultRef{{ID: "saved-result", MemberID: author.ID, Role: author.Role, Outcome: "success"}},
	}
	result := workflow.Result{ID: "saved-result", MemberID: author.ID, Outcome: "success",
		Repositories: map[string]task.RepositoryCommit{"app": candidate}}
	records := &preparationRecords{record: durable.Task{
		ID: "team", Namespace: "ns", Backend: durable.Backend, DesiredState: durable.Running, State: durable.Running,
		Deadline: deadline,
	}}
	service, err := durable.NewService(records)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range graph.Members {
		if err := service.RegisterWork(t.Context(), "ns", "team", m.ID, m.Role, m.ExecutionID, m.Attempt); err != nil {
			t.Fatal(err)
		}
	}
	executions := preparationExecution{record: task.Record{
		ID: reviewer.ExecutionID, Namespace: "ns", ParentID: "team", WorkItemID: reviewer.ID, Attempt: reviewer.Attempt, Workflow: reviewer.Workflow,
	}}
	tools := &Tools{
		Records: service, Graphs: evidenceGraph{preparationGraph: preparationGraph{record: graph}, results: map[string]workflow.Result{result.ID: result}}, Executions: executions,
		Workspace: reviewedWorkspace{commit: candidate.Commit}, Repositories: remoteEvidence{candidate: true},
	}
	return tools, graph, records, candidate
}

func TestReviewAndFinalDeliveryRequireTheSameCommits(t *testing.T) {
	tools, r, records, candidate := repoEvidenceFixture(t)
	coordinator := r.Members[2]
	delivery := map[string]task.RepositoryCommit{"app": candidate}
	references := []string{"saved-result"}
	ctx := t.Context()
	if err := tools.VerifyResult(ctx, r, coordinator, delivery, references, true); err == nil {
		t.Fatal("delivery succeeded before independent approval")
	}
	call := task.ToolCall{Name: "workflow_review", Arguments: `{"result_id":"saved-result","approved":true,"findings":"Reviewed the actual changes","test_report":"go test passed"}`}
	if _, err := tools.HandleTool(ctx, r.Namespace, r.ID, "author", 1, "self-review", call); err == nil {
		t.Fatal("author reviewed their own result")
	}
	tools.Workspace = reviewedWorkspace{commit: strings.Repeat("c", 40)}
	if _, err := tools.HandleTool(ctx, r.Namespace, r.ID, "auditor", 1, "wrong-head", call); err == nil {
		t.Fatal("reviewer approved a different checkout")
	}
	tools.Workspace = reviewedWorkspace{commit: candidate.Commit, dirty: true}
	if _, err := tools.HandleTool(ctx, r.Namespace, r.ID, "auditor", 1, "dirty", call); err == nil {
		t.Fatal("reviewer approved a dirty checkout")
	}
	tools.Workspace = reviewedWorkspace{commit: candidate.Commit}
	if _, err := tools.HandleTool(ctx, r.Namespace, r.ID, "auditor", 1, "clean", call); err != nil {
		t.Fatal(err)
	}
	if len(records.record.Reviews) != 1 || records.record.Reviews[0].TestReportSource != "agent_reported" {
		t.Fatal("review lost test report provenance")
	}
	if err := tools.VerifyResult(ctx, r, coordinator, delivery, references, true); err != nil {
		t.Fatal(err)
	}
	if err := tools.VerifyResult(ctx, r, coordinator, nil, references, true); err == nil {
		t.Fatal("referencing change evidence allowed a final result to omit its repository")
	}
	changed := task.RepositoryCommit{Commit: strings.Repeat("c", 40), Ref: candidate.Ref}
	tools.Repositories.(remoteEvidence)[changed] = true
	coordinator.Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {}}
	if err := tools.VerifyResult(ctx, r, coordinator, map[string]task.RepositoryCommit{"app": changed}, references, true); err == nil {
		t.Fatal("approval was reused for a different pushed commit")
	}
	delivery["app"] = task.RepositoryCommit{Commit: candidate.Commit, Ref: "refs/heads/unreachable"}
	if err := tools.VerifyResult(ctx, r, coordinator, delivery, references, true); err == nil {
		t.Fatal("approval bypassed readback from the submitted ref")
	}
}

func TestFallbackRepositoryEvidence(t *testing.T) {
	tools, r, _, candidate := repoEvidenceFixture(t)
	ctx := t.Context()
	submitter := r.Members[2]
	submitter.Checkpoint = &workflow.Checkpoint{}
	submitter.Workflow.Fallback = &task.Fallback{
		Allow: []string{"Results", "Workspace"}, ResultNames: []string{"summary"},
	}
	commits := map[string]task.RepositoryCommit{"app": candidate}
	references := []string{"saved-result"}
	if err := tools.VerifyResult(ctx, r, submitter, commits, references, false); err == nil {
		t.Error("named output grant allowed matching a commit outside the checkout")
	}
	submitter.Workflow.Repositories = r.Members[1].Workflow.Repositories
	if err := tools.VerifyResult(ctx, r, submitter, commits, references, false); err != nil {
		t.Fatalf("ordinary submission using a selected checkout and permitted result ID: %v", err)
	}
	review := task.ToolCall{Name: "workflow_review", Arguments: `{"result_id":"saved-result","approved":true,"findings":"Reviewed the changes","test_report":"go test passed"}`}
	if _, err := tools.HandleTool(ctx, r.Namespace, r.ID, "auditor", 1, "approved", review); err != nil {
		t.Fatal(err)
	}
	if err := tools.VerifyResult(ctx, r, submitter, commits, references, true); err == nil {
		t.Error("named output grant allowed resolving the full saved result for review")
	}
	if err := tools.VerifyResult(ctx, r, submitter, commits, nil, true); err == nil {
		t.Error("omitting references allowed reading prior approval evidence")
	}
	submitter.Workflow.Fallback.ResultNames = nil
	submitter.Workflow.Repositories = nil
	if err := tools.VerifyResult(ctx, r, submitter, commits, references, true); err != nil {
		t.Fatalf("full results and workspace grants failed to deliver reviewed commits: %v", err)
	}
	submitter.Workflow.Fallback.Allow = []string{"Workspace"}
	if err := tools.VerifyResult(ctx, r, submitter, commits, references, false); err == nil {
		t.Error("workspace grant alone permitted reading a saved commit")
	}
	submitter.Workflow.Fallback.Allow = []string{"Results"}
	if err := tools.VerifyResult(ctx, r, submitter, commits, references, false); err == nil {
		t.Error("results grant alone permitted verifying a saved commit against Git")
	}
}

func TestPauseChecksOrdinaryBranchAndReviewedResultRefs(t *testing.T) {
	tools, r, _, _ := repoEvidenceFixture(t)
	m := r.Members[1]
	ctx := t.Context()
	if err := tools.PrepareCleanup(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatalf("checked-out worker result is recoverable: %v", err)
	}
	changed := task.RepositoryCommit{Ref: "refs/heads/" + m.Workflow.Repositories["app"].Branch, Commit: strings.Repeat("d", 40)}
	tools.Workspace = reviewedWorkspace{commit: changed.Commit}
	if err := tools.PrepareCleanup(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID); err == nil {
		t.Fatal("pause accepted an unpushed commit")
	}
	// The agent’s push reply can be lost. Remote readback is sufficient.
	tools.Repositories.(remoteEvidence)[changed] = true
	if err := tools.PrepareCleanup(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatalf("pause rejected an ordinary pushed branch: %v", err)
	}
}

func TestFinalDeliveryRequiresSingleApprovalOfCombinedCommitSet(t *testing.T) {
	tools, r, records, app := repoEvidenceFixture(t)
	coordinator := r.Members[2]
	docs := task.RepositoryCommit{Commit: strings.Repeat("c", 40), Ref: "refs/heads/tasks/team/docs"}
	r.Repositories["docs"] = r.Repositories["app"]
	remote := tools.Repositories.(remoteEvidence)
	remote[docs] = true
	graph := tools.Graphs.(evidenceGraph)
	graph.results["docs-result"] = workflow.Result{
		ID: "docs-result", MemberID: "author", Outcome: "success",
		Repositories: map[string]task.RepositoryCommit{"docs": docs},
	}
	records.record.Reviews = []durable.Review{
		{ResultID: "saved-result", AuthorMemberID: "author", MemberID: "auditor", Approved: true},
		{ResultID: "docs-result", AuthorMemberID: "author", MemberID: "auditor", Approved: true},
	}
	delivery := map[string]task.RepositoryCommit{"app": app, "docs": docs}
	references := []string{"saved-result", "docs-result"}
	if err := tools.VerifyResult(t.Context(), r, coordinator, delivery, references, true); err == nil {
		t.Fatal("separate approvals were treated as review of the combined delivery")
	}

	graph.results["combined-draft"] = workflow.Result{
		ID: "combined-draft", MemberID: coordinator.ID, Outcome: "success", Repositories: delivery,
	}
	records.record.Reviews = append(records.record.Reviews, durable.Review{
		ResultID: "combined-draft", AuthorMemberID: coordinator.ID, MemberID: "auditor", Approved: true,
	})
	if err := tools.VerifyResult(t.Context(), r, coordinator, delivery, append(references, "combined-draft"), true); err != nil {
		t.Fatalf("approval of the exact combined draft did not authorize delivery: %v", err)
	}
}
