//go:build integration

package operationaljourney_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

func (j *journey) verifyRepositoryReview(plans formal.Schedules, index int) {
	j.t.Helper()
	id, receipt := j.submitWorkflow(fmt.Sprintf("direct-git-review-%d", index), "operational-reviewed")
	author := j.running(id, 1)
	j.verifySandbox(author)
	j.plan(author)

	if origin := j.git(author, "remote", "get-url", "origin"); origin != fixtureGit+"calculator.git" {
		j.t.Fatal("calculator origin is not the credential-free fixture URL")
	}
	j.kube("exec", author.SandboxName, "-c", "worker", "--", "test", "!", "-e", "/workspace/repos/formatter")
	authorPod := j.kube("get", "pod", author.SandboxName, "-o", "json")
	if strings.Contains(authorPod, "fixture-git-formatter") {
		j.t.Fatal("unselected formatter Secret is referenced by the author Pod")
	}
	raw, err := j.runKube("exec", author.SandboxName, "-c", "worker", "--", "env", "GIT_TERMINAL_PROMPT=0",
		"git", "-C", fixtureRepo, "ls-remote", fixtureGit+"formatter.git")
	denied := strings.Contains(string(raw), "could not read Username") || strings.Contains(string(raw), "Authentication failed")
	if err == nil || !denied {
		j.t.Fatal("author obtained access to the unselected formatter remote")
	}

	baseline := j.gitHead(author)
	commit := j.pushRepair(author, true /* loseReply */)
	unreachable := task.RepositoryCommit{Ref: commit.Ref, Commit: strings.Repeat("0", 40)}
	j.inject(author, "unreachable-result", "workflow_result", resultArgs("answer", "Unreachable commit.", false, unreachable))
	j.checkReply(author, "unreachable-result", true)
	j.inject(author, "author-result", "workflow_result", resultArgs("answer", "The pushed repair is ready for review.", false, commit))
	candidate := j.resultID(author, "author-result")
	j.inject(author, "delegate-verification", "workflow_delegate", map[string]any{
		"role": "reviewer", "work_key": "verification", "repositories": []string{"calculator", "formatter"},
		"text": "Fetch the author commit and independently run the arithmetic test.",
	})
	j.reply(author, "delegate-verification")
	reviewer := j.runningRole(id, "reviewer", 1)
	j.verifySandbox(reviewer)
	if reviewer.SandboxName == author.SandboxName || j.gitHead(reviewer) == commit.Commit {
		j.t.Fatal("reviewer already shared the author's checkout")
	}
	reviewArgs := map[string]any{
		"result_id": candidate, "approved": true, "findings": "I replicated the arithmetic test in the reviewer sandbox.",
		"test_report": "fixture arithmetic passed",
	}
	j.inject(reviewer, "wrong-review-head", "workflow_review", reviewArgs)
	j.checkReply(reviewer, "wrong-review-head", true)
	j.git(reviewer, "fetch", "origin", commit.Ref)
	j.git(reviewer, "switch", "--detach", commit.Commit)
	j.checkArithmetic(reviewer)

	formatter := []string{"exec", reviewer.SandboxName, "-c", "worker", "--", "git", "-C", "/workspace/repos/formatter"}
	j.kube(append(append([]string{}, formatter...), "ls-remote", "--refs", "origin", "refs/heads/main")...)
	raw, err = j.runKube(append(formatter, "push", "origin", "HEAD:refs/heads/formatter-forbidden")...)
	if err == nil || !strings.Contains(string(raw), "403") {
		j.t.Fatal("formatter Git server did not deny a push with the read-only credential")
	}

	var review durable.Review
	var result []byte
	var newer task.RepositoryCommit
	var reviewerResult string
	before := j.stats()
	plans.Run(j.t, j.evidence, "review", index, func(action string) formal.Observation {
		outcome := ""
		switch action {
		case "advance":
			// Move the real remote while the reviewer is pinned to the original SHA.
			j.git(author, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "unreviewed follow-up")
			j.git(author, "push", "origin", "HEAD:"+commit.Ref)
			newer = task.RepositoryCommit{Ref: commit.Ref, Commit: j.gitHead(author)}
			if newer.Commit != commit.Commit && j.git(author, "ls-remote", "--refs", "origin", commit.Ref) == newer.Commit+"\t"+commit.Ref {
				outcome = "new-head"
			}
		case "approve":
			j.inject(reviewer, "review-commit", "workflow_review", reviewArgs)
			review = decode[durable.Review](j.t, []byte(j.reply(reviewer, "review-commit").Content))
			if review.Approved && review.ResultID == candidate && j.gitHead(reviewer) == commit.Commit {
				outcome = "original-approved"
			}
		case "submit-new":
			j.inject(reviewer, "review-result", "workflow_result", resultArgs("review", "The arithmetic test passed independently.", false, task.RepositoryCommit{}, candidate))
			reviewerResult = j.resultID(reviewer, "review-result")
			j.waitCleanup(reviewer)
			wrongFinal := task.RepositoryCommit{Ref: commit.Ref, Commit: baseline}
			j.inject(author, "unreviewed-final", "workflow_result", resultArgs("answer", "Deliver the baseline instead.", true, wrongFinal, candidate, reviewerResult))
			j.checkReply(author, "unreviewed-final", true)
			j.inject(author, "new-head-final", "workflow_result", resultArgs("answer", "Deliver the newer commit.", true, newer, candidate, reviewerResult))
			if j.checkReply(author, "new-head-final", true).IsError && j.task(id).State != "completed" {
				outcome = "rejected"
			}
		case "submit-original":
			result = j.finish(id, author, commit, candidate, reviewerResult)
			j.waitCleanup(author)
			if decode[workflow.Result](j.t, result).Repositories["calculator"] == commit {
				outcome = "original-delivered"
			}
		default:
			j.t.Fatalf("unsupported review step %q", action)
		}
		now := j.stats()
		return formal.Observation{Result: outcome, Creates: now.Creates - before.Creates, Deletes: now.Deletes - before.Deletes}
	})

	j.checkGitSecretRedaction(receipt, result, []byte(authorPod), []byte(j.kube("logs", "deployment/mao-v1", "-c", "orchestrator")))
	for _, suffix := range []string{"", "/audit", "/results", "/commands"} {
		j.checkGitSecretRedaction(j.request(j.api, http.MethodGet, j.path("/"+id+suffix), "", nil, http.StatusOK))
	}
	filename := "direct-git-review.json"
	if index > 0 {
		filename = fmt.Sprintf("direct-git-review-%d.json", index)
	}
	j.save(filename, map[string]any{
		"unreviewed_new_head": newer,
		"commit":              commit, "review": review, "result": json.RawMessage(result),
		"lost_push_reply_resolved_by_git_ls_remote": true, "read_only_push_denied": true,
		"unselected_checkout_and_credential_absent": true, "wrong_review_head_rejected": true,
		"unreachable_result_rejected": true, "unreviewed_reachable_commit_rejected": true,
	})
}

func (j *journey) resultID(m workflow.Member, callID string) string {
	j.t.Helper()
	result := decode[struct {
		ID string `json:"result_id"`
	}](j.t, []byte(j.reply(m, callID).Content))
	if result.ID == "" {
		j.t.Fatalf("%s did not save its result", callID)
	}
	return result.ID
}

func (j *journey) checkGitSecretRedaction(outputs ...[]byte) {
	j.t.Helper()
	for _, output := range outputs {
		for _, token := range []string{"fixture-git-calculator-write", "fixture-git-formatter-read"} {
			if bytes.Contains(output, []byte(token)) || bytes.Contains(output, []byte(base64.StdEncoding.EncodeToString([]byte(token)))) {
				j.t.Fatal("Git credential value leaked in public evidence or Pod metadata")
			}
		}
	}
}
