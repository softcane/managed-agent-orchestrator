//go:build integration

package operationaljourney_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

// Exercise the published request and catalog with the journey's local HTTPS remote.
func (j *journey) verifyFirstTask() {
	j.t.Helper()
	raw, err := os.ReadFile("../../config/first-task/task.json")
	must(j.t, err)
	raw = bytes.ReplaceAll(raw, []byte("https://github.com/OWNER/REPOSITORY.git"), []byte(fixtureGit+"calculator.git"))
	submit := func() []byte {
		return j.request(j.api, http.MethodPost, j.path(""), "readme-first-task", json.RawMessage(raw), http.StatusAccepted)
	}
	receipt := submit()
	if !bytes.Equal(receipt, submit()) {
		j.t.Fatal("replaying the README request changed its receipt")
	}
	id := decode[durable.Receipt](j.t, receipt).TaskID
	m := j.running(id, 1)
	j.until("first-task checkout prepared", func() bool {
		_, err := j.runKube("exec", m.SandboxName, "-c", "worker", "--", "sh", "-ec",
			`test -f "/tmp/native-started-$MAO_POD_UID" && test -f /workspace/repos/project/README.md`)
		return err == nil
	})
	j.inject(m, "first-plan", "workflow_plan", map[string]any{
		"text": "Document the existing calculator check.", "work_item_ids": []string{m.ID},
		"objections": []string{}, "abandoned": []string{},
	})
	j.reply(m, "first-plan")
	// The simulator supplies the agent's edit. Git, the workspace and API are real.
	head := j.kube("exec", m.SandboxName, "-c", "worker", "--", "sh", "-ec", `
cd /workspace/repos/project
test -f check.sh
printf '%s\n' 'Calculator verifies an answer with sh check.sh, defined in check.sh.' > FIRST_TASK.md
git add FIRST_TASK.md
git commit -qm 'Document the local check'
git push -q origin HEAD
git ls-remote --refs origin "$(git symbolic-ref HEAD)"`)
	sha, ref, ok := strings.Cut(head, "\t")
	if !ok || !task.IsGitCommit(sha) || !strings.HasPrefix(ref, "refs/heads/tasks/"+id+"/") {
		j.t.Fatal("expected a pushed first-task commit on its own branch")
	}
	commit := task.RepositoryCommit{Ref: ref, Commit: sha}
	j.inject(m, "first-result", "workflow_result", map[string]any{
		"complete_task": true, "outcome": "success", "repositories": map[string]task.RepositoryCommit{"project": commit},
		"outputs": []map[string]string{{"name": "answer", "kind": "text", "content": "Added FIRST_TASK.md."}},
	})
	j.reply(m, "first-result")
	j.until("first-task completed", func() bool {
		v, ok := j.observe(id)
		return ok && v.State == "completed"
	})
	saved := j.result(id)
	result := decode[workflow.Result](j.t, saved)
	if result.Repositories["project"] != commit || !result.CompleteTask || result.Outcome != "success" {
		j.t.Fatal("saved first-task result does not match the remote branch")
	}
	j.waitCleanup(m)
	j.save("first-task.json", json.RawMessage(saved))
}
