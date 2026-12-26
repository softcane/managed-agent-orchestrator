//go:build integration

package operationaljourney_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
	corev1 "k8s.io/api/core/v1"
)

func (j *journey) verifyClaudeWork() {
	j.t.Helper()
	id, receipt := j.submitWorkflow("anthropic-work-secret", "operational-claude")
	member := j.running(id, 1)
	podUID := j.verifySandbox(member)
	workSecret := sim.ClaudeWorkSecret(member.SessionID)
	secretUID := j.verifyWorkSecret(member, workSecret)
	j.request(j.simulator, http.MethodPost, "/fixture/claude-connected", "", map[string]string{
		"session": member.SessionID,
	}, http.StatusNoContent)
	j.plan(member)
	commit := j.pushRepair(member, false)
	standbyID, _ := j.submitWorkflow("standby-task", "operational-claude")
	standby := j.running(standbyID, 1)
	j.verifySandbox(standby)
	if standby.SessionID == member.SessionID || standby.RuntimeEnvironmentID != sim.ClaudeEnvironment+"_standby" || member.RuntimeEnvironmentID != sim.ClaudeEnvironment {
		j.t.Fatal("pooled tasks did not acquire distinct native environments")
	}
	j.kube("exec", standby.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec", `test "$ANTHROPIC_ENVIRONMENT_ID" = fixture_self_hosted_standby && test "$ANTHROPIC_ENVIRONMENT_KEY" = fixture-standby-key`)
	j.request(j.simulator, http.MethodPost, "/fixture/claude-connected", "", map[string]string{"session": standby.SessionID}, http.StatusNoContent)
	before := j.stats()
	j.checkWorkSecretRedaction(id, workSecret)
	beforeRestart, afterRestart := j.restart("v1")
	restarted := j.running(id, 1)
	if restarted.SessionID != member.SessionID || restarted.ExecutionID != member.ExecutionID ||
		j.verifySandbox(restarted) != podUID || j.verifyWorkSecret(restarted, workSecret) != secretUID ||
		j.stats().Creates != before.Creates {
		j.t.Fatal("orchestrator restart changed the live Anthropic execution or created another session")
	}
	resumed := j.running(standbyID, 1)
	if resumed.SessionID != standby.SessionID || resumed.RuntimeEnvironmentID != standby.RuntimeEnvironmentID {
		j.t.Fatal("restart changed standby selection")
	}
	j.plan(resumed)
	j.command(standbyID, "cancel-standby", durable.CommandInput{Kind: "cancel"})
	j.waitCleanup(resumed)
	if j.stats().Deletes != before.Deletes+1 {
		j.t.Fatal("standby cancellation affected another session")
	}
	j.save("environment-pool.json", map[string]any{"independent_sessions": true, "standby_credential_checked": true, "restart_preserved_selection": true, "standby_cleaned": true})
	_, replay := j.submitWorkflow("anthropic-work-secret", "operational-claude")
	if !bytes.Equal(receipt, replay) {
		j.t.Fatal("Anthropic task receipt changed across restart")
	}
	result := j.finish(id, restarted, commit)
	j.waitCleanup(restarted)
	if remaining := j.kube("get", "secret/"+member.SandboxName+"-work", "--ignore-not-found", "-o", "name"); remaining != "" {
		j.t.Fatal("Anthropic task-owned claim Secret still exists after cleanup")
	}
	work := decode[struct {
		State string `json:"state"`
	}](j.t, j.request(j.simulator, http.MethodPost, "/fixture/claude-work-status", "",
		map[string]string{"session": member.SessionID}, http.StatusOK))
	if work.State != "stopped" {
		j.t.Fatalf("simulated Anthropic work is %q after cleanup", work.State)
	}
	j.checkWorkSecretRedaction(id, workSecret)
	j.save("anthropic-workspace-commit.json", commit)
	j.save("anthropic-result.json", json.RawMessage(result))
	j.save("anthropic-claim-summary.json", map[string]any{
		"task_id": id, "session_id": member.SessionID, "work_id": "work_" + member.SessionID,
		"work_secret_uid": secretUID, "work_secret_matched": true, "work_secret_deleted": true,
		"work_stopped": true, "sandbox_pod_uid": podUID, "public_status_and_service_logs_redacted": true,
		"orchestrator_pod_before_restart": beforeRestart, "orchestrator_pod_after_restart": afterRestart,
	})
}

func (j *journey) verifyWorkSecret(member workflow.Member, expected string) string {
	j.t.Helper()
	name := member.SandboxName + "-work"
	raw, err := j.runKube("get", "secret", name, "-o", "json")
	if err != nil {
		j.t.Fatal("could not read the owned Anthropic work Secret")
	}
	var secret corev1.Secret
	if json.Unmarshal(raw, &secret) != nil || secret.Type != corev1.SecretTypeOpaque ||
		secret.Immutable == nil || !*secret.Immutable || secret.UID == "" ||
		len(secret.Data) != 1 || !bytes.Equal(secret.Data["key"], []byte(expected)) {
		j.t.Fatal("work Secret does not contain exactly the immutable claimed credential")
	}
	label := "orchestration.softcane.io/task"
	owner := j.kube("get", "pod", member.SandboxName, "-o", `jsonpath={.metadata.labels.orchestration\.softcane\.io/task}`)
	if owner == "" || owner != secret.Labels[label] {
		j.t.Fatal("work Secret and sandbox Pod do not share task ownership")
	}
	hash, err := j.runKube("exec", member.SandboxName, "-c", "worker", "--", "/bin/sh", "-c",
		`printf %s "$ANTHROPIC_WORK_SECRET" | sha256sum | cut -d ' ' -f 1`)
	if err != nil || strings.TrimSpace(string(hash)) != fmt.Sprintf("%x", sha256.Sum256([]byte(expected))) {
		j.t.Fatal("gated connector did not receive the claimed credential")
	}
	return string(secret.UID)
}

func (j *journey) checkWorkSecretRedaction(taskID, secret string) {
	j.t.Helper()
	encoded := base64.StdEncoding.EncodeToString([]byte(secret))
	containsSecret := func(raw []byte) bool {
		return bytes.Contains(raw, []byte(sim.ClaudeWorkSecret(""))) || bytes.Contains(raw, []byte(encoded))
	}
	for _, suffix := range []string{"", "/audit", "/results", "/commands"} {
		raw := j.request(j.api, http.MethodGet, j.path("/"+taskID+suffix), "", nil, http.StatusOK)
		if containsSecret(raw) {
			j.t.Fatalf("Anthropic work credential leaked through task API suffix %q", suffix)
		}
	}
	log, err := j.runKube("logs", "deployment/mao-v1", "-c", "orchestrator")
	if err != nil {
		j.t.Fatal("could not inspect deployment logs for Anthropic work credential leaks")
	}
	if containsSecret(log) {
		j.t.Fatal("Anthropic work credential leaked through deployment logs")
	}
}

func (j *journey) restart(build string) (string, string) {
	j.t.Helper()
	selector := "orchestration.softcane.io/build=" + build
	before := j.kube("get", "pod", "-l", selector, "-o", "jsonpath={.items[0].metadata.uid}")
	j.kube("scale", "deployment/mao-"+build, "--replicas=0")
	j.until("initial "+build+" Pod exited before replacement", func() bool {
		return j.kube("get", "pods", "-l", selector, "-o", "name") == ""
	})
	j.kube("scale", "deployment/mao-"+build, "--replicas=1")
	j.kube("rollout", "status", "deployment/mao-"+build, "--timeout=150s")
	after := j.kube("get", "pod", "-l", selector, "-o", "jsonpath={.items[0].metadata.uid}")
	if before == "" || after == "" || before == after {
		j.t.Fatalf("orchestrator %s Pod identity did not change after restart", build)
	}
	j.api = j.forwardHTTP()
	j.request(j.api, http.MethodGet, "/readyz", "", nil, http.StatusOK)
	return before, after
}
