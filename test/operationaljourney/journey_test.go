//go:build integration

package operationaljourney_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

type journey struct {
	t         *testing.T
	ctx       context.Context
	http      *http.Client
	temporal  client.Client
	namespace string
	context   string
	evidence  string
	api       string
	simulator string
}

type taskView struct {
	durable.Task
	TemporalWorkflowID string `json:"temporal_workflow_id"`
	Graph              struct {
		LatestResultID string            `json:"latest_result_id"`
		Members        []workflow.Member `json:"members"`
		Deliveries     []struct {
			SupersededBy string `json:"superseded_by"`
			Confirmed    bool   `json:"confirmed"`
		} `json:"deliveries"`
	} `json:"graph"`
}

func TestOperationalJourney(t *testing.T) {
	j := newJourney(t)
	j.request(j.api, http.MethodGet, "/healthz", "", nil, http.StatusOK)
	j.request(j.api, http.MethodGet, "/readyz", "", nil, http.StatusOK)
	j.verifyBinaryBuild("v1")
	oldID, receipt := j.submit("before-upgrade")
	j.save("submitted-v1.json", json.RawMessage(receipt))
	old := j.running(oldID, 1)
	oldPodUID := j.verifySandbox(old)
	j.verifyNetwork(old)
	j.waitBuild(oldID, "v1")
	j.plan(old)
	oldCommit := j.pushRepair(old, false)
	j.save("commit-v1.json", oldCommit)
	j.inject(old, "ask-scope", "workflow_question", map[string]any{
		"text": "May the calculation use the narrower scope?", "work_item_ids": []string{old.ID},
	})
	var question durable.Question
	j.until("question visible through HTTP", func() bool {
		view, ok := j.observe(oldID)
		if !ok || len(view.Questions) != 1 {
			return false
		}
		question = view.Questions[0]
		return question.CommandID == ""
	})
	pending, _ := j.observe(oldID)
	before := j.stats()

	v1UID, newV1UID := j.restart("v1")
	restored := j.task(oldID)
	if restored.TemporalWorkflowID != pending.TemporalWorkflowID || !restored.Deadline.Equal(pending.Deadline) ||
		len(restored.Questions) != 1 || restored.Questions[0].ID != question.ID ||
		restored.Questions[0].CommandID != "" || j.stats().Creates != before.Creates {
		t.Fatal("identity, deadline or pending question was not preserved through Pod restart")
	}
	_, replay := j.submit("before-upgrade")
	if !bytes.Equal(receipt, replay) {
		t.Fatal("submission replay changed the original receipt across restart")
	}

	j.installV2()
	freshID, _ := j.submit("after-upgrade")
	fresh := j.running(freshID, 1)
	j.verifySandbox(fresh)
	j.waitBuild(freshID, "v2")
	j.waitBuild(oldID, "v1")
	j.verifyRetirementGuard()
	j.plan(fresh)
	freshCommit := j.pushRepair(fresh, false)
	j.save("commit-v2.json", freshCommit)
	freshResult := j.finish(freshID, fresh, freshCommit)
	j.save("result-v2.json", json.RawMessage(freshResult))
	j.waitCleanup(fresh)

	answer := durable.CommandInput{Kind: "answer", QuestionID: question.ID, Text: "Use the narrower scope."}
	original := j.command(oldID, "answer", answer)
	if replay := j.command(oldID, "answer", answer); !bytes.Equal(original, replay) {
		t.Fatal("answer receipt changed on exact replay")
	}
	oldAnswer := j.task(oldID).Questions[0]
	if oldAnswer.ID != question.ID || oldAnswer.AnsweredBy != "external" {
		t.Fatalf("durable answer did not correlate with the original question: %+v", oldAnswer)
	}
	j.verifyAppliedAnswerBuild(oldID)
	oldCurrent := j.runningAtLeast(oldID, 1)
	j.verifySandbox(oldCurrent)
	// The fixture injects its first resumed turn after the connector has
	// actually started. The adapter uses that turn as connection evidence.
	j.inject(oldCurrent, "resumed-status", "workflow_status", map[string]any{})
	j.reply(oldCurrent, "resumed-status")
	j.waitAnswerDelivery(oldID, oldCurrent, answer.Text)
	oldResult := j.finish(oldID, oldCurrent, oldCommit)
	j.save("result-v1.json", json.RawMessage(oldResult))
	j.waitBuild(oldID, "v1")
	j.waitCleanup(old, oldCurrent)
	j.retireV1()
	j.until("retired v1 has no Pods", func() bool {
		return j.kube("get", "pod", "-l", "orchestration.softcane.io/build=v1", "-o", "name") == ""
	})

	cancelID, _ := j.submit("pause-resume-cancel")
	prePause := j.running(cancelID, 1)
	prePauseUID := j.verifySandbox(prePause)
	saved := j.pushRepair(prePause, false)
	j.command(cancelID, "pause", durable.CommandInput{Kind: "pause"})
	j.waitCleanup(prePause)
	j.command(cancelID, "resume", durable.CommandInput{Kind: "resume"})
	resumed := j.running(cancelID, 2)
	resumedUID := j.verifySandbox(resumed)
	if prePause.SessionID == resumed.SessionID || prePauseUID == resumedUID {
		t.Fatal("resume reused a paused session or sandbox Pod")
	}
	if got := j.gitHead(resumed); got != saved.Commit {
		t.Fatalf("replacement sandbox recovered commit %s, want %s", got, saved.Commit)
	}
	j.command(cancelID, "cancel", durable.CommandInput{Kind: "cancel"})
	j.waitCleanup(resumed)
	j.until("cancelled task", func() bool {
		view, ok := j.observe(cancelID)
		return ok && view.State == "cancelled"
	})
	j.verifyFirstTask()
	j.verifyRepositoryReview()
	j.verifyClaudeWork()
	j.verifyDedicatedStorage()
	j.verifyMissingConfig()
	j.verifyBadSandboxImage()

	stats := j.stats()
	if stats.Creates == 0 || stats.Creates != stats.Deletes {
		t.Fatalf("provider simulator cleanup incomplete: %+v", stats)
	}

	if left := j.kube("get", "sandboxes,pods,networkpolicies,secrets",
		"-l", "orchestration.softcane.io/task", "-o", "name"); left != "" {
		t.Fatalf("task-owned resources remain after the journey: %s", left)
	}
	j.kube("get", "secret/fixture-connector", "secret/fixture-claude-environment", "sandboxtemplate/operational-workspace", "-o", "name")
	j.save("task-paused-resumed-cancelled.json", j.task(cancelID))
	oldHistory, err := j.temporal.DescribeWorkflow(j.ctx, restored.TemporalWorkflowID, "")
	must(t, err)
	if got := oldHistory.RawResponse.GetWorkflowExecutionInfo().GetStatus(); got != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("old workflow history was not retained after worker retirement: %s", got)
	}
	if read := j.result(oldID); !bytes.Equal(oldResult, read) {
		t.Fatal("v2 could not read the same saved result after v1 was scaled down")
	}

	j.save("summary.json", map[string]any{
		"v1_task": oldID, "v2_task": freshID, "cancelled_task": cancelID, "original_sandbox_pod_uid": oldPodUID,
		"orchestrator_pod_before_restart": v1UID, "orchestrator_pod_after_restart": newV1UID,
		"before_pause_sandbox_pod_uid": prePauseUID, "replacement_sandbox_pod_uid": resumedUID,
		"provider_stats": stats, "replay_identical": true, "result_identical_after_v1_stops": true,
		"old_build": "v1", "new_build": "v2", "egress_control_passed": true,
	})
}

func newJourney(t *testing.T) *journey {
	t.Helper()
	kubeContext := os.Getenv("MAO_OPERATIONAL_CONTEXT")
	if kubeContext == "" {
		t.Skip("run hack/test-operational.sh")
	}
	namespace := os.Getenv("MAO_OPERATIONAL_NAMESPACE")
	if !strings.HasPrefix(kubeContext, "kind-mao-ops-") || namespace != "mao-journey" || os.Getenv("KUBECONFIG") == "" {
		t.Fatal("the operational journey requires its disposable Kind context and private kubeconfig")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	t.Cleanup(cancel)
	cert, err := os.ReadFile(os.Getenv("MAO_OPERATIONAL_CA"))
	must(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		t.Fatal("fixture CA could not be parsed")
	}
	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
			// Close idle tunnels before the fixture server's 30-second timeout.
			IdleConnTimeout: 10 * time.Second,
		},
		Timeout: 10 * time.Second,
	}
	t.Cleanup(httpClient.CloseIdleConnections)
	j := &journey{
		t: t, ctx: ctx, http: httpClient, namespace: namespace,
		context: kubeContext, evidence: os.Getenv("MAO_OPERATIONAL_EVIDENCE"),
	}
	address := j.forward("temporal", "7233")
	t.Setenv("MAO_TEMPORAL_CLI_ADDRESS", address)
	preflight := exec.CommandContext(ctx, "../../hack/preflight.sh", kubeContext, namespace, "standard", "operational-workspace")
	preflight.Env = append(os.Environ(), "MAO_PREFLIGHT_BUILD=v1", "MAO_PREFLIGHT_LOCAL_IMAGES=1")
	output, err := preflight.CombinedOutput()
	must(t, os.WriteFile(filepath.Join(j.evidence, "preflight.log"), output, 0600))
	must(t, err)
	j.temporal, err = client.DialContext(ctx, client.Options{HostPort: address})
	must(t, err)
	t.Cleanup(j.temporal.Close)
	j.api = j.forwardHTTP()
	j.simulator = "https://" + j.forward("mao-simulator", "8443")
	return j
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func decode[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var value T
	must(t, json.Unmarshal(raw, &value))
	return value
}

func (j *journey) save(name string, value any) {
	j.t.Helper()
	raw, err := json.MarshalIndent(value, "", "  ")
	must(j.t, err)
	must(j.t, os.WriteFile(filepath.Join(j.evidence, name), raw, 0600))
}

func (j *journey) exchange(base, method, path, key string, value any) (int, []byte, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(j.ctx, method, base+path, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := j.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	return resp.StatusCode, raw, err
}

func (j *journey) request(base, method, path, key string, value any, want int) []byte {
	j.t.Helper()
	code, raw, err := j.exchange(base, method, path, key, value)
	// kubectl exits on a stream reset even when the simulator Pod is healthy.
	// Reconnect once on a refused dial, before any request could be delivered.
	if base == j.simulator && errors.Is(err, syscall.ECONNREFUSED) {
		j.simulator = "https://" + j.forward("mao-simulator", "8443")
		code, raw, err = j.exchange(j.simulator, method, path, key, value)
	}
	must(j.t, err)
	if code != want {
		j.t.Fatalf("%s %s returned %d, want %d: %s", method, path, code, want, raw)
	}
	return raw
}

func (j *journey) path(suffix string) string {
	return "/v1/namespaces/" + j.namespace + "/tasks" + suffix
}

func (j *journey) submit(key string) (string, []byte) {
	j.t.Helper()
	return j.submitWorkflow(key, "operational")
}

func (j *journey) submitWorkflow(key, template string) (string, []byte) {
	j.t.Helper()
	repos := map[string]task.RepositoryInput{
		"calculator": fixtureRepository("calculator", task.RepositoryWrite),
	}
	if template == "operational-reviewed" {
		repos["formatter"] = fixtureRepository("formatter", task.RepositoryRead)
	}
	input := map[string]any{
		"workflow":     template,
		"goal":         "Correct the arithmetic in the fixture, run its test, and push the exact commit.",
		"repositories": repos,
		"checkout":     []string{"calculator"},
	}
	receipt := j.request(j.api, http.MethodPost, j.path(""), key, input, http.StatusAccepted)
	return decode[durable.Receipt](j.t, receipt).TaskID, receipt
}

func (j *journey) task(id string) taskView {
	j.t.Helper()
	return decode[taskView](j.t, j.request(j.api, http.MethodGet, j.path("/"+id), "", nil, http.StatusOK))
}

func (j *journey) observe(id string) (taskView, bool) {
	code, raw, err := j.exchange(j.api, http.MethodGet, j.path("/"+id), "", nil)
	if err != nil || code != http.StatusOK {
		return taskView{}, false
	}
	return decode[taskView](j.t, raw), true
}

func (j *journey) until(label string, probe func() bool) {
	j.t.Helper()
	timeout := time.NewTimer(100 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		if probe() {
			j.t.Log(label)
			return
		}
		select {
		case <-j.ctx.Done():
			j.t.Fatalf("%s: %v", label, j.ctx.Err())
		case <-timeout.C:
			j.t.Fatalf("%s: timed out", label)
		case <-ticker.C:
		}
	}
}

func (j *journey) running(id string, attempt int64) workflow.Member {
	j.t.Helper()
	m := j.runningAtLeast(id, attempt)
	if m.Attempt != attempt {
		j.t.Fatalf("running task %s attempt = %d, want %d", id, m.Attempt, attempt)
	}
	return m
}

func (j *journey) runningAtLeast(id string, attempt int64) workflow.Member {
	j.t.Helper()
	return j.runningRole(id, "coordinator", attempt)
}

func (j *journey) runningRole(id, role string, attempt int64) workflow.Member {
	j.t.Helper()
	var member workflow.Member
	j.until(fmt.Sprintf("%s running at attempt %d or later", role, attempt), func() bool {
		view, ok := j.observe(id)
		if !ok {
			return false
		}
		for _, m := range view.Graph.Members {
			if m.Role == role && m.State == "running" && m.Attempt >= attempt && m.SessionID != "" && m.SandboxName != "" {
				member = m
				return true
			}
		}
		return false
	})
	return member
}

func (j *journey) waitBuild(id, build string) {
	j.t.Helper()
	workflowID := j.task(id).TemporalWorkflowID
	j.until(fmt.Sprintf("workflow %s pinned to %s", workflowID, build), func() bool {
		ctx, cancel := context.WithTimeout(j.ctx, 5*time.Second)
		defer cancel()
		info, err := j.temporal.DescribeWorkflow(ctx, workflowID, "")
		if err != nil {
			return false
		}
		version := info.RawResponse.GetWorkflowExecutionInfo().GetVersioningInfo()
		return version.GetBehavior() == enumspb.VERSIONING_BEHAVIOR_PINNED && version.GetDeploymentVersion().GetBuildId() == build
	})
}

func (j *journey) command(id, key string, input durable.CommandInput) []byte {
	j.t.Helper()
	raw := j.request(j.api, http.MethodPost, j.path("/"+id+"/commands"), key, input, http.StatusAccepted)
	j.until(fmt.Sprintf("%s applied to %s", key, id), func() bool {
		view, ok := j.observe(id)
		if !ok {
			return false
		}
		for _, c := range view.Commands {
			if c.Receipt.RequestID == key {
				return c.State == durable.Applied
			}
		}
		return false
	})
	return raw
}

func (j *journey) inject(m workflow.Member, id, name string, args map[string]any) {
	j.t.Helper()
	payload := map[string]any{"session": m.SessionID, "call": sim.Call{ID: id, Name: name, Arguments: args}}
	j.request(j.simulator, http.MethodPost, "/fixture/call", "", payload, http.StatusOK)
}

func (j *journey) sessions() []sim.Session {
	j.t.Helper()
	return decode[[]sim.Session](j.t, j.request(j.simulator, http.MethodGet, "/fixture/sessions", "", nil, http.StatusOK))
}

func (j *journey) stats() sim.Stats {
	j.t.Helper()
	return decode[sim.Stats](j.t, j.request(j.simulator, http.MethodGet, "/fixture/stats", "", nil, http.StatusOK))
}

func (j *journey) reply(m workflow.Member, callID string) sim.Reply {
	j.t.Helper()
	return j.checkReply(m, callID, false)
}

func (j *journey) checkReply(m workflow.Member, callID string, wantError bool) sim.Reply {
	j.t.Helper()
	var reply sim.Reply
	j.until("provider received reply for "+callID, func() bool {
		for _, session := range j.sessions() {
			if session.ID == m.SessionID {
				var found bool
				reply, found = session.Replies[callID]
				return found
			}
		}
		return false
	})
	if reply.IsError != wantError {
		j.t.Fatalf("%s error=%t want=%t: %s", callID, reply.IsError, wantError, reply.Content)
	}
	return reply
}

func (j *journey) plan(m workflow.Member) {
	j.t.Helper()
	j.inject(m, "plan", "workflow_plan", map[string]any{
		"text":          "Repair two plus three in the sandbox and report the exact Git commit.",
		"work_item_ids": []string{m.ID},
		"objections":    []string{},
		"abandoned":     []string{},
	})
	j.reply(m, "plan")
}

const fixtureRepo = "/workspace/repos/calculator"
const fixtureGit = "https://mao-simulator:8443/git/"

func fixtureRepository(alias, access string) task.RepositoryInput {
	return task.RepositoryInput{
		URL: fixtureGit + alias + ".git", Ref: "main", Access: access,
		CredentialRef: &task.SecretReference{Name: "fixture-git-" + alias, Key: "token"},
	}
}

func (j *journey) git(m workflow.Member, args ...string) string {
	j.t.Helper()
	prefix := []string{"exec", m.SandboxName, "-c", "worker", "--", "git", "-C", fixtureRepo}
	return j.kube(append(prefix, args...)...)
}

func (j *journey) gitHead(m workflow.Member) string {
	j.t.Helper()
	return j.git(m, "rev-parse", "HEAD")
}

func (j *journey) pushRepair(m workflow.Member, loseReply bool) task.RepositoryCommit {
	j.t.Helper()
	j.kube("exec", m.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec",
		`cd /workspace/repos/calculator
printf '5\n' > answer.txt
git add answer.txt check.sh
git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm repair`)
	j.checkArithmetic(m)
	ref := j.git(m, "symbolic-ref", "HEAD")
	if !strings.HasPrefix(ref, "refs/heads/tasks/") {
		j.t.Fatalf("unexpected task branch %q", ref)
	}
	if loseReply {
		raw, err := j.runKube("exec", m.SandboxName, "-c", "worker", "--", "git", "-C", fixtureRepo,
			"-c", "http.extraHeader=X-Fixture-Lose-Push-Reply: true", "push", "origin", "HEAD:"+ref)
		if err == nil || !strings.Contains(string(raw), "503") {
			j.t.Fatal("fixture did not lose the Git push acknowledgment")
		}
	} else {
		j.git(m, "push", "origin", "HEAD:"+ref)
	}
	commit := j.gitHead(m)
	if got := j.git(m, "ls-remote", "--refs", "origin", ref); got != commit+"\t"+ref {
		j.t.Fatalf("remote task branch = %q, want %s at %s", got, commit, ref)
	}
	return task.RepositoryCommit{Ref: ref, Commit: commit}
}

func (j *journey) checkArithmetic(m workflow.Member) {
	j.t.Helper()
	got := j.kube("exec", m.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec", "cd /workspace/repos/calculator; /bin/sh check.sh")
	if got != "fixture arithmetic passed" {
		j.t.Fatal("fixture arithmetic test did not pass")
	}
}

func resultArgs(kind, content string, complete bool, commit task.RepositoryCommit, refs ...string) map[string]any {
	body := map[string]any{
		"outcome": "success", "complete_task": complete,
		"outputs":    []map[string]string{{"name": kind, "kind": "text", "content": content}},
		"references": refs, "test_report": "fixture arithmetic passed",
	}
	if commit.Commit != "" {
		body["repositories"] = map[string]task.RepositoryCommit{"calculator": commit}
	}
	return body
}

func (j *journey) finish(id string, m workflow.Member, commit task.RepositoryCommit, refs ...string) []byte {
	j.t.Helper()
	const content = "The tested result is 5."
	j.inject(m, "finish-task", "workflow_result", resultArgs("answer", content, true, commit, refs...))
	j.reply(m, "finish-task")
	j.until("task "+id+" completed", func() bool {
		view, ok := j.observe(id)
		return ok && view.State == "completed"
	})
	raw := j.result(id)
	result := decode[workflow.Result](j.t, raw)
	if result.Repositories["calculator"] != commit || len(result.Outputs) != 1 || result.Outputs[0].Content != content || result.TestReportSource != "agent_reported" {
		j.t.Fatalf("saved result differs from the original output and tested commit: %+v", result)
	}
	return raw
}

func (j *journey) result(id string) []byte {
	j.t.Helper()
	result := j.task(id).Graph.LatestResultID
	if result == "" {
		j.t.Fatal("completed task lacks saved result ID")
	}
	return j.request(j.api, http.MethodGet, j.path("/"+id+"/results/"+result), "", nil, http.StatusOK)
}

func (j *journey) kube(args ...string) string {
	j.t.Helper()
	raw, err := j.runKube(args...)
	if err != nil {
		j.t.Fatalf("kubectl %v: %v\n%s", args, err, raw)
	}
	return strings.TrimSpace(string(raw))
}

func (j *journey) runKube(args ...string) ([]byte, error) {
	return exec.CommandContext(j.ctx, "kubectl", append([]string{"--context", j.context, "--namespace", j.namespace}, args...)...).CombinedOutput()
}

func (j *journey) verifySandbox(m workflow.Member) string {
	j.t.Helper()
	j.kube("wait", "--for=condition=Ready", "pod/"+m.SandboxName, "--timeout=60s")
	sandboxUID := j.kube("get", "sandbox", m.SandboxName, "-o", "jsonpath={.metadata.uid}")
	podOwner := j.kube("get", "pod", m.SandboxName, "-o", "jsonpath={.metadata.ownerReferences[?(@.controller==true)].uid}")
	if sandboxUID == "" || sandboxUID != podOwner {
		j.t.Fatalf("Pod %s is not controlled by its Sandbox UID", m.SandboxName)
	}
	j.until("gated fixture connector with Git checkout in "+m.SandboxName, func() bool {
		raw, err := j.runKube("exec", m.SandboxName, "-c", "worker", "--", "/bin/sh", "-c", `test -f "/tmp/native-started-$MAO_POD_UID" && test ! -e /var/run/secrets/kubernetes.io/serviceaccount/token && git -C /workspace/repos/calculator rev-parse --verify HEAD`)
		return err == nil && len(strings.TrimSpace(string(raw))) == 40
	})
	return j.kube("get", "pod", m.SandboxName, "-o", "jsonpath={.metadata.uid}")
}

func (j *journey) verifyNetwork(m workflow.Member) {
	j.t.Helper()
	image := os.Getenv("MAO_OPERATIONAL_FIXTURE_IMAGE")
	j.kube("run", "network-target", "--image="+image, "--image-pull-policy=Never", "--restart=Never", "--command", "--",
		"/bin/sh", "-c", "printf 'fixture network reachable' >/tmp/index.html; exec httpd -f -p 8080 -h /tmp")
	j.kube("run", "network-control", "--image="+image, "--image-pull-policy=Never", "--restart=Never", "--command", "--", "sleep", "300")
	j.kube("wait", "--for=condition=Ready", "pod/network-control", "pod/network-target", "--timeout=45s")
	ip := j.kube("get", "pod", "network-target", "-o", "jsonpath={.status.podIP}")
	url := "http://" + ip + ":8080"
	j.until("unrestricted control Pod can reach test target", func() bool {
		raw, err := j.runKube("exec", "network-control", "--", "timeout", "3", "wget", "-qO-", url)
		return err == nil && string(raw) == "fixture network reachable"
	})
	raw, err := j.runKube("exec", m.SandboxName, "-c", "worker", "--", "/bin/sh", "-c",
		`if timeout 3 wget -qO- "$1"; then exit 9; fi; echo sandbox-egress-blocked`, "verify", url)
	must(j.t, err)
	if !strings.Contains(string(raw), "sandbox-egress-blocked") {
		j.t.Fatalf("sandbox egress control did not reach the verification process: %s", raw)
	}
	j.kube("delete", "pod/network-target", "pod/network-control", "--grace-period=1", "--timeout=30s")
}

func (j *journey) waitCleanup(members ...workflow.Member) {
	j.t.Helper()
	for _, m := range members {
		j.until("sandbox, Pod, policy and session cleaned for "+m.ExecutionID, func() bool {
			left := j.kube("get", "sandboxes,pods,networkpolicies,secrets",
				"-l", "orchestration.softcane.io/task", "-o", "name")
			for _, name := range strings.Fields(left) {
				if strings.HasSuffix(name, "/"+m.SandboxName) || strings.Contains(name, m.ExecutionID) {
					return false
				}
			}
			if named := j.kube("get", "sandbox/"+m.SandboxName, "pod/"+m.SandboxName, "--ignore-not-found", "-o", "name"); named != "" {
				return false
			}
			for _, s := range j.sessions() {
				if s.ID == m.SessionID {
					return s.Deleted
				}
			}
			return false
		})
	}
}

func (j *journey) verifyBinaryBuild(build string) {
	j.t.Helper()
	got := j.kube("exec", "deployment/mao-"+build, "-c", "orchestrator", "--", "/orchestrator", "--version")
	if got != build {
		j.t.Fatalf("deployed binary version is %q, want %q", got, build)
	}
}

func (j *journey) installV2() {
	j.t.Helper()
	j.deploy("v2", os.Getenv("MAO_OPERATIONAL_IMAGE_V2"), os.Getenv("MAO_OPERATIONAL_DEPLOY_PATCH"))
	j.kube("rollout", "status", "deployment/mao-v2", "--timeout=150s")
	j.verifyBinaryBuild("v2")
	handle := j.temporal.WorkerDeploymentClient().GetHandle("mao-" + j.namespace)
	description, err := handle.Describe(j.ctx, client.WorkerDeploymentDescribeOptions{})
	must(j.t, err)
	if current := description.Info.RoutingConfig.CurrentVersion; current == nil || current.BuildID != "v1" {
		j.t.Fatalf("deploying v2 unexpectedly changed Temporal routing: %+v", current)
	}
	raw, err := j.rollout("promote", "v2")
	must(j.t, os.WriteFile(filepath.Join(j.evidence, "promote-v2.log"), raw, 0600))
	if err != nil {
		j.t.Fatalf("promote v2: %v\n%s", err, raw)
	}
	j.api = j.forwardHTTP()
	j.request(j.api, http.MethodGet, "/readyz", "", nil, http.StatusOK)
}

var forwardLine = regexp.MustCompile(`Forwarding from (127\.0\.0\.1:[0-9]+) -> `)

func (j *journey) forwardHTTP() string {
	j.t.Helper()
	return "http://" + j.forward("mao-http", "8080")
}

func (j *journey) forward(service, port string) string {
	j.t.Helper()
	ctx, cancel := context.WithCancel(j.ctx)
	j.t.Cleanup(cancel)
	log, err := os.CreateTemp(j.evidence, service+"-port-forward-*.log")
	must(j.t, err)
	defer func() { _ = log.Close() }()
	command := exec.CommandContext(ctx, "kubectl", "--context", j.context, "--namespace", j.namespace,
		"port-forward", "--address", "127.0.0.1", "service/"+service, ":"+port)
	command.Stdout, command.Stderr = log, log
	must(j.t, command.Start())
	j.t.Cleanup(func() {
		cancel()
		_ = command.Wait()
	})
	var endpoint string
	j.until(service+" port forward ready", func() bool {
		raw, err := os.ReadFile(log.Name())
		if err != nil {
			return false
		}
		match := forwardLine.FindSubmatch(raw)
		if len(match) != 2 {
			return false
		}
		endpoint = string(match[1])
		return true
	})
	return endpoint
}

func (j *journey) deploy(build, image, patch string) {
	j.t.Helper()
	command := exec.CommandContext(j.ctx, "../../hack/deploy.sh", "apply", j.context, j.namespace,
		build, image, "standard", "ReadWriteOnce")
	command.Env = append(os.Environ(), "MAO_DEPLOY_PATCH="+patch)
	raw, err := command.CombinedOutput()
	must(j.t, os.WriteFile(filepath.Join(j.evidence, "deploy-"+build+".log"), raw, 0600))
	if err != nil {
		j.t.Fatalf("install %s: %v\n%s", build, err, raw)
	}
}

func (j *journey) verifyMissingConfig() {
	j.t.Helper()
	patch := filepath.Join(j.t.TempDir(), "patch.json")
	must(j.t, os.WriteFile(patch, []byte(`[
		{"op":"replace","path":"/spec/template/spec/volumes/0/configMap/name","value":"fixture-missing-config"}
	]`), 0600))
	j.deploy("broken", os.Getenv("MAO_OPERATIONAL_IMAGE_V2"), patch)
	var matchedEvent string
	j.until("Kubernetes reports the missing config and the broken build has no Ready replica", func() bool {
		if ready := j.kube("get", "deployment/mao-broken", "-o", "jsonpath={.status.readyReplicas}"); ready != "" && ready != "0" {
			j.t.Fatalf("broken config deployment became Ready: %s", ready)
		}
		eventList := j.kube("get", "events", "--field-selector", "reason=FailedMount", "-o", `jsonpath={range .items[*]}{.involvedObject.name}{": "}{.message}{"\n"}{end}`)
		for _, line := range strings.Split(eventList, "\n") {
			if strings.HasPrefix(line, "mao-broken-") && strings.Contains(line, "fixture-missing-config") {
				matchedEvent = line
				return true
			}
		}
		return false
	})
	j.save("missing-config.json", map[string]string{"kubernetes_event": matchedEvent})
	j.kube("delete", "deployment/mao-broken", "--timeout=60s")
	j.request(j.api, http.MethodGet, "/readyz", "", nil, http.StatusOK)
}

func (j *journey) verifyBadSandboxImage() {
	j.t.Helper()
	j.kube("patch", "sandboxtemplate/operational-workspace", "--type=json", "-p",
		`[{"op":"replace","path":"/spec/podTemplate/spec/containers/0/image","value":"fixture-missing-image:absent"}]`)
	id, _ := j.submit("bad-workspace-image")
	var problem workflow.Member
	j.until("bad Sandbox image reported through the task API", func() bool {
		view, ok := j.observe(id)
		if !ok || len(view.Graph.Members) != 1 {
			return false
		}
		problem = view.Graph.Members[0]
		return problem.Reason == "sandbox_image_pull_failed"
	})
	j.save("bad-sandbox-image.json", j.task(id))
	j.command(id, "cancel-image", durable.CommandInput{Kind: "cancel"})
	j.waitCleanup(problem)
}

func (j *journey) rollout(operation, build string) ([]byte, error) {
	command := exec.CommandContext(j.ctx, "../../hack/worker-rollout.sh", operation, j.context, j.namespace, build)
	return command.CombinedOutput()
}

func (j *journey) verifyRetirementGuard() {
	j.t.Helper()
	raw, err := j.rollout("retire", "v1")
	must(j.t, os.WriteFile(filepath.Join(j.evidence, "retire-v1-while-active.log"), raw, 0600))
	if err == nil || !strings.Contains(string(raw), "has not reported this Worker Deployment Version as drained") {
		j.t.Fatalf("retire guard did not reject the undrained build: %v: %s", err, raw)
	}
	if replicas := j.kube("get", "deployment/mao-v1", "-o", "jsonpath={.spec.replicas}"); replicas != "1" {
		j.t.Fatalf("guarded retirement changed the old replica count to %q", replicas)
	}
}

func (j *journey) retireV1() {
	j.t.Helper()
	handle := j.temporal.WorkerDeploymentClient().GetHandle("mao-" + j.namespace)
	ctx, cancel := context.WithTimeout(j.ctx, 3*time.Minute)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		version, err := handle.DescribeVersion(ctx, client.WorkerDeploymentDescribeVersionOptions{BuildID: "v1"})
		if err == nil && version.Info.DrainageInfo != nil && version.Info.DrainageInfo.DrainageStatus == client.WorkerDeploymentVersionDrainageStatusDrained {
			break
		}
		select {
		case <-ctx.Done():
			j.t.Fatalf("Temporal did not report v1 drained after old task completion: %v", ctx.Err())
		case <-ticker.C:
		}
	}
	logs := j.kube("logs", "deployment/mao-v1", "-c", "orchestrator")
	must(j.t, os.WriteFile(filepath.Join(j.evidence, "v1-before-retirement.log"), []byte(logs), 0600))
	raw, err := j.rollout("retire", "v1")
	must(j.t, os.WriteFile(filepath.Join(j.evidence, "retire-v1-drained.log"), raw, 0600))
	if err != nil {
		j.t.Fatalf("retire drained v1: %v: %s", err, raw)
	}
}

func (j *journey) waitAnswerDelivery(id string, member workflow.Member, answer string) {
	j.t.Helper()
	j.until("the restarted provider session received the confirmed answer", func() bool {
		task, ok := j.observe(id)
		if !ok {
			return false
		}
		for _, delivery := range task.Graph.Deliveries {
			if delivery.SupersededBy == "" && !delivery.Confirmed {
				return false
			}
		}
		for _, session := range j.sessions() {
			if session.ID != member.SessionID {
				continue
			}
			matches := 0
			for _, message := range session.Messages {
				if strings.Contains(message, answer) {
					matches++
				}
			}
			if matches > 1 {
				j.t.Fatalf("provider received the same answer %d times", matches)
			}
			return matches == 1
		}
		return false
	})
}

func (j *journey) verifyAppliedAnswerBuild(taskID string) {
	j.t.Helper()
	j.until("the v1 worker applied the old task's answer after v2 promotion", func() bool {
		lines := j.kube("logs", "deployment/mao-v1", "-c", "orchestrator")
		for _, line := range strings.Split(lines, "\n") {
			var event struct {
				Message     string `json:"msg"`
				Build       string `json:"build_version"`
				TaskID      string `json:"task_id"`
				CommandKind string `json:"command_kind"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Message == "command_applied" &&
				event.Build == "v1" && event.TaskID == taskID && event.CommandKind == "answer" {
				return true
			}
		}
		return false
	})
}
