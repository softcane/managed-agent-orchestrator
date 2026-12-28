//go:build integration

package durablejourney_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
)

// TestDisasterRecovery owns both server processes. It must never stop the
// integration harness's shared Temporal server, even on a failed assertion.
func TestDisasterRecovery(t *testing.T) {
	if os.Getenv("MAO_DISASTER_CHILD") == "1" {
		runDisasterChild(t)
		return
	}
	db := filepath.Join(t.TempDir(), "temporal.db")
	server := startDisasterServer(t, db)
	f := newExecutionFixture(t, true, nil)
	// Keep only the simulator and observation client in the parent. The
	// disposable child serves the HTTP task API and both worker queues.
	f.close()
	child := f.startDisasterChild()
	submit := map[string]any{"workflow": "research-hosted", "goal": researchGoal, "checkout": []string{}}
	receipt := f.taskRequest(http.MethodPost, "", "disaster", submit, http.StatusAccepted)
	id := decode[durable.Receipt](t, receipt).TaskID
	workflowID := durable.TemporalWorkflowID(f.namespace, id)
	runID := func() string {
		description, err := f.temporal.DescribeWorkflow(f.ctx, workflowID, "")
		must(t, err)
		return description.RawResponse.WorkflowExecutionInfo.Execution.RunId
	}
	description, err := f.temporal.DescribeWorkflow(f.ctx, workflowID, "")
	must(t, err)
	initial := description.RawResponse.WorkflowExecutionInfo.FirstRunId
	first := f.researchAttempt(id, "coordinator", 1)
	deadline := f.status(id).Deadline
	draftID, accepted := f.saveResearchDraft(id, first)
	before := runID()
	f.until("history rollover after the accepted draft", func() bool { return runID() != before })
	killDisasterProcess(t, child)
	f.close()
	f.temporal.Close()
	killDisasterProcess(t, server)

	restored := startDisasterServer(t, db)
	f.connect()
	f.waitStatusAfterRestart(id)
	recovered := f.researchAttempt(id, "coordinator", 1)
	status := f.status(id)
	if status.ID != id || status.Namespace != f.namespace || !status.Deadline.Equal(deadline) ||
		recovered.ID != first.ID || recovered.ExecutionID != first.ExecutionID || recovered.SessionID != first.SessionID {
		t.Fatal("restart changed task, assignment, execution, session or deadline")
	}
	if !bytes.Equal(receipt, f.taskRequest(http.MethodPost, "", "disaster", submit, http.StatusAccepted)) ||
		!bytes.Equal(accepted, f.taskRequest(http.MethodGet, "/"+id+"/results/"+draftID, "", nil, http.StatusOK)) {
		t.Fatal("restart changed the original receipt or saved draft")
	}

	f.lifecycle(id, "cancel")
	// An Activity in the killed process may need its full start-to-close
	// timeout before the new worker can apply the cancellation.
	must(t, f.temporal.GetWorkflow(f.ctx, workflowID, "").Get(f.ctx, nil))
	if f.status(id).State != durable.Cancelled || f.commandState(id, "cancel") != durable.Applied {
		t.Fatal("cancellation was not applied after restart")
	}
	replayed := f.replayTaskHistory(workflowID, initial)
	stats := f.stats()
	if stats.Creates != 1 || stats.Deletes != 1 || stats.Replies != 1 || stats.ReusableDeletes != 0 {
		t.Fatal("unexpected session or reply count after restart")
	}
	f.writeResearchEvidence("disaster-recovery", map[string]any{
		"scope":   "API and worker subprocess, persisted Temporal development server, hosted provider simulator",
		"task_id": id, "workflow_id": workflowID, "initial_run_id": initial, "replayed_runs": replayed,
		"deadline": deadline, "execution": first.ExecutionID, "session": first.SessionID,
		"draft_id": draftID, "draft_sha256": fmt.Sprintf("%x", sha256.Sum256(accepted)),
		"api_worker_pid_killed": child.Process.Pid, "temporal_pid_killed": server.Process.Pid,
		"temporal_pid_restarted": restored.Process.Pid, "stats": stats,
		"receipt_and_draft_unchanged": true, "cancellation_applied": true,
	})
}

func runDisasterChild(t *testing.T) {
	var cfg childConfig
	must(t, json.NewDecoder(os.Stdin).Decode(&cfg))
	if !strings.HasPrefix(cfg.Provider, "http://127.0.0.1:") || !strings.HasPrefix(cfg.Namespace, "journey-") {
		t.Fatal("expected a local simulator")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	f := &fixture{
		ctx: ctx, t: t, namespace: cfg.Namespace, evidence: cfg.Evidence, disableSandbox: true,
		catalog:  fixtureCatalog{namespace: cfg.Namespace, claudeEnvironment: "fixture_self_hosted_" + cfg.Namespace},
		provider: &httptest.Server{URL: cfg.Provider},
	}
	f.connect()
	must(t, json.NewEncoder(os.Stdout).Encode(f.api.URL))
	<-ctx.Done()
	t.Fatal("disaster child never reached crash boundary")
}

func (f *fixture) startDisasterChild() *exec.Cmd {
	t := f.t
	exe, err := os.Executable()
	must(t, err)
	cmd := exec.CommandContext(f.ctx, exe, "-test.run=^TestDisasterRecovery$")
	cmd.Env = []string{"MAO_DISASTER_CHILD=1", "TEMPORAL_ADDRESS=" + os.Getenv("TEMPORAL_ADDRESS"), "PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir()}
	config, err := json.Marshal(childConfig{Namespace: f.namespace, Provider: f.provider.URL, Evidence: f.evidence})
	must(t, err)
	cmd.Stdin = bytes.NewReader(config)
	out, err := cmd.StdoutPipe()
	must(t, err)
	startDisasterProcess(t, cmd)
	var address string
	must(t, json.NewDecoder(out).Decode(&address))
	endpoint, err := url.Parse(address)
	must(t, err)
	if endpoint.Hostname() != "127.0.0.1" {
		t.Fatal("expected a local child API")
	}
	f.api = httptest.NewServer(httputil.NewSingleHostReverseProxy(endpoint))
	return cmd
}

func startDisasterServer(t *testing.T, db string) *exec.Cmd {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	address := listener.Addr().String()
	must(t, listener.Close())
	_, port, err := net.SplitHostPort(address)
	must(t, err)
	t.Setenv("TEMPORAL_ADDRESS", address)
	cmd := exec.CommandContext(t.Context(), "temporal", "server", "start-dev", "--headless",
		"--ip", "127.0.0.1", "--port", port, "--db-filename", db, "--log-level", "error")
	startDisasterProcess(t, cmd)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		if exec.CommandContext(ctx, "temporal", "operator", "cluster", "health", "--address", address).Run() == nil {
			return cmd
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("disposable Temporal server failed to start")
	return nil
}

func startDisasterProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	must(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Logf("reaped process %d", cmd.Process.Pid)
		}
	})
}

func killDisasterProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	must(t, cmd.Process.Kill())
	if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != -1 {
		t.Fatal("expected abrupt process termination")
	}
	t.Logf("killed and reaped %s process %d", filepath.Base(cmd.Path), cmd.Process.Pid)
}
