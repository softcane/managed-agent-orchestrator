//go:build integration

package durablejourney_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/externalworker"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Each worker process handles exactly one request. Only its on-disk receipt
// and the independent provider simulator survive across requests.
type workerJournal struct {
	Running workerReceipt `json:"running"`
	Stopped workerReceipt `json:"stopped"`
	Starts  int           `json:"starts"`
}

func serveWorkerRequest(t *testing.T, provider string) {
	t.Helper()
	if !strings.HasPrefix(provider, "http://127.0.0.1:") {
		t.Fatal("expected a local provider simulator")
	}
	r, err := http.ReadRequest(bufio.NewReader(os.Stdin))
	must(t, err)
	defer func() { _ = r.Body.Close() }()

	var journal workerJournal
	raw, err := os.ReadFile("worker.json")
	if err == nil {
		must(t, json.Unmarshal(raw, &journal))
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	s := workerFixture{running: journal.Running, stopped: journal.Stopped, starts: journal.Starts}
	s.showStopped.Store(true)
	s.connect = func(ctx context.Context, runtime workerRuntime) error {
		return setNativeActivity(ctx, provider, http.DefaultClient, runtime.SessionID, runtime.EnvironmentID, "active")
	}
	response := httptest.NewRecorder()
	s.ServeHTTP(response, r)
	if r.Method == http.MethodPut && response.Code == http.StatusOK {
		raw, err = json.Marshal(workerJournal{Running: s.running, Stopped: s.stopped, Starts: s.starts})
		must(t, err)
		must(t, os.WriteFile("worker.new", raw, 0600))
		must(t, os.Rename("worker.new", "worker.json"))
	}
	result := response.Result()
	// Bound the response body before the Go test binary appends its own status.
	result.ContentLength = int64(response.Body.Len())
	defer func() { _ = result.Body.Close() }()
	must(t, result.Write(os.Stdout))
}

// The loopback endpoint stays fixed across process changes. It can drop a
// committed PUT reply and block all further requests until the test resumes.
type workerProxy struct {
	mu       sync.Mutex
	dir      string
	binary   string
	provider string
	dropNext atomic.Bool
	offline  atomic.Bool
}

func (p *workerProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.offline.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	var request bytes.Buffer
	if err := r.Write(&request); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	cmd := exec.CommandContext(r.Context(), p.binary, "-test.run=^TestCustomerWorkerProcessRestart$")
	cmd.Dir = p.dir
	cmd.Env = []string{"MAO_WORKER_SIMULATOR=" + p.provider, "GORACE=atexit_sleep_ms=0"}
	cmd.Stdin = &request
	raw, err := cmd.Output()
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	res, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(raw)), r)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer func() { _ = res.Body.Close() }()
	if r.Method == http.MethodPut && res.StatusCode == http.StatusOK && p.dropNext.Swap(false) {
		p.offline.Store(true)
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(res.StatusCode)
	_, _ = io.Copy(w, res.Body)
}

func TestCustomerWorkerProcessRestart(t *testing.T) {
	if provider := os.Getenv("MAO_WORKER_SIMULATOR"); provider != "" {
		serveWorkerRequest(t, provider)
		return
	}
	t.Parallel()
	exe, err := os.Executable()
	must(t, err)
	proxy := &workerProxy{binary: exe, dir: t.TempDir()}
	server := httptest.NewServer(proxy)
	t.Cleanup(server.Close)
	client, err := externalworker.New(server.URL)
	must(t, err)
	f := newExecutionFixture(t, true, client)
	proxy.mu.Lock()
	proxy.provider = f.provider.URL
	proxy.mu.Unlock()
	journal := func() workerJournal {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(proxy.dir, "worker.json"))
		must(t, err)
		return decode[workerJournal](t, raw)
	}

	proxy.dropNext.Store(true)
	id := f.submitResearch("research-external")
	f.until("worker committed start but receipt unavailable", func() bool {
		return proxy.offline.Load() && f.graph(id).Members[0].Reason == "worker_unavailable"
	})
	running := journal().Running
	if running.State != "running" || f.execution(id, running.Execution.ExecutionID).Worker != (task.WorkerReceipt{}) {
		t.Fatal("lost start response established execution authority")
	}
	f.restart()
	f.waitStatusAfterRestart(id)
	proxy.offline.Store(false)
	member := f.researchAttempt(id, "coordinator", 1)
	if member.ExecutionID != running.Execution.ExecutionID || member.SessionID != running.Runtime.SessionID {
		t.Fatal("restart changed the external worker execution or session")
	}
	f.inject(member, "worker_status", "workflow_status", map[string]any{})
	f.reply(member, "worker_status")

	proxy.dropNext.Store(true)
	f.lifecycle(id, "cancel")
	f.until("lost stop reply prevents cancellation from completing", func() bool {
		return proxy.offline.Load() && f.graph(id).Members[0].Reason == "worker_stop_unconfirmed"
	})
	stopped := journal().Stopped
	if stopped.State != "stopped" || stopped.WorkerID != running.WorkerID ||
		stopped.Sequence <= running.Sequence || f.status(id).State == durable.Cancelled {
		t.Fatal("invalid worker stop or cancellation without readback")
	}
	f.restart()
	f.waitStatusAfterRestart(id)
	proxy.offline.Store(false)
	f.until("cancellation completes after stopped receipt readback", func() bool {
		return f.status(id).State == durable.Cancelled
	})
	late, err := fixtureWireRequest(f.ctx, server.URL, server.Client(), http.MethodPut, workerPath(running.Execution),
		map[string]any{"execution": running.Execution, "runtime": running.Runtime}, http.StatusOK)
	must(t, err)
	stats := f.stats()
	if decode[workerReceipt](t, late) != stopped || journal().Starts != 1 || stats.Creates != 1 ||
		stats.Deletes != 1 || stats.Cancels != 1 || stats.Replies != 1 || stats.QueuePolls != 0 || stats.ReusableDeletes != 0 {
		t.Fatal("worker restart or delayed start duplicated an effect or lost the stop fence")
	}
	f.writeResearchEvidence("worker-process", map[string]any{
		"task_id": id, "journal": journal(), "lost_replies": []string{"start", "stop"},
		"late_start_fenced": true, "stats": stats,
	})
}
