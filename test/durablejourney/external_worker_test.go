//go:build integration

package durablejourney_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/externalworker"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type workerExecution struct {
	Namespace    string    `json:"namespace"`
	TaskID       string    `json:"task_id"`
	AssignmentID string    `json:"assignment_id"`
	ExecutionID  string    `json:"execution_id"`
	Attempt      int64     `json:"attempt"`
	Provider     string    `json:"provider"`
	Account      string    `json:"account"`
	Deadline     time.Time `json:"deadline"`
}

type workerRuntime struct {
	SessionID     string `json:"session_id"`
	EnvironmentID string `json:"environment_id"`
}

type workerReceipt struct {
	Execution workerExecution `json:"execution"`
	Runtime   workerRuntime   `json:"runtime"`
	WorkerID  string          `json:"worker_id"`
	Sequence  int64           `json:"sequence"`
	State     string          `json:"state"`
}

type workerFixture struct {
	mu          sync.Mutex
	starts      int
	reads       int
	stopWrites  int
	running     workerReceipt
	stopped     workerReceipt
	showStopped atomic.Bool
	connect     func(context.Context, workerRuntime) error
}

func workerPath(execution workerExecution) string {
	return "/v1/attempts/" + execution.Namespace + "/" + execution.ExecutionID
}

func (s *workerFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	switch {
	case r.Method == http.MethodGet && s.running.WorkerID != "" && r.URL.Path == workerPath(s.running.Execution):
		s.reads++
		if s.stopped.WorkerID != "" && s.showStopped.Load() {
			_ = json.NewEncoder(w).Encode(s.stopped)
			return
		}
		_ = json.NewEncoder(w).Encode(s.running)
	case r.Method == http.MethodGet:
		w.WriteHeader(http.StatusNotFound)
	case r.Method == http.MethodPut && (s.running.WorkerID == "" || r.URL.Path == workerPath(s.running.Execution)):
		var start struct {
			Execution workerExecution `json:"execution"`
			Runtime   workerRuntime   `json:"runtime"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if decoder.Decode(&start) != nil || r.URL.Path != workerPath(start.Execution) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if s.running.WorkerID == "" {
			if err := s.connect(r.Context(), start.Runtime); err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			s.starts++
			s.running = workerReceipt{
				Execution: start.Execution, Runtime: start.Runtime,
				WorkerID: "external-fixture", Sequence: 1, State: "running",
			}
		}
		if start.Execution != s.running.Execution || start.Runtime != s.running.Runtime {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if s.stopped.WorkerID != "" {
			_ = json.NewEncoder(w).Encode(s.stopped)
			return
		}
		_ = json.NewEncoder(w).Encode(s.running)
	case r.Method == http.MethodPut && r.URL.Path == workerPath(s.running.Execution)+"/stop":
		var stop struct {
			Execution        workerExecution `json:"execution"`
			ExpectedWorkerID string          `json:"expected_worker_id"`
			MinimumSequence  int64           `json:"minimum_sequence"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if decoder.Decode(&stop) != nil || stop.Execution != s.running.Execution ||
			stop.ExpectedWorkerID != s.running.WorkerID || stop.MinimumSequence != s.running.Sequence {
			w.WriteHeader(http.StatusConflict)
			return
		}
		s.stopWrites++
		if s.stopped.WorkerID == "" {
			s.stopped = s.running
			s.stopped.State = "stopped"
			s.stopped.Sequence++
		}
		_ = json.NewEncoder(w).Encode(s.stopped)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *workerFixture) observed() (workerReceipt, int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running, s.starts, s.reads, s.stopWrites
}

func TestDurableCustomerManagedHandoff(t *testing.T) {
	t.Parallel()
	if os.Getenv("TEMPORAL_ADDRESS") == "" {
		t.Skip("run hack/test-integration.sh with this package")
	}
	simulator := &workerFixture{}
	server := httptest.NewServer(simulator)
	t.Cleanup(server.Close)
	worker, err := externalworker.New(server.URL)
	must(t, err)
	f := newExecutionFixture(t, true, worker)
	simulator.mu.Lock()
	simulator.connect = func(ctx context.Context, runtime workerRuntime) error {
		return setNativeActivity(ctx, f.provider.URL, f.provider.Client(), runtime.SessionID, runtime.EnvironmentID, "active")
	}
	simulator.mu.Unlock()
	id := f.submitResearch("research-external")
	member := f.researchAttempt(id, "coordinator", 1)
	var execution task.Record
	f.until("external executor connection is visible in native OpenAI history", func() bool {
		execution = f.execution(id, member.ExecutionID)
		return execution.RuntimeConnected
	})
	running, starts, reads, _ := simulator.observed()
	want := workerExecution{
		Namespace: f.namespace, TaskID: id, AssignmentID: member.ID, ExecutionID: member.ExecutionID,
		Attempt: 1, Provider: "openai", Account: "primary", Deadline: f.status(id).Deadline.UTC(),
	}
	if starts != 1 || running.Execution != want || running.Runtime.SessionID != member.SessionID ||
		running.Runtime.EnvironmentID != member.RuntimeEnvironmentID || execution.Worker.WorkerID != running.WorkerID ||
		execution.Worker.Sequence != running.Sequence || !execution.ComputeAttempted || execution.ClaimAttempted ||
		execution.SandboxName != "" || execution.SandboxUID != "" {
		t.Fatalf("worker handoff did not bind the exact native session and attempt: %+v", running)
	}
	// A provider turn proves that the handed-off executor can now work.
	f.inject(member, "external_status", "workflow_status", map[string]any{})
	f.reply(member, "external_status")
	worker, err = externalworker.New(server.URL)
	must(t, err)
	f.externalWorker = worker
	f.restart()
	f.waitStatusAfterRestart(id)
	f.until("restarted orchestrator reads the original external owner", func() bool {
		receipt, observedStarts, observedReads, _ := simulator.observed()
		return observedStarts == 1 && observedReads > reads && receipt == running
	})
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "external-cancel",
		durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("stale worker readback leaves cleanup held", func() bool {
		_, _, _, stopWrites := simulator.observed()
		closed := f.graph(id).Members[0]
		return stopWrites > 0 && closed.State == task.Held && closed.Reason == "worker_stop_unconfirmed"
	})
	if f.status(id).State == durable.Cancelled {
		t.Fatal("cancellation completed before an independent stopped receipt")
	}
	simulator.showStopped.Store(true)
	f.until("independent stopped receipt confirms shutdown", func() bool {
		return f.status(id).State == durable.Cancelled && f.graph(id).Members[0].State == task.Closed
	})
	stopped := f.execution(id, member.ExecutionID)
	_, starts, reads, stopWrites := simulator.observed()
	stats := f.stats()
	if stopped.Worker.State != "stopped" || stopped.Worker.Sequence <= running.Sequence ||
		stopped.Worker.WorkerID != running.WorkerID || starts != 1 || stats.Creates != 1 ||
		stats.Deletes != 1 || stats.Cancels != 1 || stats.QueuePolls != 0 || stats.ReusableDeletes != 0 {
		t.Fatal("customer-managed cleanup changed ownership, restarted compute, or left the native session")
	}
	f.writeResearchEvidence("external-worker", map[string]any{
		"task_id": id, "handoff": running, "stopped": stopped.Worker,
		"starts": starts, "reads": reads, "stop_writes": stopWrites, "stats": stats,
	})
}
