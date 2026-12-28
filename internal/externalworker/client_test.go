package externalworker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	kjson "sigs.k8s.io/json"
)

const testEndpoint = "http://127.0.0.1:8080/deployment"

// workerStore survives a restart of the simulated worker's HTTP handler.
type workerStore struct {
	mu               sync.Mutex
	attempts         map[string]receipt
	starts, shutdown int
	connect          func(session)
	stop             func()
}

type workerServer struct{ store *workerStore }

func (s workerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "/deployment/v1/attempts/"
	if !strings.HasPrefix(r.URL.Path, prefix) || r.Header.Get("Authorization") != "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	key, stop := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, prefix), "/stop")
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	existing, found := s.store.attempts[key]
	if r.Method == http.MethodGet && !stop {
		if !found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeReceipt(w, existing)
		return
	}
	if r.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if stop {
		var req stopRequest
		if !decodeRequest(r, &req) || !matchesKey(req.Execution, key) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if found && existing.Execution != req.Execution || req.ExpectedWorkerID != "" &&
			(!found || existing.WorkerID != req.ExpectedWorkerID || existing.Sequence < req.MinimumSequence) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if !found {
			existing = receipt{Execution: req.Execution, WorkerID: "worker-1"}
		}
		if existing.State != "stopped" {
			if found && s.store.stop != nil {
				s.store.stop()
			}
			existing.State = "stopped"
			existing.Sequence++
			s.store.shutdown++
			s.store.attempts[key] = existing
		}
		writeReceipt(w, existing)
		return
	}
	var req handoff
	if !decodeRequest(r, &req) || !matchesKey(req.Execution, key) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if found && (existing.Execution != req.Execution || existing.Runtime != nil && *existing.Runtime != req.Runtime) {
		w.WriteHeader(http.StatusConflict)
		return
	}
	if !found {
		if !time.Now().Before(req.Execution.Deadline) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		existing = receipt{
			Execution: req.Execution,
			Runtime:   &req.Runtime,
			WorkerID:  "worker-1",
			Sequence:  1,
			State:     "running",
		}
		s.store.starts++
		s.store.attempts[key] = existing
		if s.store.connect != nil {
			s.store.connect(req.Runtime)
		}
	}
	writeReceipt(w, existing)
}

func matchesKey(exec execution, key string) bool { return exec.Namespace+"/"+exec.ExecutionID == key }

func decodeRequest(r *http.Request, dst any) bool {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return false
	}
	// This also rejects any unexpected credential, URL or unapproved data field.
	issues, err := kjson.UnmarshalStrict(raw, dst)
	return err == nil && len(issues) == 0
}

func writeReceipt(w http.ResponseWriter, value receipt) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(value)
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func inProcess(handler http.Handler) transportFunc {
	return func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer func() { _ = req.Body.Close() }()
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		return response.Result(), nil
	}
}

func newTestClient(t *testing.T, transport http.RoundTripper) *Client {
	t.Helper()
	c, err := New(testEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	c.client.Transport = transport
	return c
}

func newTestRecord(c *Client) task.Record {
	return task.Record{
		ID:                   "execution-1",
		ParentID:             "task-1",
		WorkItemID:           "assignment-1",
		Namespace:            "research",
		Attempt:              1,
		Deadline:             time.Now().Add(time.Hour),
		SessionID:            "session_1",
		RuntimeEnvironmentID: "environment_1",
		RuntimeRemoteURL:     "wss://relay.invalid/fixture?token=simulator-only",
		Workflow: task.Workflow{Binding: task.Binding{
			Provider: "openai", Mode: task.CustomerManaged, Account: "research", WorkerScope: c.Scope(),
		}},
	}
}

func TestHandoffLostReplyAndRestart(t *testing.T) {
	store := &workerStore{attempts: make(map[string]receipt)}
	serve := inProcess(workerServer{store: store})
	dropped := false
	c := newTestClient(t, transportFunc(func(req *http.Request) (*http.Response, error) {
		if dropped {
			return nil, errors.New("simulated unavailability")
		}
		res, err := serve(req)
		if req.Method == http.MethodPut {
			dropped = true
			_ = res.Body.Close()
			return nil, errors.New("simulated lost start reply")
		}
		return res, err
	}))
	r := newTestRecord(c)
	if _, err := c.Ensure(t.Context(), r); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("lost handoff: got %v", err)
	}
	if store.starts != 1 {
		t.Fatalf("worker starts = %d, want 1", store.starts)
	}

	// Recreate each process. The worker's persisted acknowledgement allows
	// the orchestrator to finish the handoff without starting a second executor.
	c = newTestClient(t, inProcess(workerServer{store: store}))
	first, err := c.Ensure(t.Context(), r)
	if err != nil || first.WorkerID != "worker-1" || first.Sequence != 1 || first.State != "running" {
		t.Fatalf("recovered handoff: got %+v, %v", first, err)
	}
	r.Worker = first
	repeated, err := c.Ensure(t.Context(), r)
	if err != nil || repeated != first || store.starts != 1 {
		t.Fatalf("replayed handoff: got %+v, %v, starts %d", repeated, err, store.starts)
	}

	// Progress increases the sequence. Readback behind that saved sequence
	// must not be used, even when the owner and session still match.
	key := r.Namespace + "/" + r.ID
	next := store.attempts[key]
	next.Sequence = 3
	store.attempts[key] = next
	progress, err := c.Ensure(t.Context(), r)
	if err != nil || progress.Sequence != next.Sequence {
		t.Fatalf("worker progress: got %+v, %v", progress, err)
	}
	r.Worker = progress
	next.Sequence = 2
	store.attempts[key] = next
	if _, err := c.Ensure(t.Context(), r); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("stale handoff: got %v", err)
	}
}

func TestConcurrentHandoffStartsOneExecutor(t *testing.T) {
	store := &workerStore{attempts: make(map[string]receipt)}
	serve := inProcess(workerServer{store: store})
	reads := make(chan struct{}, 2)
	release := make(chan struct{})
	c := newTestClient(t, transportFunc(func(req *http.Request) (*http.Response, error) {
		res, err := serve(req)
		if req.Method == http.MethodGet {
			reads <- struct{}{}
			<-release
		}
		return res, err
	}))
	r := newTestRecord(c)
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := c.Ensure(t.Context(), r)
			results <- err
		}()
	}
	<-reads
	<-reads
	close(release)
	for range 2 {
		if err := <-results; err != nil {
			t.Errorf("simultaneous start: %v", err)
		}
	}
	if store.starts != 1 {
		t.Fatalf("worker starts = %d, want 1", store.starts)
	}
}

func TestStopBeforeStartFencesDelayedHandoff(t *testing.T) {
	store := &workerStore{attempts: make(map[string]receipt)}
	serve := inProcess(workerServer{store: store})
	c := newTestClient(t, serve)
	r := newTestRecord(c)
	stopped, err := c.Stop(t.Context(), r)
	if err != nil || stopped.Sequence != 1 || stopped.State != "stopped" {
		t.Fatalf("stop before start: got %+v, %v", stopped, err)
	}
	exec, err := c.execution(r)
	if err != nil {
		t.Fatal(err)
	}
	// Replay the delayed PUT directly, bypassing Ensure's first read.
	endpoint := c.baseURL.JoinPath("v1", "attempts", exec.Namespace, exec.ExecutionID)
	delayed, err := c.request(t.Context(), http.MethodPut, endpoint, handoff{
		Execution: exec,
		Runtime: session{
			SessionID:     r.SessionID,
			EnvironmentID: r.RuntimeEnvironmentID,
		},
	})
	if err != nil || delayed.State != "stopped" || delayed.Sequence != 1 || store.starts != 0 {
		t.Fatalf("delayed start crossed stop fence: got %+v, %v, starts %d", delayed, err, store.starts)
	}

	c = newTestClient(t, inProcess(workerServer{store: store}))
	r.Worker = stopped
	repeated, err := c.Stop(t.Context(), r)
	if err != nil || repeated != stopped || store.shutdown != 1 {
		t.Fatalf("stop replay: got %+v, %v, shutdowns %d", repeated, err, store.shutdown)
	}
}

func TestStopRequiresExactIndependentReadback(t *testing.T) {
	store := &workerStore{attempts: make(map[string]receipt)}
	serve := inProcess(workerServer{store: store})
	c := newTestClient(t, serve)
	r := newTestRecord(c)
	var err error
	r.Worker, err = c.Ensure(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}

	wrongOwner := r
	wrongOwner.Worker.WorkerID = "other-worker"
	if _, err := c.Stop(t.Context(), wrongOwner); !errors.Is(err, task.ErrConflict) || store.shutdown != 0 {
		t.Fatalf("stop of non-owner: got %v, shutdowns %d", err, store.shutdown)
	}

	c.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			return nil, errors.New("simulated readback outage")
		}
		return serve(req)
	})
	if _, err := c.Stop(t.Context(), r); !errors.Is(err, task.ErrUnknown) || store.shutdown != 1 {
		t.Fatalf("stop without readback: got %v, shutdowns %d", err, store.shutdown)
	}

	c.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPut {
			return nil, errors.New("simulated lost stop reply")
		}
		return serve(req)
	})
	stopped, err := c.Stop(t.Context(), r)
	if err != nil || stopped.State != "stopped" || stopped.Sequence != r.Worker.Sequence+1 || store.shutdown != 1 {
		t.Fatalf("confirmed stop: got %+v, %v, shutdowns %d", stopped, err, store.shutdown)
	}
}

func TestRejectMismatchedReceipt(t *testing.T) {
	for _, tt := range []struct {
		name  string
		alter func(*receipt)
	}{
		{name: "different attempt", alter: func(r *receipt) { r.Execution.Attempt++ }},
		{name: "different session", alter: func(r *receipt) { r.Runtime.SessionID = "wrong" }},
		{name: "different worker", alter: func(r *receipt) { r.WorkerID = "wrong" }},
		{name: "different state at same sequence", alter: func(r *receipt) { r.State = "stopped" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestClient(t, nil)
			r := newTestRecord(c)
			r.Worker = task.WorkerReceipt{WorkerID: "worker-1", Sequence: 1, State: "running"}
			exec, err := c.execution(r)
			if err != nil {
				t.Fatal(err)
			}
			value := receipt{
				Execution: exec,
				Runtime:   &session{SessionID: r.SessionID, EnvironmentID: r.RuntimeEnvironmentID},
				WorkerID:  r.Worker.WorkerID,
				State:     r.Worker.State,
				Sequence:  r.Worker.Sequence,
			}
			tt.alter(&value)
			c.client.Transport = inProcess(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeReceipt(w, value)
			}))
			if _, err := c.Ensure(t.Context(), r); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("mismatched receipt: got %v", err)
			}
		})
	}
}

func TestEndpointValidationAndRedirects(t *testing.T) {
	for _, endpoint := range []string{
		"http://worker.invalid", "http://localhost", "https://user:pass@worker.invalid",
		"https://worker.invalid?token=hidden", "https://worker.invalid/root/../other", "https://worker.invalid#",
	} {
		if _, err := New(endpoint); !errors.Is(err, task.ErrInvalid) || strings.Contains(err.Error(), endpoint) {
			t.Error("invalid endpoint did not return a redacted error")
		}
	}
	var requests int
	c := newTestClient(t, inProcess(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.Header().Set("Location", "https://other.invalid")
		w.WriteHeader(http.StatusTemporaryRedirect)
	})))
	r := newTestRecord(c)
	if _, err := c.Ensure(t.Context(), r); !errors.Is(err, task.ErrUnknown) || requests != 1 {
		t.Fatalf("redirect: got %v, requests %d", err, requests)
	}
	r.Workflow.Binding.WorkerScope = "old-endpoint"
	if _, err := c.Ensure(t.Context(), r); !errors.Is(err, task.ErrConflict) || requests != 1 {
		t.Fatalf("changed endpoint: got %v, requests %d", err, requests)
	}
	r.Workflow.Binding.Provider = "anthropic"
	if _, err := c.Ensure(t.Context(), r); !errors.Is(err, task.ErrInvalid) || requests != 1 {
		t.Fatalf("unsupported provider: got %v, requests %d", err, requests)
	}
}

func TestStopBeforeAcknowledgementPinsFirstReceipt(t *testing.T) {
	for _, change := range []string{"owner", "sequence", "runtime"} {
		t.Run(change, func(t *testing.T) {
			c := newTestClient(t, nil)
			r := newTestRecord(c)
			exec, err := c.execution(r)
			if err != nil {
				t.Fatal(err)
			}
			first := receipt{Execution: exec, WorkerID: "owner", Sequence: 2, State: "stopped"}
			readback := first
			switch change {
			case "owner":
				readback.WorkerID = "another"
			case "sequence":
				readback.Sequence--
			case "runtime":
				readback.Runtime = &session{SessionID: r.SessionID, EnvironmentID: r.RuntimeEnvironmentID}
			}
			c.client.Transport = inProcess(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method == http.MethodPut {
					writeReceipt(w, first)
					return
				}
				writeReceipt(w, readback)
			}))
			if _, err := c.Stop(t.Context(), r); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("inconsistent stop readback returned %v", err)
			}
		})
	}
}
