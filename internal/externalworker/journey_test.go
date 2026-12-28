package externalworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/openai"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
	"github.com/stretchr/testify/require"
)

type savedExecution struct {
	task.Store
	record task.Record
}

func (s *savedExecution) Get(context.Context, string, string) (task.Record, error) {
	return s.record, nil
}
func (s *savedExecution) Save(_ context.Context, r task.Record, expected int64) (task.Record, error) {
	if expected != s.record.Revision {
		return task.Record{}, task.ErrConflict
	}
	r.Revision++
	s.record = r
	return r, nil
}
func (*savedExecution) TryLock(context.Context, string) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}

// The executor is a separate process. Only the worker fixture can launch it
// or publish a stopped receipt after waiting for its exit.
func TestCustomerWorkerProviderConnection(t *testing.T) {
	if os.Getenv("MAO_FIXTURE_EXECUTOR") == "1" {
		var binding session
		require.NoError(t, json.NewDecoder(os.Stdin).Decode(&binding))
		require.NotEmpty(t, binding.EnvironmentID)
		require.NotEmpty(t, binding.SessionID)
		require.NoError(t, json.NewEncoder(os.Stdout).Encode(binding))
		_, err := io.Copy(io.Discard, os.Stdin)
		require.NoError(t, err)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	native := &sim.Simulator{}
	client := &http.Client{Transport: inProcess(native)}
	provider, err := openai.New(openai.Config{BaseURL: "https://provider.fixture.invalid", HTTPClient: client, APIKey: sim.OpenAIKey, Account: "research"})
	require.NoError(t, err)
	owner := &workerStore{attempts: map[string]receipt{}}
	// This handler is the only party allowed to simulate a native connection.
	// The provider independently rejects mismatched environment or session IDs.
	var executor *exec.Cmd
	owner.connect = func(runtime session) {
		require.Nil(t, executor, "duplicate executor start")
		executor = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCustomerWorkerProviderConnection$")
		executor.Env = []string{"MAO_FIXTURE_EXECUTOR=1"}
		input, err := executor.StdinPipe()
		require.NoError(t, err)
		output, err := executor.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, executor.Start())
		t.Cleanup(func() {
			if executor.ProcessState == nil {
				_ = input.Close()
				_ = executor.Wait()
			}
		})
		require.NoError(t, json.NewEncoder(input).Encode(runtime))
		var connected session
		require.NoError(t, json.NewDecoder(output).Decode(&connected))
		require.Equal(t, runtime, connected)
		owner.stop = func() {
			require.NoError(t, input.Close())
			require.NoError(t, executor.Wait())
			require.True(t, executor.ProcessState.Success())
		}
		data, err := json.Marshal(map[string]string{"session": runtime.SessionID, "environment_id": runtime.EnvironmentID, "state": "active"})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/fixture/native-activity", bytes.NewReader(data))
		w := httptest.NewRecorder()
		native.ServeHTTP(w, req)
		require.Equal(t, http.StatusNoContent, w.Code)
	}
	loseStop := false
	worker := func() *Client {
		serve := inProcess(workerServer{store: owner})
		return newTestClient(t, transportFunc(func(req *http.Request) (*http.Response, error) {
			if !loseStop {
				return serve(req)
			}
			if req.Method == http.MethodPut {
				res, err := serve(req)
				if err != nil {
					return nil, err
				}
				_ = res.Body.Close()
			}
			return nil, errors.New("lost stop reply and unavailable readback")
		}))
	}
	r := newTestRecord(worker())
	r.State, r.ExecutionBackend, r.Text = task.Accepted, "temporal", "Summarize the data."
	r.SessionID, r.RuntimeEnvironmentID, r.RuntimeRemoteURL = "", "", ""
	r.Workflow.Binding.AgentID = "openai_researcher"
	r.Workflow.Binding.WorkingDirectory = "/workspace"
	r.Workflow.Binding, err = provider.Verify(ctx, r.Workflow.Binding)
	require.NoError(t, err)
	store := &savedExecution{record: r}
	advance := func() {
		t.Helper()
		engine, err := task.NewEngine(store, provider, nil)
		require.NoError(t, err)
		engine.SetExternalWorker(worker())
		require.NoError(t, engine.AdvanceTemporal(ctx, r.Namespace, r.ID))
	}
	advance()
	require.NotEmpty(t, store.record.SessionID)
	advance()
	require.True(t, store.record.ComputeAttempted)
	require.Zero(t, owner.starts)
	advance()
	require.Equal(t, "running", store.record.Worker.State)
	advance()
	require.True(t, store.record.RuntimeConnected)
	require.Empty(t, store.record.SandboxName)
	require.False(t, store.record.ClaimAttempted)
	require.Equal(t, 1, owner.starts)
	original := store.record
	loseStop = true
	store.record.StopRequested = true
	advance()
	require.NotNil(t, executor.ProcessState)
	require.Equal(t, task.Held, store.record.State)
	require.Equal(t, "worker_stop_unconfirmed", store.record.Reason)
	require.Equal(t, original.Worker, store.record.Worker)
	loseStop = false
	advance()
	require.Equal(t, "stopped", store.record.Worker.State)
	advance()
	require.Equal(t, task.Closed, store.record.State)
	require.Equal(t, 1, owner.shutdown)
	require.Equal(t, original.Worker.WorkerID, store.record.Worker.WorkerID)
	require.Greater(t, store.record.Worker.Sequence, original.Worker.Sequence)
	// A delayed start sent before cancellation must observe the stop fence.
	stale := worker()
	identity, err := stale.execution(original)
	require.NoError(t, err)
	endpoint := stale.baseURL.JoinPath("v1", "attempts", identity.Namespace, identity.ExecutionID)
	late, err := stale.request(ctx, http.MethodPut, endpoint, handoff{Execution: identity, Runtime: session{SessionID: original.SessionID, EnvironmentID: original.RuntimeEnvironmentID}})
	require.NoError(t, err)
	require.Equal(t, "stopped", late.State)
	require.Equal(t, store.record.Worker.Sequence, late.Sequence)
	require.Equal(t, 1, owner.starts)
	w := httptest.NewRecorder()
	native.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/fixture/stats", nil))
	var stats sim.Stats
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &stats))
	require.Equal(t, sim.Stats{Creates: 1, Deletes: 1, Cancels: 1, Peak: 1}, stats)
}
