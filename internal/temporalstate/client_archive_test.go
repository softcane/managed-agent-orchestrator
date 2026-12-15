package temporalstate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
)

type archiveQueryClient struct {
	client.Client
	queries  []Request
	state    *State
	queryErr error
}

func (c *archiveQueryClient) QueryWorkflow(_ context.Context, _, _, _ string, args ...any) (converter.EncodedValue, error) {
	request, ok := args[0].(Request)
	if !ok {
		return nil, task.ErrInvalid
	}
	c.queries = append(c.queries, request)
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	response, err := c.state.read(request)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(response)
	return archiveEncodedResponse(data), err
}

type archiveEncodedResponse []byte

func (r archiveEncodedResponse) HasValue() bool    { return len(r) > 0 }
func (r archiveEncodedResponse) Get(out any) error { return json.Unmarshal(r, out) }

const (
	archiveTestNamespace = "research"
	archiveTestKey       = "admission-1"
	archiveTestResult    = "result-1"
)

func finalArchiveFixture() *State {
	ns, id := archiveTestNamespace, TaskID(archiveTestNamespace, archiveTestKey)
	state := New(graph.Record{ID: id, Namespace: ns, ExecutionBackend: durable.Backend, State: "accepted"}, "original-digest")
	state.Graph.State = "closed"
	state.Graph.Revision = 7
	state.Durable.State = "completed"
	state.Results[archiveTestResult] = graph.Result{
		ID: archiveTestResult, Namespace: ns, TaskID: id, Outcome: "success",
		Outputs: []graph.Output{{Name: "evidence", Content: "original persisted result bytes"}},
	}
	return state
}

func newClientArchive(t *testing.T) (*temporalpayload.Archive, string) {
	t.Helper()
	root := t.TempDir()
	archive, err := temporalpayload.NewArchive(make([]byte, 32), root)
	if err != nil {
		t.Fatal(err)
	}
	return archive, root
}

func publishClientArchive(t *testing.T, archive *temporalpayload.Archive, ns, id string, state *State) {
	t.Helper()
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := archive.Publish(t.Context(), archiveName(ns, id), data); err != nil {
		t.Fatal(err)
	}
}

func TestFinalReadsDoNotNeedRetiredTemporalWorker(t *testing.T) {
	t.Parallel()
	archive, _ := newClientArchive(t)
	state := finalArchiveFixture()
	ns, id := state.Graph.Namespace, state.Graph.ID
	publishClientArchive(t, archive, ns, id, state)
	temporal := &archiveQueryClient{queryErr: errors.New("no poller for pinned version")}
	store := NewClient(temporal, Config{Archive: archive, Namespace: ns})

	record, err := store.Workflows().Get(t.Context(), ns, id)
	if err != nil || record.Revision != 7 || record.State != "closed" {
		t.Fatalf("archived graph = %+v, %v", record, err)
	}
	durableTask, err := store.Durable().Get(t.Context(), ns, id)
	if err != nil || durableTask.State != "completed" {
		t.Fatalf("archived task = %+v, %v", durableTask, err)
	}
	result, err := store.Workflows().Result(t.Context(), ns, id, archiveTestResult)
	if err != nil || len(result.Outputs) != 1 || result.Outputs[0].Content != "original persisted result bytes" {
		t.Fatalf("archived result = %+v, %v", result, err)
	}
	if _, err := store.Workflows().Result(t.Context(), ns, id, "absent"); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("missing result = %v", err)
	}
	receipt, found, err := store.Workflows().Replay(t.Context(), ns, archiveTestKey, state.Digest)
	if err != nil || !found || receipt.ID != id || receipt.State != "accepted" || receipt.Revision != 1 {
		t.Fatalf("original receipt = %+v, %t, %v", receipt, found, err)
	}
	if _, _, err := store.Workflows().Replay(t.Context(), ns, archiveTestKey, "conflicting-digest"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("conflicting archived replay = %v", err)
	}
	records, err := durable.NewService(store.Durable())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := records.Command(t.Context(), ns, id, "owner", "late-command", durable.CommandInput{Kind: "cancel"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("late command mutated final evidence: %v", err)
	}
	if len(temporal.queries) != 0 {
		t.Fatalf("final reads queried a retired pinned run: %v", temporal.queries)
	}
}

func TestLiveReadsWithMissingArchiveAndArchiveCapture(t *testing.T) {
	t.Parallel()
	archive, _ := newClientArchive(t)
	final := finalArchiveFixture()
	ns, id := final.Graph.Namespace, final.Graph.ID
	live := clone(*final)
	live.Graph.State = "running"
	live.Durable.State = durable.Running
	live.Durable.InspectionRetention = true
	live.Graph.Workflow.InspectionRetention = true
	temporal := &archiveQueryClient{state: &live}
	store := NewClient(temporal, Config{Archive: archive, Namespace: ns})
	r, err := store.Workflows().Get(t.Context(), ns, id)
	if err != nil || r.State != "running" {
		t.Fatalf("live task with missing archive was inaccessible: %+v, %v", r, err)
	}
	publishClientArchive(t, archive, ns, id, final)
	r, err = store.Workflows().Get(WithTask(t.Context(), ns, id), ns, id)
	if err != nil || r.State != "running" {
		t.Fatalf("activity read consumed final archive: %+v, %v", r, err)
	}
	if err := store.ArchiveTask(t.Context(), ns, id); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("capture used archived state instead of current inspection state: %v", err)
	}
	if len(temporal.queries) != 3 || temporal.queries[2].Kind != "state" {
		t.Fatalf("expected two live graph reads and live capture, got %v", temporal.queries)
	}
}

func TestInvalidFinalArchiveFailsClosed(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*State)
	}{
		{name: "corrupt ciphertext"},
		{name: "wrong task", mutate: func(state *State) { state.Graph.ID = "another-task" }},
		{name: "wrong namespace", mutate: func(state *State) { state.Durable.Namespace = "another-namespace" }},
		{name: "wrong result scope", mutate: func(state *State) {
			result := state.Results[archiveTestResult]
			result.TaskID = "another-task"
			state.Results[archiveTestResult] = result
		}},
		{name: "still retained", mutate: func(state *State) {
			state.Graph.Members = []graph.Member{{State: task.Closed, ResourcesRetained: true}}
		}},
		{name: "unpurged inspection", mutate: func(state *State) {
			state.Graph.Workflow.InspectionRetention = true
			state.Durable.InspectionRetention = true
		}},
		{name: "not terminal", mutate: func(state *State) { state.Durable.State = durable.Running }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			archive, root := newClientArchive(t)
			state := finalArchiveFixture()
			ns, id := state.Graph.Namespace, state.Graph.ID
			if tt.mutate == nil {
				if err := os.WriteFile(filepath.Join(root, "named", archiveName(ns, id)), []byte("not encrypted"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				tt.mutate(state)
				publishClientArchive(t, archive, ns, id, state)
			}
			temporal := &archiveQueryClient{queryErr: errors.New("unexpected fallback")}
			store := NewClient(temporal, Config{Archive: archive, Namespace: ns})
			if _, err := store.Workflows().Get(t.Context(), ns, id); !errors.Is(err, task.ErrUnavailable) {
				t.Fatalf("invalid archive read returned %v", err)
			}
			if _, err := store.Workflows().Get(t.Context(), "wrong-namespace", id); !errors.Is(err, task.ErrNotFound) {
				t.Fatalf("wrong request namespace returned %v", err)
			}
			if len(temporal.queries) != 0 {
				t.Fatal("invalid archive triggered query fallback")
			}
		})
	}
}
