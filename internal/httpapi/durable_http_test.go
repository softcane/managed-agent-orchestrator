package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type httpJourneyStore struct {
	mu    sync.Mutex
	tasks map[string]durable.Task
}

func (s *httpJourneyStore) Get(_ context.Context, ns, id string) (durable.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[ns+"/"+id]
	if !ok {
		return durable.Task{}, task.ErrNotFound
	}
	return copyTask(t), nil
}
func (s *httpJourneyStore) Save(_ context.Context, t durable.Task, expected int64) (durable.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.tasks[t.Namespace+"/"+t.ID]
	if !ok {
		return durable.Task{}, task.ErrNotFound
	}
	if old.Revision != expected {
		return durable.Task{}, task.ErrConflict
	}
	t.Revision = expected + 1
	s.tasks[t.Namespace+"/"+t.ID] = copyTask(t)
	return t, nil
}
func copyTask(t durable.Task) durable.Task {
	raw, _ := json.Marshal(t)
	var clone durable.Task
	_ = json.Unmarshal(raw, &clone)
	return clone
}

type httpJourneyGraph struct {
	store  *httpJourneyStore
	mu     sync.Mutex
	input  task.Input
	key    string
	actor  string
	record workflow.Record
	result workflow.Result
}

func (g *httpJourneyGraph) StartTemporal(_ context.Context, ns, key, actor string, input task.Input) (workflow.Record, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.record.ID != "" {
		if key != g.key || actor != g.actor || !reflect.DeepEqual(input, g.input) {
			return workflow.Record{}, false, task.ErrConflict
		}
		return g.record, false, nil
	}
	now := time.Now().UTC()
	g.input = input
	g.key = key
	g.actor = actor
	g.record = workflow.Record{ID: "task-http-1", Namespace: ns, CreatedAt: now, CallerIdentity: actor}
	g.store.mu.Lock()
	g.store.tasks[ns+"/"+g.record.ID] = durable.Task{ID: g.record.ID, Namespace: ns, Backend: durable.Backend, Revision: 1, State: "running", DesiredState: durable.Running, ContractVersion: task.DeadlineContract, Deadline: now.Add(time.Hour), CreatedAt: now, Questions: []durable.Question{{ID: "question-1", Text: "Use the strict parser?", MemberID: "coordinator", CreatedAt: now}}}
	g.store.mu.Unlock()
	return g.record, true, nil
}
func (g *httpJourneyGraph) Get(_ context.Context, ns, id string) (workflow.Record, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.record.Namespace != ns || g.record.ID != id {
		return workflow.Record{}, task.ErrNotFound
	}
	return g.record, nil
}
func (g *httpJourneyGraph) GetResult(_ context.Context, ns, id, resultID string) (workflow.Result, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.record.Namespace != ns || g.record.ID != id || g.result.ID != resultID {
		return workflow.Result{}, task.ErrNotFound
	}
	return g.result, nil
}

func newHTTPJourneyFixture(t *testing.T) (*httptest.Server, *durable.Service, *httpJourneyStore) {
	t.Helper()
	store := &httpJourneyStore{tasks: make(map[string]durable.Task)}
	records, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := NewDurable(&httpJourneyGraph{store: store}, records, DurableConfig{Namespace: "research"})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, records, store
}

// TestHTTPAPIJourney exercises the HTTP and durable command paths with
// simulated admission and delivery and an in-memory backing store.
func TestHTTPAPIJourney(t *testing.T) {
	server, records, store := newHTTPJourneyFixture(t)
	const tasksPath = "/v1/namespaces/research/tasks"
	const taskPath = tasksPath + "/task-http-1"
	evidence := make(map[string]json.RawMessage)
	invoke := func(label, method, path, requestID, body string, status int) []byte {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer fixture-token")
		if method == http.MethodPost {
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", requestID)
		}
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		defer func() { _ = response.Body.Close() }()
		raw, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatalf("%s: read response: %v", label, err)
		}
		if response.StatusCode != status || !json.Valid(raw) {
			t.Fatalf("%s: unexpected HTTP %d response: %s", label, response.StatusCode, raw)
		}
		evidence[label] = bytes.Clone(raw)
		return raw
	}
	first := invoke("submit", http.MethodPost, tasksPath, "submit-1", `{"checkout":[],"workflow":"repair","goal":"Fix parser"}`, http.StatusAccepted)
	replay := invoke("submit-replay", http.MethodPost, tasksPath, "submit-1", `{"goal":"Fix parser","workflow":"repair","checkout":[]}`, http.StatusAccepted)
	if !bytes.Equal(first, replay) {
		t.Fatal("submission replay changed original receipt")
	}
	invoke("questions", http.MethodGet, taskPath+"/questions", "", "", http.StatusOK)
	answer := invoke("answer", http.MethodPost, taskPath+"/commands", "answer-1",
		`{"kind":"answer","question_id":"question-1","text":"Use strict parsing"}`, http.StatusAccepted)
	var receipt durable.Receipt
	if err := json.Unmarshal(answer, &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.State != durable.Saved || receipt.Actor != "external" {
		t.Fatalf("incorrect receipt %#v", receipt)
	}
	// A separate service instance reads the same persisted question and command.
	restarted, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.ApplyCommand(t.Context(), "research", "task-http-1", receipt.ID); err != nil {
		t.Fatal(err)
	}
	duplicate := invoke("answer-replay", http.MethodPost, taskPath+"/commands", "answer-1",
		`{"text":"Use strict parsing","kind":"answer","question_id":"question-1"}`, http.StatusAccepted)
	if !bytes.Equal(answer, duplicate) {
		t.Fatal("command replay changed original receipt")
	}
	stateRaw := invoke("status", http.MethodGet, taskPath, "", "", http.StatusOK)
	var state durableStatus
	if err := json.Unmarshal(stateRaw, &state); err != nil {
		t.Fatal(err)
	}
	const wantWorkflowID = "mao-583f77f95a85155e90d4ccecad0ef06f79138d3ff23bf9aa7c6285e820cf9d61"
	if state.TemporalWorkflowID != wantWorkflowID {
		t.Fatalf("Temporal workflow ID=%q, want %q", state.TemporalWorkflowID, wantWorkflowID)
	}
	if len(state.Questions) != 1 || len(state.Commands) != 1 ||
		state.Questions[0].AnsweredBy != "external" || state.Questions[0].CommandID != receipt.ID ||
		state.Commands[0].State != durable.Applied {
		t.Fatalf("correlation/application lost %#v", state)
	}
	pause := invoke("pause", http.MethodPost, taskPath+"/commands", "pause-1", `{"kind":"pause"}`, http.StatusAccepted)
	if err := json.Unmarshal(pause, &receipt); err != nil {
		t.Fatal(err)
	}
	current, err := records.Get(t.Context(), "research", "task-http-1")
	if err != nil {
		t.Fatal(err)
	}
	if current.DesiredState != durable.Paused || len(current.Commands) != 2 || current.Commands[1].State != durable.Saved {
		t.Fatal("pause guard or saved state absent")
	}
	invoke("commands", http.MethodGet, taskPath+"/commands", "", "", http.StatusOK)
	root := os.Getenv("ORCHESTRATOR_HTTP_EVIDENCE_DIR")
	if root != "" {
		if err := os.MkdirAll(root, 0700); err != nil {
			t.Fatal(err)
		}
		dir, err := os.MkdirTemp(root, "http-")
		if err != nil {
			t.Fatal(err)
		}
		for label, raw := range evidence {
			if err := os.WriteFile(filepath.Join(dir, label+".json"), raw, 0600); err != nil {
				t.Fatal(err)
			}
		}
		summary := []byte("The journey sends direct HTTP requests to a disposable listener with an in-memory backing store and simulated admission and delivery. It verifies caller attribution, immutable receipts and durable command replay.\n")
		if err := os.WriteFile(filepath.Join(dir, "scope.txt"), summary, 0600); err != nil {
			t.Fatal(err)
		}
		t.Logf("retained HTTP evidence: %s", dir)
	}
}

func TestDurableNamespaceAndStrictFields(t *testing.T) {
	server, _, store := newHTTPJourneyFixture(t)
	tests := []struct {
		name, path, token, body string
		want                    int
	}{
		{"cross namespace", "/v1/namespaces/other/tasks", "fixture-token", `{"checkout":[],"workflow":"repair","goal":"fix"}`, 404},
		{"spoof actor", "/v1/namespaces/research/tasks", "fixture-token", `{"checkout":[],"workflow":"repair","goal":"fix","actor":"admin"}`, 400},
		{"duplicate goal", "/v1/namespaces/research/tasks", "fixture-token", `{"checkout":[],"workflow":"repair","goal":"fix","goal":"other"}`, 400},
		{"duplicate repository", "/v1/namespaces/research/tasks", "fixture-token", `{"checkout":[],"workflow":"repair","goal":"fix","repositories":{"project":{"url":"https://github.com/acme/project.git","ref":"main"},"project":{"url":"https://github.com/acme/other.git","ref":"main"}}}`, 400},
		{"wrong case", "/v1/namespaces/research/tasks", "fixture-token", `{"Workflow":"repair","goal":"fix"}`, 400},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+tt.path, strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+tt.token)
			req.Header.Set("Idempotency-Key", "request")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = res.Body.Close() }()
			if res.StatusCode != tt.want {
				t.Fatalf("got %d want %d", res.StatusCode, tt.want)
			}
		})
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.tasks) != 0 {
		t.Fatal("rejected request reached admission")
	}
}

func TestDurablePublicEvidenceRedactsRuntime(t *testing.T) {
	store := &httpJourneyStore{tasks: map[string]durable.Task{"research/task-1": {ID: "task-1", Namespace: "research"}}}
	records, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	graph := &httpJourneyGraph{store: store, record: workflow.Record{ID: "task-1", Namespace: "research", Revision: 7, CallerIdentity: "caller",
		Members: []workflow.Member{{ID: "member-1", Workflow: task.Workflow{Binding: task.Binding{ProviderConfig: "sensitive-provider-config", RuntimeScope: "private-scope", CredentialRef: task.SecretReference{Name: "credential-name"}}}}},
	}}
	handler, err := NewDurable(graph, records, DurableConfig{Namespace: "research"})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/namespaces/research/tasks/task-1"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer token")
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		if recorder.Code != http.StatusOK {
			t.Fatal(recorder.Code)
		}
		body := recorder.Body.String()
		for _, secret := range []string{"sensitive-provider-config", "private-scope", "credential-name"} {
			if strings.Contains(body, secret) {
				t.Fatal("runtime secret exposed")
			}
		}

	}
}

func TestDurableCollectionPagination(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/questions?offset=1&limit=1", nil)
	response := httptest.NewRecorder()
	writeDurablePage(response, request, []string{"first", "second", "third"})
	var page struct {
		Items []string `json:"items"`
		Next  *int     `json:"next_offset"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(page.Items, []string{"second"}) || page.Next == nil || *page.Next != 2 {
		t.Fatalf("unexpected page %s", response.Body.String())
	}
	for _, query := range []string{"limit=0", "limit=1001", "offset=-1", "offset=0&offset=1"} {
		response := httptest.NewRecorder()
		writeDurablePage(response, httptest.NewRequest(http.MethodGet, "/questions?"+query, nil), []string{"a"})
		if response.Code != http.StatusBadRequest {
			t.Fatalf("accepted %s", query)
		}
	}
}

func TestAPIWithoutAuthentication(t *testing.T) {
	store := &httpJourneyStore{tasks: map[string]durable.Task{"research/task-owned": {ID: "task-owned", Namespace: "research", DesiredState: durable.Running}}}
	records, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	graph := &httpJourneyGraph{store: store, record: workflow.Record{ID: "task-owned", Namespace: "research"}}
	handler, err := NewDurable(graph, records, DurableConfig{Namespace: "research"})
	if err != nil {
		t.Fatal(err)
	}
	for _, header := range []string{"", "Bearer deployment-owned-token", "Basic ignored"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/namespaces/research/tasks/task-owned", nil)
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != http.StatusOK {
			t.Fatalf("authentication unexpectedly required: %d", response.Code)
		}
	}
}
