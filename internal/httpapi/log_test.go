package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type untrustedErrorGraph struct{ *httpJourneyGraph }

func (g untrustedErrorGraph) Get(ctx context.Context, ns, id string) (workflow.Record, error) {
	if id != "task-http-1" {
		return workflow.Record{}, errors.New("https://provider.example/private-error")
	}
	return g.httpJourneyGraph.Get(ctx, ns, id)
}

func TestRequestLogsSafeEvents(t *testing.T) {
	t.Parallel()

	const (
		taskURL      = "/v1/namespaces/research/tasks"
		secretGoal   = "sensitive-fixture-prompt"
		secretHeader = "synthetic-api-key"
		secretKey    = "fixture-idempotency-secret"
		secretPath   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	var logs bytes.Buffer
	store := &httpJourneyStore{tasks: make(map[string]durable.Task)}
	records, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	graph := untrustedErrorGraph{&httpJourneyGraph{store: store}}
	handler, err := NewDurable(graph, records, DurableConfig{
		Namespace: "research", Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	request := func(method, path, body string, status int) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secretHeader)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", secretKey)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, response.Code, status)
		}
	}

	request(http.MethodPost, taskURL, `{"checkout":[],"workflow":"repair","goal":"`+secretGoal+`"}`, http.StatusAccepted)
	request(http.MethodPost, taskURL, `{"checkout":[],"workflow":"repair","goal":"`+secretGoal+`"}`, http.StatusAccepted)
	request(http.MethodPost, taskURL+"/task-http-1/commands", `{"kind":"pause"}`, http.StatusAccepted)
	request(http.MethodGet, taskURL+"/task-http-1", "", http.StatusOK)
	request(http.MethodGet, taskURL+"/team-"+secretPath+"?token="+secretHeader, "", http.StatusInternalServerError)

	for _, secret := range []string{secretGoal, secretHeader, secretKey, secretPath, "https://provider.example/private-error"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatal("HTTP diagnostics exposed a synthetic secret")
		}
	}
	var events []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	if len(events) != 4 {
		t.Fatalf("got %d HTTP events, want 4", len(events))
	}
	if events[0]["msg"] != "task_accepted" || events[0]["replay"] != false ||
		events[1]["msg"] != "task_accepted" || events[1]["replay"] != true ||
		events[2]["msg"] != "command_accepted" || events[2]["command_kind"] != "pause" ||
		events[3]["msg"] != "http_request_failed" || events[3]["reason"] != "internal_error" ||
		events[3]["route"] != "GET /v1/namespaces/{namespace}/tasks/{id}" {
		t.Fatalf("incorrect HTTP diagnostic events: %v", events)
	}
}

var _ TemporalTeamService = untrustedErrorGraph{}
