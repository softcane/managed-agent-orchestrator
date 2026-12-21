package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers/legacy"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestOpenAPIContract(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.Validate(t.Context(), openapi3.EnableSchemaFormatValidation()); err != nil {
		t.Fatal(err)
	}
	if len(doc.Security) != 0 {
		t.Fatal("authentication must be deployment-owned")
	}
	router, err := legacy.NewRouter(doc)
	if err != nil {
		t.Fatal(err)
	}
	store := &httpJourneyStore{tasks: make(map[string]durable.Task)}
	records, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	graph := &httpJourneyGraph{store: store}
	ready := false
	handler, err := NewDurable(graph, records, DurableConfig{
		Namespace: "research",
		Ready: func(context.Context) bool {
			return ready
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	const (
		collection = "/v1/namespaces/research/tasks"
		item       = collection + "/task-http-1"
		owner      = "owner-token"
	)
	run := func(method, path, body, token, key string, status int, verifyRequest, requestValid bool) []byte {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		route, params, err := router.FindRoute(req)
		if err != nil {
			t.Fatalf("undocumented operation %s %s: %v", method, path, err)
		}
		input := &openapi3filter.RequestValidationInput{
			Request: req, PathParams: params, Route: route,
			Options: &openapi3filter.Options{
				// The actual handler below checks tokens and ownership.
				AuthenticationFunc:  openapi3filter.NoopAuthenticationFunc,
				SkipSettingDefaults: true,
			},
		}
		if verifyRequest {
			err := openapi3filter.ValidateRequest(t.Context(), input)
			if requestValid != (err == nil) {
				t.Fatalf("%s %s request validity = %t, want %t: %v", method, path, err == nil, requestValid, err)
			}
			req.Body = httptest.NewRequest(method, path, strings.NewReader(body)).Body
		}
		writer := httptest.NewRecorder()
		handler.ServeHTTP(writer, req)
		if writer.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, writer.Code, status, writer.Body.String())
		}
		output := &openapi3filter.ResponseValidationInput{
			RequestValidationInput: input,
			Status:                 writer.Code, Header: writer.Header(),
			Options: &openapi3filter.Options{IncludeResponseStatus: true},
		}
		if err := openapi3filter.ValidateResponse(t.Context(), output.SetBodyBytes(writer.Body.Bytes())); err != nil {
			t.Fatalf("%s %s response: %v", method, path, err)
		}
		return writer.Body.Bytes()
	}

	run(http.MethodGet, "/healthz", "", "", "", http.StatusOK, true, true)
	run(http.MethodGet, "/readyz", "", "", "", http.StatusServiceUnavailable, true, true)
	ready = true
	run(http.MethodGet, "/readyz", "", "", "", http.StatusOK, true, true)
	submit := `{"checkout":[],"workflow":"repair","goal":"Fix parser","repositories":{"project":{"url":"https://github.com/acme/project.git","ref":"main","access":"read"},"notes":{"url":"https://github.com/acme/notes.git","ref":"research","access":"read"}},"work_board":{"repository":"notes","path":"tasks/parser"},"acceptance":["Preserve whitespace"]}`
	saved := run(http.MethodPost, collection, submit, owner, "submit-1", http.StatusAccepted, true, true)
	if len(graph.input.Repositories) != 2 || graph.input.Repositories["notes"].Ref != "research" || graph.input.WorkBoard == nil || graph.input.WorkBoard.Repository != "notes" {
		t.Fatal("HTTP request lost named repositories or shared board")
	}
	run(http.MethodPost, collection, `{"checkout":[],"workflow":"repair","goal":"Fix parser","repository":{"url":"https://github.com/acme/project.git","ref":"main"}}`, owner, "old-api", http.StatusBadRequest, true, false)
	replay := run(http.MethodPost, collection, submit, owner, "submit-1", http.StatusAccepted, true, true)
	if !bytes.Equal(saved, replay) {
		t.Fatal("submission replay changed the saved receipt")
	}
	run(http.MethodPost, collection, `{"checkout":[],"workflow":"repair","goal":"Changed"}`, owner, "submit-1", http.StatusConflict, true, true)
	run(http.MethodPost, collection, `{"checkout":[],"workflow":"repair","goal":"Fix parser","actor":"forged"}`, owner, "submit-2", http.StatusBadRequest, true, false)
	run(http.MethodPost, collection, `{"checkout":[],"workflow":"repair","goal":"Fix parser","repositories":{"project":{"url":"https://github.com/acme/project.git","ref":"main","password":"forged","access":"read"}}}`, owner, "submit-2", http.StatusBadRequest, true, false)
	run(http.MethodPost, collection, submit, owner, "", http.StatusBadRequest, true, false)
	run(http.MethodPost, collection, submit+strings.Repeat(" ", maxStartBody), owner, "submit-large", http.StatusRequestEntityTooLarge, false, false)
	run(http.MethodGet, item, "", "", "", http.StatusOK, true, true)
	run(http.MethodGet, item, "", "other-token", "", http.StatusOK, true, true)
	run(http.MethodGet, "/v1/namespaces/other/tasks/task-http-1", "", owner, "", http.StatusNotFound, true, true)
	run(http.MethodGet, item, "", owner, "", http.StatusOK, true, true)

	now := time.Now().UTC()
	graph.record.Revision = 7
	graph.record.Deadline = now.Add(time.Hour)
	graph.record.Members = []workflow.Member{{
		ID: "coordinator", ExecutionID: "execution-new", Attempt: 2,
		Role: "coordinator", State: task.Running, Workflow: task.Workflow{
			Binding: task.Binding{Provider: "openai", Account: "fixture", AgentID: "agent", ProviderConfig: "private-config"},
		},
		PriorExecutions: []workflow.ExecutionRef{{
			ID: "execution-original", Attempt: 1,
			CreateFailure:    &task.SessionCreateFailure{Stage: "dispatch", Category: "transport_error"},
			ClaimObservation: &task.PollObservation{Received: true, SecretPresent: true},
		}},
	}}
	graph.record.Deliveries = []workflow.Delivery{{
		ID: "message", SenderID: "coordinator", RecipientID: "coordinator",
		Message: task.Message{Text: "private transport body"},
	}}
	graph.record.Results = []workflow.ResultRef{
		{ID: "result-a", MemberID: "coordinator", Role: "coordinator", Outcome: "success"},
		{ID: "result-b", MemberID: "coordinator", Role: "coordinator", Outcome: "success"},
	}
	graph.result = workflow.Result{
		ID: "result-a", TaskID: "task-http-1", MemberID: "coordinator", Role: "coordinator", Outcome: "success",
		Outputs:      []workflow.Output{{Name: "report", Kind: "text", Content: "Original report", SHA256: "digest"}},
		CompleteTask: true, Repositories: map[string]task.RepositoryCommit{"project": {Commit: strings.Repeat("a", 40), Ref: "refs/heads/mao/task/project"}, "notes": {Commit: strings.Repeat("b", 40), Ref: "refs/heads/mao/task/notes"}},
		CreatedAt: now,
	}
	if err := records.RegisterWork(t.Context(), "research", "task-http-1", "coordinator", "coordinator", "execution-original", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := records.SavePlan(t.Context(), "research", "task-http-1", "coordinator", 1, durable.Plan{ID: "plan-a", Text: "Review the parser"}); err != nil {
		t.Fatal(err)
	}
	answer := `{"kind":"answer","question_id":"question-1","text":"Use the strict parser"}`
	command := run(http.MethodPost, item+"/commands", answer, owner, "answer-1", http.StatusAccepted, true, true)
	if replay := run(http.MethodPost, item+"/commands", answer, owner, "answer-1", http.StatusAccepted, true, true); !bytes.Equal(replay, command) {
		t.Fatal("command replay changed the saved receipt")
	}
	run(http.MethodPost, item+"/commands", `{"kind":"pause","text":"unexpected"}`, owner, "pause-1", http.StatusBadRequest, true, false)
	run(http.MethodPost, item+"/commands", `{"kind":"pause"}`, owner, "pause-1", http.StatusAccepted, true, true)
	run(http.MethodGet, item, "", owner, "", http.StatusOK, true, true)
	run(http.MethodGet, item+"/results/result-a", "", owner, "", http.StatusOK, true, true)
	run(http.MethodGet, item+"/results/missing", "", owner, "", http.StatusNotFound, true, true)
	for _, path := range []string{
		"/plan", "/questions", "/commands", "/audit",
	} {
		run(http.MethodGet, item+path, "", owner, "", http.StatusOK, true, true)
	}
	for _, tc := range []struct {
		query      string
		itemCount  int
		offset     int
		nextOffset *int
	}{
		{"?limit=1", 1, 0, new(1)},
		{"?offset=1", 1, 1, nil},
		{"?offset=9", 0, 9, nil},
	} {
		raw := run(http.MethodGet, item+"/results"+tc.query, "", owner, "", http.StatusOK, true, true)
		var page struct {
			Items      []workflow.ResultRef `json:"items"`
			Offset     int                  `json:"offset"`
			NextOffset *int                 `json:"next_offset"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatal(err)
		}
		if page.Items == nil || len(page.Items) != tc.itemCount || page.Offset != tc.offset ||
			(page.NextOffset == nil) != (tc.nextOffset == nil) ||
			page.NextOffset != nil && *page.NextOffset != *tc.nextOffset {
			t.Fatalf("unexpected page for %s: %s", tc.query, raw)
		}
	}
	run(http.MethodGet, item+"/results?limit=0", "", owner, "", http.StatusBadRequest, true, false)

	const taskSpecPath = "/v1/namespaces/{namespace}/tasks"
	for _, tc := range []struct {
		actual, template string
		status           int
	}{
		{collection, taskSpecPath, http.StatusMethodNotAllowed},
		{item + "/watch", taskSpecPath + "/{id}/watch", http.StatusNotFound},
		{item + "/download", taskSpecPath + "/{id}/download", http.StatusNotFound},
	} {
		if entry := doc.Paths.Value(tc.template); entry != nil && entry.Get != nil {
			t.Fatalf("the specification advertises absent GET %s", tc.template)
		}
		writer := httptest.NewRecorder()
		handler.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, tc.actual, nil))
		if writer.Code != tc.status {
			t.Fatalf("GET %s returned %d, want %d", tc.actual, writer.Code, tc.status)
		}
	}
}
