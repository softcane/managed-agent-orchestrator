package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type createFailureEvidence interface {
	error
	CreateFailure() (stage string, status int, category string, definitelyNotCreated bool)
}

func assertCreateFailure(t *testing.T, err, wantErr error, wantStage string, wantStatus int, wantCategory string, wantDefinite bool) {
	t.Helper()
	var evidence createFailureEvidence
	if !errors.Is(err, wantErr) || !errors.As(err, &evidence) {
		t.Fatalf("create error = %v, want typed evidence and %v", err, wantErr)
	}
	stage, status, category, definite := evidence.CreateFailure()
	if stage != wantStage || status != wantStatus || category != wantCategory || definite != wantDefinite {
		t.Fatalf("create evidence = (%s, %d, %s, %t), want (%s, %d, %s, %t)",
			stage, status, category, definite, wantStage, wantStatus, wantCategory, wantDefinite)
	}
	if strings.Contains(err.Error(), "must-not-return") {
		t.Fatal("create diagnostics expose provider content")
	}
}

func TestCreateHTTPFailureEvidence(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		code     string
		param    string
		wantErr  error
		want     string
		definite bool
	}{
		{name: "invalid field", status: 400, param: "agent.tools[0].must-not-return", wantErr: task.ErrInvalid, want: "invalid_request_agent_tools", definite: true},
		{name: "untrusted categorization", status: 400, code: "must-not-return", param: "must-not-return", wantErr: task.ErrInvalid, want: "invalid_request", definite: true},
		{name: "authentication", status: 401, code: "invalid_api_key", wantErr: task.ErrUnavailable, want: "invalid_api_key", definite: true},
		{name: "permission", status: 403, wantErr: task.ErrUnavailable, want: "forbidden", definite: true},
		{name: "missing resource", status: 404, wantErr: task.ErrNotFound, want: "not_found", definite: true},
		{name: "unprocessable", status: 422, param: "environment.workspace_directory", wantErr: task.ErrInvalid, want: "invalid_request_workspace_directory", definite: true},
		{name: "redirect", status: 302, wantErr: task.ErrUnknown, want: "unexpected_http_status"},
		{name: "timeout", status: 408, wantErr: task.ErrUnknown, want: "request_timeout"},
		{name: "conflict", status: 409, wantErr: task.ErrUnknown, want: "conflict"},
		{name: "rate limited", status: 429, wantErr: task.ErrUnavailable, want: "rate_limited"},
		{name: "key spend limit", status: 429, code: "api_key_spend_limit_exceeded", wantErr: task.ErrUnavailable, want: "api_key_spend_limit_exceeded"},
		{name: "project spend limit", status: 429, code: "project_spend_limit_exceeded", wantErr: task.ErrUnavailable, want: "project_spend_limit_exceeded"},
		{name: "organization spend limit", status: 429, code: "organization_spend_limit_exceeded", wantErr: task.ErrUnavailable, want: "organization_spend_limit_exceeded"},
		{name: "server failure", status: 503, wantErr: task.ErrUnknown, want: "server_error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture, client := newFixture(t)
			req := fixtureRequest(t, client, task.ProviderHosted)
			fixture.expect(
				wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
				wireStep{method: http.MethodPost, path: sessionsPath, status: tt.status,
					body: map[string]any{"error": map[string]string{
						"message": "must-not-return", "code": tt.code, "param": tt.param, "type": "must-not-return",
					}}},
			)
			_, err := client.Create(t.Context(), req)
			assertCreateFailure(t, err, tt.wantErr, "dispatch", tt.status, tt.want, tt.definite)
		})
	}
}

func TestCreatePreparationFailureEvidence(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	invalid := req
	invalid.Text = ""
	_, err := client.Create(t.Context(), invalid)
	assertCreateFailure(t, err, task.ErrInvalid, "validate_request", 0, "missing_input", true)
	invalid = req
	invalid.Workflow.Binding.AgentID = ""
	_, err = client.Create(t.Context(), invalid)
	assertCreateFailure(t, err, task.ErrInvalid, "validate_request", 0, "invalid_binding", true)

	fixture.expect(wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, status: http.StatusServiceUnavailable})
	_, err = client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrUnavailable, "read_agent", 503, "server_error", true)

	changed := savedAgent()
	changed.Model = "must-not-return"
	fixture.expect(wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: changed})
	_, err = client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrConflict, "prepare_request", 0, "saved_agent_changed", true)
}

func TestCreateForbiddenModelAccessEvidence(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, status: http.StatusForbidden,
			body: map[string]any{"error": map[string]string{
				"code": "forbidden", "type": "forbidden", "message": "Your project does not have access to model must-not-return.",
			}}},
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, status: http.StatusForbidden,
			body: map[string]any{"error": map[string]string{
				"code": "forbidden", "type": "forbidden", "message": "This operation requires read access to model must-not-return.",
			}}},
	)
	_, err := client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrUnavailable, "dispatch", 403, "model_access_denied", true)
	_, err = client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrUnavailable, "dispatch", 403, "model_read_required", true)
}

func TestCreateSuccessResponseDoesNotProveAbsence(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, status: http.StatusCreated},
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, status: http.StatusCreated, body: map[string]string{"id": fixtureSession}},
	)
	_, err := client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrUnknown, "dispatch", 201, "response_decode_error", false)
	_, err = client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrUnknown, "verify_response", 201, "ownership_unverified", false)
}

type createTransportFunc func(*http.Request) (*http.Response, error)

func (f createTransportFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestCreateTransportFailureIsAmbiguous(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	fixture.expect(wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()})
	transport := client.httpClient.Transport
	client.httpClient.Transport = createTransportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPost {
			return nil, errors.New("must-not-return")
		}
		return transport.RoundTrip(req)
	})
	_, err := client.Create(t.Context(), req)
	assertCreateFailure(t, err, task.ErrUnknown, "dispatch", 0, "transport_error", false)
}

func TestCreateCanceledBeforeDispatch(t *testing.T) {
	_, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	agent, err := json.Marshal(savedAgent())
	if err != nil {
		t.Fatal(err)
	}
	client.httpClient.Transport = createTransportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet {
			t.Fatal("canceled create must not dispatch its POST")
		}
		cancel()
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(agent)), Header: make(http.Header)}, nil
	})
	_, err = client.Create(ctx, req)
	assertCreateFailure(t, err, task.ErrUnknown, "dispatch", 0, "context_canceled", true)
}
