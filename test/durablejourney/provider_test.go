package durablejourney_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/anthropic"
	"github.com/softcane/managed-agent-orchestrator/internal/openai"
	"github.com/softcane/managed-agent-orchestrator/internal/provider"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
)

func newProviderRegistry(t *testing.T, baseURL string, httpClient *http.Client, claudeQueue string) *provider.Registry {
	t.Helper()
	primary, err := openai.New(openai.Config{BaseURL: baseURL, Account: "primary", APIKey: sim.OpenAIKey, HTTPClient: httpClient})
	must(t, err)
	review, err := openai.New(openai.Config{BaseURL: baseURL, Account: "review", APIKey: sim.OpenAIKey + "-review", HTTPClient: httpClient})
	must(t, err)
	claude, err := anthropic.New(anthropic.Config{
		BaseURL: baseURL, Account: "claude", APIKey: sim.ClaudeKey, HTTPClient: httpClient,
		EnvironmentKeys: map[string]string{claudeQueue: sim.ClaudeEnvironmentKey, claudeQueue + "_standby": sim.ClaudeStandbyKey},
	})
	must(t, err)
	registry, err := provider.New([]provider.Account{
		{Provider: "openai", Name: "primary", Runtime: primary},
		{Provider: "openai", Name: "review", Runtime: review},
		{Provider: "anthropic", Name: "claude", Runtime: claude},
	})
	must(t, err)
	return registry
}

func setNativeActivity(ctx context.Context, baseURL string, client *http.Client, session, environment, state string) error {
	_, err := fixtureWireRequest(ctx, baseURL, client, http.MethodPost, "/fixture/native-activity", map[string]string{
		"session": session, "environment_id": environment, "state": state,
	}, http.StatusNoContent)
	return err
}

func fixtureWireRequest(ctx context.Context, baseURL string, client *http.Client, method, path string, payload any, status int) ([]byte, error) {
	var data []byte
	if payload != nil {
		var err error
		data, err = json.Marshal(payload)
		if err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != status {
		return nil, fmt.Errorf("%s %s returned HTTP %d, want %d", method, path, res.StatusCode, status)
	}
	return io.ReadAll(res.Body)
}

type handlerTransport struct{ handler http.Handler }

func (t handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer func() { _ = req.Body.Close() }()
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	recorder := httptest.NewRecorder()
	t.handler.ServeHTTP(recorder, req)
	return recorder.Result(), nil
}

// TestSimulatorProviderWire exercises the same provider registry used by the
// durable journeys without a socket or a Temporal server.
func TestSimulatorProviderWire(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		binding task.Binding
	}{
		{
			name: "OpenAI hosted",
			binding: task.Binding{Provider: "openai", Account: "primary", Mode: task.ProviderHosted,
				AgentID: "openai_researcher", EnvironmentID: "template_researcher"},
		},
		{
			name: "Claude hosted",
			binding: task.Binding{Provider: "anthropic", Account: "claude", Mode: task.ProviderHosted,
				AgentID: "claude_researcher", EnvironmentID: "fixture_cloud"},
		},
		{
			name: "OpenAI customer managed",
			binding: task.Binding{Provider: "openai", Account: "primary", Mode: task.CustomerManaged,
				AgentID: "openai_researcher", WorkingDirectory: "/fixture"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			const baseURL = "https://provider.fixture.invalid"
			native := &sim.Simulator{}
			var acknowledgeDeleteOnly bool
			httpClient := &http.Client{Transport: handlerTransport{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if acknowledgeDeleteOnly && r.Method == http.MethodDelete {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				native.ServeHTTP(w, r)
			})}}
			registry := newProviderRegistry(t, baseURL, httpClient, sim.ClaudeEnvironment)
			binding, err := registry.Verify(ctx, test.binding)
			must(t, err)
			caps := registry.Capabilities(binding)
			if caps.Queue || !caps.Cancellation || !caps.Recovery || caps.CustomerManaged != (binding.Mode == task.CustomerManaged) {
				t.Fatalf("unexpected capabilities for %s: %+v", test.name, caps)
			}
			req := task.CreateRequest{Namespace: "fixture", ParentTaskID: "task-1", TaskID: "attempt-1",
				Text: "Continue with the accepted research summary.", Workflow: task.Workflow{Binding: binding}}
			session, err := registry.Create(ctx, req)
			must(t, err)
			found, present, err := registry.Find(ctx, req)
			must(t, err)
			if !present || found != session {
				t.Fatalf("session recovery returned %+v, want %+v", found, session)
			}

			observation, err := registry.Observe(ctx, req, session.ID, task.Claim{})
			must(t, err)
			if observation.Failed || observation.Connected != (binding.Mode == task.ProviderHosted) {
				t.Fatalf("unexpected state before native execution starts: %+v", observation)
			}
			must(t, setNativeActivity(ctx, baseURL, httpClient, session.ID, session.EnvironmentID, "active"))
			observation, err = registry.Observe(ctx, req, session.ID, task.Claim{})
			must(t, err)
			if !observation.Connected || observation.Failed {
				t.Fatalf("native activity did not establish connection: %+v", observation)
			}

			_, err = fixtureWireRequest(ctx, baseURL, httpClient, http.MethodPost, "/fixture/call", map[string]any{
				"session": session.ID, "call": sim.Call{ID: "read_summary", Name: "workflow_read_result",
					Arguments: map[string]any{"result_id": "accepted-draft"}},
			}, http.StatusOK)
			must(t, err)
			calls, err := registry.ListCalls(ctx, req, session.ID)
			must(t, err)
			if len(calls) != 1 || calls[0].ID != "read_summary" || calls[0].Name != "workflow_read_result" ||
				decode[map[string]string](t, []byte(calls[0].Arguments))["result_id"] != "accepted-draft" {
				t.Fatalf("readback lost tool provenance or input: %+v", calls)
			}
			reply := task.ToolReply{Call: calls[0], Content: `{"brief":"Approved summary"}`}
			must(t, registry.SubmitReply(ctx, req, session.ID, reply))
			confirmed, err := registry.HasReply(ctx, req, session.ID, reply)
			must(t, err)
			if !confirmed {
				t.Fatal("tool reply does not appear in native history")
			}

			unowned := req
			unowned.TaskID = "other-attempt"
			if err := registry.Close(ctx, unowned, session.ID); !errors.Is(err, task.ErrUnknown) {
				t.Fatalf("unowned session close returned %v", err)
			}
			if err := registry.Close(ctx, req, session.ID); !errors.Is(err, task.ErrUnavailable) {
				t.Fatalf("active close returned %v before cleanup readback", err)
			}
			must(t, registry.Close(ctx, req, session.ID))
			must(t, registry.Close(ctx, req, session.ID))
			_, present, err = registry.Find(ctx, req)
			must(t, err)
			if present {
				t.Fatal("closed native session is still listed")
			}

			req.TaskID = "attempt-2"
			failed, err := registry.Create(ctx, req)
			must(t, err)
			must(t, setNativeActivity(ctx, baseURL, httpClient, failed.ID, "", "failed"))
			observation, err = registry.Observe(ctx, req, failed.ID, task.Claim{})
			must(t, err)
			if !observation.Failed {
				t.Fatal("provider did not report native terminal state")
			}
			acknowledgeDeleteOnly = true
			if err := registry.Close(ctx, req, failed.ID); !errors.Is(err, task.ErrUnavailable) {
				t.Fatalf("delete acknowledgement without absence readback returned %v", err)
			}
			acknowledgeDeleteOnly = false
			must(t, registry.Close(ctx, req, failed.ID))

			body, err := fixtureWireRequest(ctx, baseURL, httpClient, http.MethodGet, "/fixture/stats", nil, http.StatusOK)
			must(t, err)
			stats := decode[sim.Stats](t, body)
			if stats.Creates != 2 || stats.Deletes != 2 || stats.Replies != 1 || stats.QueuePolls != 0 || stats.ReusableDeletes != 0 ||
				stats.Cancels+stats.Interrupts != 1 || stats.Cancels == 1 && binding.Provider != "openai" ||
				stats.Interrupts == 1 && binding.Provider != "anthropic" {
				t.Fatalf("unexpected native mutations: %+v", stats)
			}
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func decode[T any](t *testing.T, data []byte) T {
	t.Helper()
	var value T
	must(t, json.Unmarshal(data, &value))
	return value
}
