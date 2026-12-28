package openai

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	fixtureAgent       = "agent_fixture"
	fixtureEnvironment = "env_fixture"
	fixtureTemplate    = "envtpl_fixture"
	fixtureSession     = "sess_fixture"
	fixtureTurn        = "turn_fixture"
	fixtureCall        = "call_fixture"
)

type wireStep struct {
	method string
	path   string
	status int
	body   any
	check  func(*http.Request)
}

type wireFixture struct {
	t     *testing.T
	mu    sync.Mutex
	steps []wireStep
}

func newFixture(t *testing.T) (*wireFixture, *Client) {
	t.Helper()
	fixture := &wireFixture{t: t}
	server := httptest.NewServer(http.HandlerFunc(fixture.serveHTTP))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		if len(fixture.steps) != 0 {
			t.Errorf("%d expected simulated requests were missing", len(fixture.steps))
		}
	})
	client, err := New(Config{
		BaseURL: server.URL, Account: "fixture-account", APIKey: "fixture-key",
		OrganizationID: "org_fixture", ProjectID: "proj_fixture", HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return fixture, client
}

func (f *wireFixture) expect(steps ...wireStep) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.steps = append(f.steps, steps...)
}

func (f *wireFixture) serveHTTP(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.steps) == 0 {
		f.t.Errorf("unexpected simulated request %s %s", req.Method, req.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	step := f.steps[0]
	f.steps = f.steps[1:]
	if req.Method != step.method || req.URL.Path != step.path {
		f.t.Errorf("request %s %s, want %s %s", req.Method, req.URL.Path, step.method, step.path)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	for name, value := range map[string]string{
		"Authorization": "Bearer fixture-key", "OpenAI-Beta": "agents=v1",
		"OpenAI-Organization": "org_fixture", "OpenAI-Project": "proj_fixture",
	} {
		if req.Header.Get(name) != value {
			f.t.Errorf("unexpected %s header", name)
		}
	}
	if step.check != nil {
		step.check(req)
	}
	status := step.status
	if status == 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if step.body != nil {
		if err := json.NewEncoder(w).Encode(step.body); err != nil {
			f.t.Error(err)
		}
	}
}

func fixtureBinding(mode string) task.Binding {
	binding := task.Binding{Provider: providerName, Account: "fixture-account", AgentID: fixtureAgent, Mode: mode}
	if mode == task.ProviderHosted {
		binding.EnvironmentID = fixtureTemplate
		binding.ContainerSize = "small"
		binding.Review = "auto_review"
	} else {
		binding.WorkingDirectory = "/fixture"
	}
	return binding
}

func savedAgent() agentResource {
	return agentResource{
		ID: fixtureAgent, Object: "agent", Instructions: "Original configuration stays active.",
		agentOverrides: agentOverrides{
			Model: "fixture-model", ServiceTier: "flex",
			Tools:     []json.RawMessage{json.RawMessage(`{"type":"web_search","mode":"cached"}`)},
			Reasoning: json.RawMessage(`{"effort":"low"}`),
		},
	}
}

func fixtureRequest(t *testing.T, c *Client, mode string) task.CreateRequest {
	t.Helper()
	binding := fixtureBinding(mode)
	binding.RuntimeScope = c.runtimeScope
	stored, err := snapshot(savedAgent())
	if err != nil {
		t.Fatal(err)
	}
	binding.ProviderConfig = stored
	return task.CreateRequest{
		TaskID: "assignment-fixture", ParentTaskID: "task-fixture", Namespace: "testing",
		Workflow: task.Workflow{Binding: binding, Instructions: "Coordinate research."},
		Text:     "Initial user message",
	}
}

func fixtureSessionResponse(req task.CreateRequest, status string) sessionResource {
	environment := environmentResource{Type: hostedEnvironment, ID: fixtureEnvironment}
	if task.NeedsExecutor(req.Workflow.Binding) {
		environment.Type = selfHostedEnvironment
		environment.WorkspaceDirectory = req.Workflow.Binding.WorkingDirectory
		environment.RemoteURL = "wss://relay.example/fixture?token=%2F&encoded=%24"
	}
	return sessionResource{
		ID: fixtureSession, Object: sessionObject, Status: status, Environment: environment,
		Agent: agentResource{ID: fixtureAgent}, Metadata: sessionMetadata(req), Review: req.Workflow.Binding.Review,
	}
}

func TestVerifyRequiresExplicitComputeMode(t *testing.T) {
	t.Parallel()
	_, client := newFixture(t)
	if _, err := client.Verify(t.Context(), fixtureBinding("")); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("missing compute mode error = %v", err)
	}
}

func TestHostedAndSelfHostedCreate(t *testing.T) {
	for _, mode := range []string{task.ProviderHosted, task.OrchestratorManaged} {
		t.Run(mode, func(t *testing.T) {
			fixture, client := newFixture(t)
			req := fixtureRequest(t, client, mode)
			response := fixtureSessionResponse(req, "idle")
			fixture.expect(wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()})
			if mode == task.ProviderHosted {
				fixture.expect(wireStep{
					method: http.MethodGet, path: "/v1/agents/environments/templates/" + fixtureTemplate,
					body: map[string]string{"id": fixtureTemplate, "object": "agent.environment.template"},
				})
			}
			binding, err := client.Verify(t.Context(), fixtureBinding(mode))
			if err != nil || binding != req.Workflow.Binding {
				t.Fatalf("verify returned unexpected binding or error: %v", err)
			}
			fixture.expect(
				wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
				wireStep{method: http.MethodPost, path: sessionsPath, body: response, check: func(got *http.Request) {
					var payload sessionRequest
					if err := json.NewDecoder(got.Body).Decode(&payload); err != nil {
						t.Error(err)
						return
					}
					if payload.AgentID != fixtureAgent || !strings.Contains(payload.Input, req.Text) ||
						payload.Metadata[parentMetadata] != req.ParentTaskID ||
						payload.Agent.Model != "fixture-model" || payload.Agent.ServiceTier != "flex" {
						t.Errorf("create did not preserve saved agent semantics and ownership")
					}
					if len(payload.Agent.Tools) != 1+len(task.TeamTools()) ||
						!strings.Contains(string(payload.Agent.Tools[0]), "web_search") {
						t.Errorf("saved tool was dropped or workflow tools were not injected")
					}
					if mode == task.ProviderHosted && (payload.Environment.TemplateID != fixtureTemplate ||
						payload.Environment.Type != hostedEnvironment || payload.Environment.ContainerSize != "small" ||
						payload.Review != "auto_review") {
						t.Errorf("hosted environment/review wire contract differs")
					}
					if mode == task.OrchestratorManaged && (payload.Environment.Type != selfHostedEnvironment ||
						payload.Environment.WorkspaceDirectory != "/fixture" || payload.Environment.TemplateID != "") {
						t.Errorf("self-hosted environment wire contract differs")
					}
				}},
			)
			session, err := client.Create(t.Context(), req)
			if err != nil || session != response.session() {
				t.Fatalf("create returned unexpected identity or error: %v", err)
			}
		})
	}
}

func TestTeamInstructionsAreSessionScoped(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	req.Workflow.Role = "reviewer"
	req.Workflow.OutputKinds = map[string]string{"review": "json"}
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, body: fixtureSessionResponse(req, "idle"), check: func(got *http.Request) {
			var payload struct {
				Agent struct {
					Instructions string `json:"instructions"`
				} `json:"agent"`
				Input string `json:"input"`
			}
			if err := json.NewDecoder(got.Body).Decode(&payload); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(payload.Agent.Instructions, savedAgent().Instructions) || !strings.Contains(payload.Agent.Instructions, task.TeamInstructions(req.Workflow)) {
				t.Error("saved instructions and workflow protocol must be session-level instructions")
			}
			if !strings.Contains(payload.Input, req.Text) || strings.Contains(payload.Input, savedAgent().Instructions) {
				t.Error("caller input must remain separate from saved agent instructions")
			}
		}},
	)
	if _, err := client.Create(t.Context(), req); err != nil {
		t.Fatal(err)
	}
}

func TestSessionRecoveryAndSavedDrift(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.OrchestratorManaged)
	changed := savedAgent()
	changed.Instructions = "Changed concurrently"
	fixture.expect(wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: changed})
	if _, err := client.Create(t.Context(), req); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("create with changed agent returned %v", err)
	}
	response := fixtureSessionResponse(req, "idle")
	fixture.expect(
		wireStep{method: http.MethodGet, path: sessionsPath, body: page[sessionResource]{Data: []sessionResource{response}},
			check: func(r *http.Request) {
				if r.URL.Query().Get("metadata["+taskMetadata+"]") != req.TaskID ||
					r.URL.Query().Get("agent_id") != fixtureAgent {
					t.Error("session lookup omitted native metadata filters")
				}
			}},
		wireStep{method: http.MethodGet, path: sessionsPath + "/" + fixtureSession, body: response},
	)
	session, found, err := client.Find(t.Context(), req)
	if err != nil || !found || session != response.session() {
		t.Fatalf("session recovery returned found=%t, err=%v", found, err)
	}
}

func fixtureCallItem() itemResource {
	return itemResource{ID: "item_fixture", Type: functionCall, Name: "workflow_status",
		CallID: fixtureCall, TurnID: fixtureTurn, Arguments: json.RawMessage(`{}`)}
}

func fixtureRootTurn(status string) turnResource {
	return turnResource{ID: fixtureTurn, SessionID: fixtureSession, Status: status, StartedAt: 42}
}

func TestRootFunctionAndReceiptReadback(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.OrchestratorManaged)
	call := fixtureCallItem()
	response := fixtureSessionResponse(req, "requires_action")
	response.RequiredActions = []itemResource{call}
	read := wireStep{method: http.MethodGet, path: sessionsPath + "/" + fixtureSession, body: response}
	itemsPath := read.path + "/turns/" + fixtureTurn + "/items"
	items := wireStep{method: http.MethodGet, path: itemsPath, body: page[itemResource]{Data: []itemResource{call}}}
	turn := fixtureRootTurn("waiting")
	readTurn := wireStep{method: http.MethodGet, path: read.path + "/turns/" + fixtureTurn, body: turn}
	fixture.expect(read, items, readTurn)
	calls, err := client.ListCalls(t.Context(), req, fixtureSession)
	if err != nil || !slices.Equal(calls, []task.ToolCall{toolCall(call)}) {
		t.Fatalf("root calls %v, err %v", calls, err)
	}

	reply := task.ToolReply{Call: calls[0], Content: `{"state":"running"}`}
	fixture.expect(read, readTurn, wireStep{
		method: http.MethodPost, path: read.path + "/events", status: http.StatusAccepted,
		check: func(r *http.Request) {
			event := readEvent(t, r)
			if event.Type != toolResultEvent || event.CallID != fixtureCall || event.TurnID != fixtureTurn ||
				event.Output == nil || *event.Output != reply.Content || event.Success == nil || !*event.Success ||
				r.Header.Get("Idempotency-Key") != eventKey(fixtureSession, "reply", fixtureTurn+"\x00"+fixtureCall) {
				t.Error("OpenAI result event differs from the committed root reply")
			}
		},
	})
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); err != nil {
		t.Fatal(err)
	}
	fixture.expect(read, items, readTurn)
	if done, err := client.HasReply(t.Context(), req, fixtureSession, reply); err != nil || done {
		t.Fatalf("HTTP acceptance treated as durable receipt: done=%t error=%v", done, err)
	}
	output, err := json.Marshal(reply.Content)
	if err != nil {
		t.Fatal(err)
	}
	finished := itemResource{
		ID: "item_output", Type: functionOutput, CallID: fixtureCall, TurnID: fixtureTurn,
		Output: output, Status: "completed",
	}
	items.body = page[itemResource]{Data: []itemResource{call, finished}}
	fixture.expect(read, items, readTurn)
	if done, err := client.HasReply(t.Context(), req, fixtureSession, reply); err != nil || !done {
		t.Fatalf("durable receipt missing: done=%t error=%v", done, err)
	}

	turn.SubagentID = "subagent_fixture"
	readTurn.body = turn
	fixture.expect(read, items, readTurn)
	if _, err := client.ListCalls(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("unqualified subagent function returned err=%v", err)
	}
}

func readEvent(t *testing.T, r *http.Request) inputEvent {
	t.Helper()
	var payload struct {
		Events []inputEvent `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || len(payload.Events) != 1 {
		t.Errorf("unexpected input event payload: %v", err)
		return inputEvent{}
	}
	return payload.Events[0]
}

func TestKeyedMessageAndVerifiedClose(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	read := wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "in_progress")}
	message := task.Message{ID: "delivery_fixture", Text: "Keep exact byte spacing.  \n"}
	key := eventKey(fixtureSession, "user-message", message.ID)
	expected := keyedMessage(key, message.Text)
	fixture.expect(read, wireStep{
		method: http.MethodPost, path: path + "/events", status: http.StatusAccepted,
		check: func(r *http.Request) {
			event := readEvent(t, r)
			if event.Type != userMessageEvent || len(event.Input) != 1 ||
				!slices.Equal(event.Input[0].Content, inputMessage(expected).Content) || r.Header.Get("Idempotency-Key") != key {
				t.Error("message event omitted deterministic authenticated delivery identity")
			}
		},
	})
	if err := client.SendMessage(t.Context(), req, fixtureSession, message); err != nil {
		t.Fatal(err)
	}
	item := itemResource{Type: "message", Role: "user", ID: "item_message", TurnID: fixtureTurn, Content: inputMessage(expected).Content}
	fixture.expect(read,
		wireStep{method: http.MethodGet, path: path + "/items", body: page[itemResource]{Data: []itemResource{item}}},
		wireStep{method: http.MethodGet, path: path + "/turns/" + fixtureTurn, body: fixtureRootTurn("in_progress")},
	)
	if done, err := client.HasMessage(t.Context(), req, fixtureSession, message); err != nil || !done {
		t.Fatalf("message receipt missing: done=%t error=%v", done, err)
	}

	fixture.expect(read,
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{fixtureRootTurn("in_progress")}}},
		wireStep{method: http.MethodPost, path: path + "/events", status: http.StatusAccepted, check: func(r *http.Request) {
			event := readEvent(t, r)
			if event.Type != cancelEvent || r.Header.Get("Idempotency-Key") == "" {
				t.Error("active turn was not cancelled using a keyed event")
			}
		}},
	)
	if err := client.Close(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("cancellation shown as cleanup: %v", err)
	}

	read.body = fixtureSessionResponse(req, "idle")
	fixture.expect(read,
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{fixtureRootTurn("cancelled")}}},
		wireStep{method: http.MethodDelete, path: path},
		wireStep{method: http.MethodGet, path: path, status: http.StatusNotFound})
	if err := client.Close(t.Context(), req, fixtureSession); err != nil {
		t.Fatalf("verified cleanup failed: %v", err)
	}
}

func TestCloseVerifiesRootTurnsAndDeletionDespiteIdleSession(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	read := wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "idle")}
	turns := func(status string) wireStep {
		return wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{fixtureRootTurn(status)}}}
	}

	fixture.expect(read, turns("in_progress"),
		wireStep{method: http.MethodPost, path: path + "/events", status: http.StatusAccepted})
	if err := client.Close(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("active turn was treated as stopped: %v", err)
	}
	fixture.expect(read, turns("unknown-status"))
	if err := client.Close(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("unknown turn status was treated as stopped: %v", err)
	}
	fixture.expect(read, turns("cancelled"), wireStep{method: http.MethodDelete, path: path}, read)
	if err := client.Close(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("successful DELETE was treated as confirmed absence: %v", err)
	}
}

func TestHostedSessionFailureRequiresOwnedSession(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	foreign := fixtureSessionResponse(req, "failed")
	foreign.Metadata[taskMetadata] = "another-attempt"
	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "idle")},
		wireStep{method: http.MethodGet, path: path, status: http.StatusNotFound},
		wireStep{method: http.MethodGet, path: path, body: foreign},
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "failed")},
	)
	for _, want := range []struct {
		err    error
		failed bool
	}{{}, {err: task.ErrNotFound}, {err: task.ErrUnknown}, {failed: true}} {
		got, err := client.Observe(t.Context(), req, fixtureSession, task.Claim{})
		if !errors.Is(err, want.err) || got.Failed != want.failed {
			t.Fatalf("Observe returned failed=%t err=%v, want %+v", got.Failed, err, want)
		}
	}
}

func TestCustomerManagedUsesNativeExecutorConnection(t *testing.T) {
	fixture, client := newFixture(t)
	binding := fixtureBinding(task.CustomerManaged)
	if _, ok := any(client).(task.QueueRuntime); ok {
		t.Fatal("OpenAI implements provider queue operations")
	}
	if got := client.Capabilities(binding); got != (task.Capabilities{CustomerManaged: true, Cancellation: true, Recovery: true}) {
		t.Fatalf("unexpected customer-managed capabilities: %+v", got)
	}
	fixture.expect(wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()})
	frozen, err := client.Verify(t.Context(), binding)
	if err != nil {
		t.Fatal(err)
	}
	req := fixtureRequest(t, client, task.CustomerManaged)
	req.Workflow.Binding = frozen
	response := fixtureSessionResponse(req, "requires_action")
	response.RequiredActions = []itemResource{{Type: "environment_connection"}}
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, body: response, check: func(r *http.Request) {
			var body sessionRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			want := environmentResource{Type: selfHostedEnvironment, WorkspaceDirectory: binding.WorkingDirectory}
			if body.Environment != want {
				t.Errorf("customer-managed executor got the wrong environment request: %+v", body.Environment)
			}
		}},
	)
	session, err := client.Create(t.Context(), req)
	if err != nil || session.EnvironmentID != fixtureEnvironment || session.RemoteURL != response.Environment.RemoteURL {
		t.Fatalf("missing native session connection details: %v", err)
	}
	path := sessionsPath + "/" + fixtureSession
	fixture.expect(wireStep{method: http.MethodGet, path: path, body: response},
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{}}})
	observation, err := client.Observe(t.Context(), req, session.ID, task.Claim{})
	if err != nil || observation.Connected {
		t.Fatalf("provider session creation was treated as executor handoff: observation=%+v err=%v", observation, err)
	}
}

func TestAmbiguousCreateDoesNotRetryOrReturnRawError(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/v1/agents/" + fixtureAgent, body: savedAgent()},
		wireStep{method: http.MethodPost, path: sessionsPath, status: http.StatusServiceUnavailable,
			body:  map[string]string{"error": "must-not-return"},
			check: func(r *http.Request) { _, _ = io.Copy(io.Discard, r.Body) }},
	)
	if _, err := client.Create(t.Context(), req); !errors.Is(err, task.ErrUnknown) || strings.Contains(err.Error(), "must-not-return") {
		t.Fatalf("unqualified create error: %v", err)
	}
}

func TestSelfHostedNativeExecutionAndWaitingCleanup(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.OrchestratorManaged)
	path := sessionsPath + "/" + fixtureSession
	response := fixtureSessionResponse(req, "requires_action")
	response.RequiredActions = []itemResource{{Type: "environment_connection"}}
	read := wireStep{method: http.MethodGet, path: path, body: response}
	noTurn := wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{}}}
	fixture.expect(read, noTurn)
	observed, err := client.Observe(t.Context(), req, fixtureSession, task.Claim{})
	if err != nil || observed.Connected || observed.Failed {
		t.Fatalf("unconnected self-hosted session produced connected or failed evidence: %v", err)
	}
	finished := fixtureRootTurn("completed")
	fixture.expect(read, wireStep{
		method: http.MethodGet, path: path + "/turns",
		body: page[turnResource]{Data: []turnResource{finished}},
	})
	observed, err = client.Observe(t.Context(), req, fixtureSession, task.Claim{})
	if err != nil || !observed.Connected {
		t.Fatalf("completed self-hosted turn was not accepted as evidence of prior execution: %v", err)
	}
	fixture.expect(read, noTurn, wireStep{method: http.MethodDelete, path: path},
		wireStep{method: http.MethodGet, path: path, status: http.StatusNotFound})
	if err := client.Close(t.Context(), req, fixtureSession); err != nil {
		t.Fatalf("cleanup while waiting for executor: %v", err)
	}
}

func TestHasReplyFallbackRejectsDifferentBody(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	call := fixtureCallItem()
	reply := task.ToolReply{Call: toolCall(call), Content: "durable reply"}
	finished := itemResource{
		ID: "item_output", Type: functionOutput, CallID: fixtureCall, TurnID: fixtureTurn,
		Status: "completed", Output: json.RawMessage(`"different provider body"`),
	}
	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "idle")},
		wireStep{method: http.MethodGet, path: path + "/turns/" + fixtureTurn + "/items", status: http.StatusNotFound},
		wireStep{method: http.MethodGet, path: path + "/items", body: page[itemResource]{Data: []itemResource{call, finished}}},
		wireStep{method: http.MethodGet, path: path + "/turns/" + fixtureTurn, body: fixtureRootTurn("completed")},
	)
	if confirmed, err := client.HasReply(t.Context(), req, fixtureSession, reply); confirmed || !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("changed reply confirmed=%t error=%v", confirmed, err)
	}
}

func TestHasMessageTraversesDescendingPagesToVerifiedMatch(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	delivery := task.Message{ID: "delivery_second_page", Text: "exact delivery"}
	key := eventKey(fixtureSession, "user-message", delivery.ID)
	newer := itemResource{
		Type: "message", Role: "user", ID: "item_newer", TurnID: "turn_newer", Content: inputMessage("unrelated").Content,
	}
	expected := itemResource{
		Type: "message", Role: "user", ID: "item_exact", TurnID: fixtureTurn,
		Content: inputMessage(keyedMessage(key, delivery.Text)).Content,
	}
	checkPage := func(cursor string) func(*http.Request) {
		return func(r *http.Request) {
			values := r.URL.Query()
			if values.Get("order") != "desc" || values.Get("limit") != "100" || values.Get("after") != cursor {
				t.Error("unexpected descending pagination query")
			}
		}
	}
	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "idle")},
		wireStep{method: http.MethodGet, path: path + "/items", check: checkPage(""),
			body: page[itemResource]{Data: []itemResource{newer}, HasMore: true, LastID: newer.ID}},
		wireStep{method: http.MethodGet, path: path + "/items", check: checkPage(newer.ID),
			body: page[itemResource]{Data: []itemResource{expected}, HasMore: true, LastID: expected.ID}},
		wireStep{method: http.MethodGet, path: path + "/turns/" + fixtureTurn, body: fixtureRootTurn("completed")},
	)
	if confirmed, err := client.HasMessage(t.Context(), req, fixtureSession, delivery); !confirmed || err != nil {
		t.Fatalf("message lookup confirmed=%t error=%v", confirmed, err)
	}
	expected.Content = inputMessage(keyedMessage(key, "different body under the same delivery marker")).Content
	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "idle")},
		wireStep{method: http.MethodGet, path: path + "/items", check: checkPage(""),
			body: page[itemResource]{Data: []itemResource{expected}}},
	)
	if confirmed, err := client.HasMessage(t.Context(), req, fixtureSession, delivery); confirmed || !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("changed message confirmed=%t error=%v", confirmed, err)
	}
}

func TestInferredProjectKeyChangeFailsBeforeProviderRead(t *testing.T) {
	_, original := newFixture(t)
	req := fixtureRequest(t, original, task.ProviderHosted)
	cfg := Config{BaseURL: original.baseURL, Account: original.account, APIKey: "first-fixture-key"}
	original, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	req.Workflow.Binding.RuntimeScope = original.runtimeScope
	cfg.APIKey = "different-fixture-key"
	rotated, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// An unexpected cleanup read would hit the fixture with no requests queued.
	if err := rotated.Close(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("cleanup under changed inferred-project credential: %v", err)
	}

	legacy := sha256.Sum256([]byte(original.baseURL + "\x00" + cfg.Account + "\x00\x00"))
	req.Workflow.Binding.RuntimeScope = hex.EncodeToString(legacy[:])
	if err := original.Close(t.Context(), req, fixtureSession); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("legacy inferred scope was accepted for automatic cleanup: %v", err)
	}
}

func TestExplicitProjectScopeAllowsKeyRotation(t *testing.T) {
	cfg := Config{Account: "fixture-account", ProjectID: "proj_fixture", APIKey: "first-fixture-key"}
	original, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	req := fixtureRequest(t, original, task.ProviderHosted)
	cfg.APIKey = "rotated-fixture-key"
	rotated, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := rotated.validateRequest(req); err != nil {
		t.Fatalf("rotation with the same explicit project rejected: %v", err)
	}
}

func TestPendingRootCallBeforeHistoryIsPublished(t *testing.T) {
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	action := fixtureCallItem()
	action.ID = "" // Required action identifies the call and turn, without an item ID.
	response := fixtureSessionResponse(req, "requires_action")
	response.RequiredActions = []itemResource{action}
	read := wireStep{method: http.MethodGet, path: path, body: response}
	history := wireStep{method: http.MethodGet, path: path + "/turns/" + fixtureTurn + "/items",
		body: page[itemResource]{Data: []itemResource{{ID: "item_user", Type: "message"}}}}
	root := wireStep{method: http.MethodGet, path: path + "/turns/" + fixtureTurn, body: fixtureRootTurn("waiting")}

	fixture.expect(read, history, root)
	calls, err := client.ListCalls(t.Context(), req, fixtureSession)
	if err != nil || !slices.Equal(calls, []task.ToolCall{toolCall(action)}) {
		t.Fatalf("pending root call without published item: calls=%v error=%v", calls, err)
	}
	reply := task.ToolReply{Call: calls[0], Content: "stored reply"}
	fixture.expect(read, root, wireStep{
		method: http.MethodPost, path: path + "/events", status: http.StatusAccepted,
		check: func(r *http.Request) {
			event := readEvent(t, r)
			if event.Type != toolResultEvent || event.CallID != fixtureCall || event.TurnID != fixtureTurn ||
				event.Output == nil || *event.Output != reply.Content || r.Header.Get("Idempotency-Key") == "" {
				t.Error("incorrect response for pending function")
			}
		},
	})
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); err != nil {
		t.Fatal(err)
	}

	changed := action
	changed.Arguments = json.RawMessage(`{"changed":true}`)
	response.RequiredActions = []itemResource{changed}
	read.body = response
	fixture.expect(read)
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("changed pending arguments: %v", err)
	}

	response.RequiredActions = []itemResource{action}
	read.body = response
	descendant := fixtureRootTurn("waiting")
	descendant.SubagentID = "subagent_fixture"
	descendantRead := root
	descendantRead.body = descendant
	fixture.expect(read, descendantRead)
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("descendant pending call: %v", err)
	}

	response.RequiredActions = nil
	read.body = response
	fixture.expect(read)
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("missing pending action and no receipt: %v", err)
	}

	output, err := json.Marshal(reply.Content)
	if err != nil {
		t.Fatal(err)
	}
	history.body = page[itemResource]{Data: []itemResource{{
		ID: "item_output", Type: functionOutput, CallID: fixtureCall, TurnID: fixtureTurn,
		Status: "completed", Output: output,
	}}}
	fixture.expect(read, history, root)
	confirmed, err := client.HasReply(t.Context(), req, fixtureSession, reply)
	if err != nil || !confirmed {
		t.Fatalf("output without original function item confirmed=%t error=%v", confirmed, err)
	}
	fixture.expect(read)
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("completed call no longer authorizes a new mutation: %v", err)
	}
}

func TestNewRejectsControlCharactersInCredentials(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"APIKey", "OrganizationID", "ProjectID"} {
		t.Run(field, func(t *testing.T) {
			for _, control := range []byte{0, 1, 8, 11, 12, 31, 127} {
				invalid := "fixture-" + string(control) + "-secret"
				cfg := Config{Account: "fixture", APIKey: "fixture-key"}
				switch field {
				case "APIKey":
					cfg.APIKey = invalid
				case "OrganizationID":
					cfg.OrganizationID = invalid
				case "ProjectID":
					cfg.ProjectID = invalid
				}
				if _, err := New(cfg); !errors.Is(err, task.ErrInvalid) {
					t.Fatalf("control byte %d: error=%v, want invalid configuration", control, err)
				} else if strings.Contains(err.Error(), invalid) {
					t.Fatal("invalid credential exposed in configuration error")
				}
			}
		})
	}
}
