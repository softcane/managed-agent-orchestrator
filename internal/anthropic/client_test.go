package anthropic

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	testAgent          = "agent_test"
	testEnv            = "env_test"
	testSession        = "sesn_test"
	testWork           = "work_test"
	testAPIKey         = "test-api-key"
	testEnvironmentKey = "test-environment-key"
	testWorkspace      = "wrkspc_test"
	testWorkPath       = "/v1/environments/" + testEnv + "/work"
	testSessionPath    = "/v1/sessions/" + testSession
)

const agentJSON = `{"type":"agent","id":"agent_test","version":3,"archived_at":null,"tools":[]}`
const environmentJSON = `{"type":"environment","id":"env_test","archived_at":null,"config":{"type":"self_hosted"}}`

func testClient(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantToken := testAPIKey
		wantWorkspace := testWorkspace
		if r.URL.Path == testWorkPath || r.URL.Path == testWorkPath+"/poll" || strings.HasSuffix(r.URL.Path, "/ack") ||
			strings.HasSuffix(r.URL.Path, "/stop") {
			wantToken = testEnvironmentKey
			wantWorkspace = ""
		}
		if r.Header.Get("Authorization") != "Bearer "+wantToken || r.Header.Get("X-Api-Key") != "" ||
			r.Header.Get("Anthropic-Workspace-Id") != wantWorkspace ||
			r.Header.Get("Anthropic-Version") != "2026-10-21" || r.Header.Get("Anthropic-Beta") != "managed-agents-2026-04-01" {
			t.Error("unexpected credential or API version scope")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		h(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{
		BaseURL: server.URL, Account: "local", WorkspaceID: testWorkspace, APIKey: testAPIKey,
		EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey}, HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func testBinding() task.Binding {
	return task.Binding{Mode: task.OrchestratorManaged, Provider: "anthropic", Account: "local", AgentID: testAgent, EnvironmentID: testEnv}
}

func (c *Client) bindTestScopes(binding *task.Binding) {
	binding.RuntimeScope = c.bindingScope(*binding)
	binding.QueueScope = c.queueScope(binding.EnvironmentID)
}

func testCreate() task.CreateRequest {
	binding := testBinding()
	binding.AgentVersion = 3
	return task.CreateRequest{
		TaskID: "task-test", Namespace: "sales-team", Text: "Calculate the increase.",
		Workflow: task.Workflow{OutputKinds: map[string]string{"calculation": "json"}, Binding: binding, Instructions: "Analyze North sales."},
	}
}

func sessionJSON(req task.CreateRequest, id, status string) string {
	raw, _ := json.Marshal(sessionResource{
		ID: id, Type: "session", EnvironmentID: testEnv, Status: status, Metadata: sessionMetadata(req),
		Agent: agentReference{Type: "agent", ID: testAgent, Version: req.Workflow.Binding.AgentVersion},
	})
	return string(raw)
}

func TestVerifyPinsVersionAndScopesCredentials(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agents/" + testAgent:
			if r.URL.Query().Get("version") != "3" {
				t.Errorf("agent version query was %q", r.URL.Query().Get("version"))
			}
			_, _ = io.WriteString(w, agentJSON)
		case "/v1/environments/" + testEnv:
			_, _ = io.WriteString(w, environmentJSON)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	binding := testBinding()
	binding.AgentVersion = 3
	verified, err := client.Verify(t.Context(), binding)
	client.bindTestScopes(&binding)
	if err != nil || verified != binding {
		t.Fatalf("binding=%+v error=%v", verified, err)
	}
	binding.Account = "different"
	if _, err := client.Verify(t.Context(), binding); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("wrong account error=%v", err)
	}
}

func TestVerifyRequiresExplicitComputeMode(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(http.ResponseWriter, *http.Request) {
		t.Error("unqualified binding reached the provider")
	})
	binding := testBinding()
	binding.Mode = ""
	if _, err := client.Verify(t.Context(), binding); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("missing compute mode error = %v", err)
	}
}

func TestCapabilitiesAndCustomerManagedRejection(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(http.ResponseWriter, *http.Request) {
		t.Error("capability checks or unsupported customer-managed binding reached the provider")
	})
	binding := testBinding()
	if got := client.Capabilities(binding); got != (task.Capabilities{Queue: true, Cancellation: true, Recovery: true}) {
		t.Fatalf("unexpected orchestrator-managed capabilities: %+v", got)
	}
	binding.Mode = task.ProviderHosted
	if got := client.Capabilities(binding); got != (task.Capabilities{Cancellation: true, Recovery: true}) {
		t.Fatalf("unexpected hosted capabilities: %+v", got)
	}
	binding.Mode = task.CustomerManaged
	if got := client.Capabilities(binding); got != (task.Capabilities{}) {
		t.Fatalf("unsupported customer-managed mode exposed capabilities: %+v", got)
	}
	if _, err := client.Verify(t.Context(), binding); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("customer-managed mode was accepted: %v", err)
	}
}

func TestVerifyRejectsIncompatibleResources(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, agent, environment string
	}{
		{"reserved native tool", strings.Replace(agentJSON, "[]", `[{"type":"native","name":"workflow_result"}]`, 1), environmentJSON},
		{"cloud environment", agentJSON, strings.Replace(environmentJSON, "self_hosted", "cloud", 1)},
		{"archived agent", strings.Replace(agentJSON, "null", `"2026-11-17T12:23:00Z"`, 1), environmentJSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/agents/" + testAgent:
					_, _ = io.WriteString(w, tc.agent)
				case "/v1/environments/" + testEnv:
					_, _ = io.WriteString(w, tc.environment)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			if _, err := client.Verify(t.Context(), testBinding()); !errors.Is(err, task.ErrInvalid) {
				t.Fatalf("incompatible binding error=%v", err)
			}
		})
	}
}

func TestCreateAndRecoverLostResponse(t *testing.T) {
	t.Parallel()
	req := testCreate()
	var writes atomic.Int32
	var duplicate atomic.Bool
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/agents/"+testAgent {
			_, _ = io.WriteString(w, `{"type":"agent","id":"agent_test","version":3,"model":"claude-haiku-5-5","system":null,"tools":[]}`)
			return
		}
		if r.URL.Path == testSessionPath {
			_, _ = io.WriteString(w, sessionJSON(req, testSession, "running"))
			return
		}
		if r.URL.Path != "/v1/sessions" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch r.Method {
		case http.MethodPost:
			writes.Add(1)
			var body struct {
				Agent         agentReference    `json:"agent"`
				EnvironmentID string            `json:"environment_id"`
				Metadata      map[string]string `json:"metadata"`
				InitialEvents []eventRequest    `json:"initial_events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil ||
				body.Agent != (agentReference{Type: "agent_with_overrides", ID: testAgent, Version: 3}) ||
				body.EnvironmentID != testEnv || body.Metadata[taskMetadata] != req.TaskID ||
				body.Metadata[namespaceMetadata] != req.Namespace || len(body.InitialEvents) != 1 ||
				body.InitialEvents[0].Type != "user.message" || len(body.InitialEvents[0].Content) != 1 ||
				!strings.Contains(body.InitialEvents[0].Content[0].Text, req.Text) {
				t.Error("invalid create body")
			}
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, "sensitive upstream payload "+testAPIKey)
		case http.MethodGet:
			query := r.URL.Query()
			if query.Get("agent_id") != testAgent || query.Get("agent_version") != "3" || query.Get("include_archived") != "true" {
				t.Error("recovery list lacked pinned binding filters")
			}
			switch query.Get("page") {
			case "":
				foreign := req
				foreign.Namespace = "different-team"
				_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":"a+/="}`, sessionJSON(foreign, "sesn_other", "running"))
			case "a+/=":
				_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":"second"}`, sessionJSON(req, testSession, "running"))
			case "second":
				if duplicate.Load() {
					_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":null}`, sessionJSON(req, "sesn_duplicate", "running"))
				} else {
					_, _ = io.WriteString(w, `{"data":[],"next_page":null}`)
				}
			default:
				t.Error("unexpected page cursor")
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			t.Errorf("unexpected method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	client.bindTestScopes(&req.Workflow.Binding)
	if _, err := client.Create(t.Context(), req); !errors.Is(err, task.ErrUnknown) ||
		strings.Contains(err.Error(), testAPIKey) || strings.Contains(err.Error(), "sensitive upstream payload") {
		t.Fatalf("create error=%v", err)
	}
	session, found, err := client.Find(t.Context(), req)
	if err != nil || !found || session.ID != testSession || writes.Load() != 1 {
		t.Fatalf("session=%+v found=%v writes=%d error=%v", session, found, writes.Load(), err)
	}
	duplicate.Store(true)
	if _, found, err := client.Find(t.Context(), req); found || !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("duplicate recovery found=%v error=%v", found, err)
	}
}

func workJSON(state, acknowledgedAt, latestHeartbeat, secret string) string {
	return fmt.Sprintf(`{"type":"work","id":%q,"environment_id":%q,"data":{"type":"session","id":%q},"state":%q,"acknowledged_at":%q,"latest_heartbeat_at":%q,"secret":%q}`,
		testWork, testEnv, testSession, state, acknowledgedAt, latestHeartbeat, secret)
}

func TestHostedSessionFailureRequiresCurrentEvidence(t *testing.T) {
	t.Parallel()
	const budget = `{"type":"session.status_idle","stop_reason":{"type":"budget_reached"}}`
	const idle = `{"type":"session.status_idle","stop_reason":{"type":"end_turn"}}`
	for _, tc := range []struct {
		name   string
		status string
		events string
		failed bool
	}{
		{"idle", "idle", idle, false},
		{"previous budget", "idle", budget + "," + idle, false},
		{"resumed", "running", budget, false},
		{"current budget", "idle", idle + "," + budget, true},
		{"terminated", "terminated", "", true},
		{"termination event", "running", `{"type":"session.status_terminated"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := testCreate()
			req.Workflow.Binding.Mode = task.ProviderHosted
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET " + testSessionPath:
					_, _ = io.WriteString(w, sessionJSON(req, testSession, tc.status))
				case "GET " + testSessionPath + "/events":
					_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":null}`, tc.events)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			})
			req.Workflow.Binding.RuntimeScope = client.bindingScope(req.Workflow.Binding)
			got, err := client.Observe(t.Context(), req, testSession, task.Claim{})
			if err != nil || got.Failed != tc.failed {
				t.Fatalf("Observe returned failed=%t err=%v, want failed=%t", got.Failed, err, tc.failed)
			}
		})
	}
}

func TestClaimAcknowledgeObserveAndStop(t *testing.T) {
	t.Parallel()
	const stamp = "2026-11-17T12:23:00Z"
	const secret = "opaque-session-credential"
	const content = "{ \"units\": 20, \"percentage\": 25 }\n"
	const toolID = "sevt_calculation"
	req := testCreate()
	var acknowledged, connected, stopped, replied atomic.Bool
	var ackCount, stopCount atomic.Int32
	receiptText := fmt.Sprintf(`{"result_id":"result_test","sha256":"%x"}`, sha256.Sum256([]byte(content)))
	replyEvent := fmt.Sprintf(`{"type":"user.custom_tool_result","id":"sevt_reply","custom_tool_use_id":%q,"is_error":false,"content":[{"type":"text","text":%q}]}`, toolID, receiptText)

	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testWorkPath + "/poll":
			_, _ = io.WriteString(w, workJSON("queued", "", "", secret))
		case "GET " + testWorkPath + "/" + testWork:
			state, ack, heartbeat := "queued", "", ""
			if acknowledged.Load() {
				state, ack = "starting", stamp
			}
			if connected.Load() {
				state, heartbeat = "active", stamp
			}
			if stopped.Load() {
				state = "stopped"
			}
			_, _ = io.WriteString(w, workJSON(state, ack, heartbeat, ""))
		case "POST " + testWorkPath + "/" + testWork + "/ack":
			ackCount.Add(1)
			acknowledged.Store(true)
			w.WriteHeader(http.StatusBadGateway)
		case "GET " + testSessionPath:
			_, _ = io.WriteString(w, sessionJSON(req, testSession, "running"))
		case "GET " + testSessionPath + "/events":
			if !connected.Load() {
				_, _ = io.WriteString(w, `{"data":[{"type":"session.status_idle","id":"sevt_idle"}],"next_page":null}`)
				return
			}
			switch r.URL.Query().Get("page") {
			case "":
				_, _ = fmt.Fprintf(w, `{"data":[{"type":"agent.custom_tool_use","name":"get_weather","id":"sevt_foreign","input":{}},{"type":"agent.custom_tool_use","name":"workflow_result","id":%q,"input":{"name":"calculation","kind":"json","content":%q}}],"next_page":"later"}`, toolID, content)
			case "later":
				if replied.Load() {
					_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":null}`, replyEvent)
				} else {
					_, _ = io.WriteString(w, `{"data":[],"next_page":null}`)
				}
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		case "POST " + testSessionPath + "/events":
			var request struct {
				Events []eventRequest `json:"events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Events) != 1 ||
				request.Events[0].Type != "user.custom_tool_result" || request.Events[0].CustomToolUseID != toolID ||
				len(request.Events[0].Content) != 1 || request.Events[0].Content[0].Text != receiptText {
				t.Error("unexpected reply body")
			}
			replied.Store(true)
			w.WriteHeader(http.StatusBadGateway)
		case "POST " + testWorkPath + "/" + testWork + "/stop":
			stopCount.Add(1)
			stopped.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected provider endpoint %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	client.bindTestScopes(&req.Workflow.Binding)
	ctx := t.Context()
	binding := req.Workflow.Binding
	claim, ok, _, err := client.ObserveClaim(ctx, binding)
	if err != nil || !ok || claim.ID != testWork || claim.SessionID != testSession || claim.Secret != secret {
		t.Fatalf("claim could not be verified: found=%v error=%v", ok, err)
	}
	for range 2 {
		if err := client.Acknowledge(ctx, binding, claim); err != nil {
			t.Fatalf("acknowledge: %v", err)
		}
	}
	if ackCount.Load() != 1 {
		t.Fatalf("ack count=%d", ackCount.Load())
	}
	observation, err := client.Observe(ctx, req, testSession, claim)
	if err != nil || observation.Connected {
		t.Fatalf("idle is not a worker connection: %+v %v", observation, err)
	}
	connected.Store(true)
	observation, err = client.Observe(ctx, req, testSession, claim)
	if err != nil || !observation.Connected {
		t.Fatalf("worker heartbeat not observed: %v", err)
	}
	for range 2 {
		if err := client.StopWork(ctx, binding, claim); err != nil {
			t.Fatalf("stop work: %v", err)
		}
	}
	if stopCount.Load() != 1 {
		t.Fatalf("stop count=%d", stopCount.Load())
	}
}

func TestClaimWithoutPerWorkCredential(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != testWorkPath+"/poll" {
			t.Error("unexpected queue mutation")
		}
		_, _ = io.WriteString(w, workJSON("starting", "", "", ""))
	})
	binding := testBinding()
	client.bindTestScopes(&binding)
	claim, found, _, err := client.ObserveClaim(t.Context(), binding)
	if !found || claim != (task.Claim{ID: testWork, SessionID: testSession}) || err != nil {
		t.Fatalf("unexpected outcome for work without scoped credential: found=%v error=%v", found, err)
	}
}

func TestCloseInterruptsThenConfirmsAbsence(t *testing.T) {
	t.Parallel()
	req := testCreate()
	var interrupted, ended, deleted atomic.Bool
	var deletes atomic.Int32
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testSessionPath:
			if deleted.Load() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			state := "running"
			if interrupted.Load() {
				state = "idle"
			}
			_, _ = io.WriteString(w, sessionJSON(req, testSession, state))
		case "GET " + testSessionPath + "/events":
			var events []eventResource
			if slices.Contains(r.URL.Query()["types[]"], "workflow_run.created") {
				events = append(events, eventResource{Type: "workflow_run.created", ID: "event_created", WorkflowRunID: "run_fixture"})
				if ended.Load() {
					events = append(events, eventResource{Type: "workflow_run.status_ended", ID: "event_ended", WorkflowRunID: "run_fixture"})
				}
			} else if interrupted.Load() {
				events = append(events, eventResource{Type: "user.interrupt", ID: "event_interrupt"})
			}
			if events == nil {
				events = []eventResource{}
			}
			_ = json.NewEncoder(w).Encode(page[eventResource]{Data: events})
		case "POST " + testSessionPath + "/events":
			raw, err := io.ReadAll(r.Body)
			if err != nil || string(raw) != `{"events":[{"type":"user.interrupt"}]}` {
				t.Error("expected interrupt alone")
			}
			interrupted.Store(true)
			_, _ = io.WriteString(w, `{"data":[{"type":"user.interrupt","id":"sevt_interrupt"}]}`)
		case "DELETE " + testSessionPath:
			deletes.Add(1)
			if !interrupted.Load() {
				t.Error("delete attempted before interrupt")
			}
			deleted.Store(true)
			w.WriteHeader(http.StatusBadGateway)
		default:
			t.Errorf("unexpected provider endpoint %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	client.bindTestScopes(&req.Workflow.Binding)
	if err := client.Close(t.Context(), req, testSession); !errors.Is(err, task.ErrUnavailable) || deletes.Load() != 0 {
		t.Fatalf("interrupt in flight got %v, deletes=%d", err, deletes.Load())
	}
	if err := client.Close(t.Context(), req, testSession); !errors.Is(err, task.ErrUnavailable) || deletes.Load() != 0 {
		t.Fatalf("idle session with open run got %v, deletes=%d", err, deletes.Load())
	}
	ended.Store(true)
	for range 2 {
		if err := client.Close(t.Context(), req, testSession); err != nil {
			t.Fatalf("close error %v", err)
		}
	}
	if deletes.Load() != 1 {
		t.Fatalf("deletes=%d", deletes.Load())
	}
}

func TestTransportErrorRedactsSecretsWithoutRetry(t *testing.T) {
	t.Parallel()
	var calls int
	client, err := New(Config{
		Account: "local", APIKey: testAPIKey, EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey},
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(agentJSON)), Header: make(http.Header)}, nil
			}
			calls++
			return nil, errors.New(testAPIKey)
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := testCreate()
	client.bindTestScopes(&req.Workflow.Binding)
	_, err = client.Create(t.Context(), req)
	if !errors.Is(err, task.ErrUnknown) || strings.Contains(err.Error(), testAPIKey) || calls != 1 {
		t.Fatalf("create calls=%d produced error %v", calls, err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestPollDoesNotReplayAfterServerReservesWork(t *testing.T) {
	t.Parallel()
	var polls atomic.Int32
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agents/" + testAgent:
			_, _ = io.WriteString(w, agentJSON)
		case "/v1/environments/" + testEnv:
			_, _ = io.WriteString(w, environmentJSON)
		case testWorkPath + "/poll":
			if polls.Add(1) != 1 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Error("server cannot drop the connection")
				return
			}
			conn, _, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_ = conn.Close()
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	binding, err := client.Verify(t.Context(), testBinding())
	if err != nil {
		t.Fatal(err)
	}
	_, found, _, err := client.ObserveClaim(t.Context(), binding)
	if !errors.Is(err, task.ErrUnknown) || found || polls.Load() != 1 {
		t.Fatalf("claim found=%v calls=%d error=%v", found, polls.Load(), err)
	}
}

func TestForeignSessionOwnershipConflicts(t *testing.T) {
	t.Parallel()
	req := testCreate()
	foreign := req
	foreign.Namespace = "another-namespace"
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != testSessionPath || r.Method != http.MethodGet {
			t.Errorf("foreign session access %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_, _ = io.WriteString(w, sessionJSON(foreign, testSession, "idle"))
	})
	client.bindTestScopes(&req.Workflow.Binding)
	claim := task.Claim{ID: testWork, SessionID: testSession}
	if _, err := client.Observe(t.Context(), req, testSession, claim); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("observe error=%v", err)
	}

	if err := client.Close(t.Context(), req, testSession); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("close error=%v", err)
	}
}

func TestNewRejectsRemotePlainHTTP(t *testing.T) {
	t.Parallel()
	cfg := Config{
		BaseURL: "http://remote.example", Account: "local", APIKey: testAPIKey,
		EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey},
	}
	if _, err := New(cfg); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("base URL error=%v", err)
	}
}

func TestAcceptedRuntimeScopeSurvivesKeyRotationAndRejectsDrift(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agents/" + testAgent:
			_, _ = io.WriteString(w, agentJSON)
		case "/v1/environments/" + testEnv:
			_, _ = io.WriteString(w, environmentJSON)
		default:
			t.Errorf("unexpected provider access %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	binding, err := client.Verify(t.Context(), testBinding())
	if err != nil || binding.RuntimeScope == "" {
		t.Fatalf("Verify did not freeze runtime scope: %v", err)
	}
	if err := client.ValidateBinding(testBinding()); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("unverified binding error=%v", err)
	}
	for _, tc := range []struct {
		name, baseURL, workspace string
		wantErr                  bool
	}{
		{name: "keys rotated", baseURL: client.baseURL + "/", workspace: testWorkspace},
		{name: "endpoint changed", baseURL: client.baseURL + "/new", workspace: testWorkspace, wantErr: true},
		{name: "workspace changed", baseURL: client.baseURL, workspace: "wrkspc_other", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restarted, err := New(Config{
				BaseURL: tc.baseURL, Account: "local", WorkspaceID: tc.workspace,
				APIKey: "rotated-test-api-key", EnvironmentKeys: map[string]string{testEnv: "rotated-test-environment-key"},
				HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					t.Error("runtime scope validation attempted provider access")
					return nil, errors.New("unexpected provider access")
				})},
			})
			if err != nil {
				t.Fatal(err)
			}
			err = restarted.ValidateBinding(binding)
			if tc.wantErr && !errors.Is(err, task.ErrInvalid) || !tc.wantErr && err != nil {
				t.Fatalf("accepted runtime validation error=%v", err)
			}
			if tc.wantErr {
				if _, err := restarted.Verify(t.Context(), binding); !errors.Is(err, task.ErrInvalid) {
					t.Fatalf("Verify allowed frozen runtime to change: %v", err)
				}
			}
		})
	}
}

func TestEnvironmentCredentialMapIsScopedAndCopied(t *testing.T) {
	t.Parallel()
	keys := map[string]string{"env_first": "first-key", "env_second": "second-key"}
	var requests int
	client, err := New(Config{
		BaseURL: "http://localhost:1234", Account: "local", APIKey: testAPIKey, EnvironmentKeys: keys,
		HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests++
			if req.URL.Path != "/v1/environments/env_second/work/poll" || req.Header.Get("Authorization") != "Bearer second-key" {
				t.Error("poll used the wrong environment credential")
			}
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	keys["env_second"] = "changed-key"
	binding := testBinding()
	binding.EnvironmentID = "env_second"
	client.bindTestScopes(&binding)
	_, _, _, err = client.ObserveClaim(t.Context(), binding)
	if err != nil || requests != 1 {
		t.Fatalf("credential selection made %d calls and returned %v", requests, err)
	}
}

func TestSelfHostedQueueScopeIsSharedAcrossAccountAliases(t *testing.T) {
	t.Parallel()
	primary := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agents/" + testAgent:
			_, _ = io.WriteString(w, agentJSON)
		case "/v1/environments/" + testEnv:
			_, _ = io.WriteString(w, environmentJSON)
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	alias, err := New(Config{
		BaseURL: primary.baseURL + "/", Account: "alias", WorkspaceID: testWorkspace, APIKey: testAPIKey,
		EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey},
	})
	if err != nil {
		t.Fatal(err)
	}
	binding := testBinding()
	first, err := primary.Verify(t.Context(), binding)
	if err != nil {
		t.Fatal(err)
	}
	binding.Account = "alias"
	second, err := alias.Verify(t.Context(), binding)
	if err != nil {
		t.Fatal(err)
	}
	if first.QueueScope == "" || first.QueueScope != second.QueueScope || first.RuntimeScope == second.RuntimeScope {
		t.Fatal("account alias changed the queue scope or failed to change the runtime scope")
	}
	if err := alias.ValidateBinding(second); err != nil {
		t.Fatal(err)
	}
	second.QueueScope = "wrong-queue"
	if err := alias.ValidateBinding(second); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("mismatched queue accepted: %v", err)
	}
	second.QueueScope = ""
	if err := alias.ValidateBinding(second); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("missing accepted queue scope: %v", err)
	}
}

func TestQueueScopeNormalizesEndpointAndExcludesCredentials(t *testing.T) {
	t.Parallel()
	cfg := Config{
		BaseURL: "https://EXAMPLE.test:443/managed/", Account: "primary", WorkspaceID: testWorkspace,
		APIKey: testAPIKey, EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey},
	}
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.BaseURL = "https://example.test/managed"
	cfg.Account = "secondary"
	cfg.APIKey = "rotated-api-key"
	cfg.EnvironmentKeys[testEnv] = "rotated-environment-key"
	second, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if first.queueScope(testEnv) != second.queueScope(testEnv) {
		t.Error("equivalent endpoints and rotated keys produced different queue identities")
	}
	cfg.WorkspaceID = "wrkspc_other"
	third, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if first.queueScope(testEnv) == third.queueScope(testEnv) ||
		first.queueScope(testEnv) == second.queueScope("env_different") {
		t.Error("distinct workspaces or environments produced the same queue identity")
	}
}

func TestInferredWorkspaceRejectsKeyChangeBeforeCleanup(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agents/" + testAgent:
			_, _ = io.WriteString(w, agentJSON)
		case "/v1/environments/" + testEnv:
			_, _ = io.WriteString(w, environmentJSON)
		default:
			t.Error("unexpected API request")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	cfg := Config{
		BaseURL: server.URL, Account: "local", APIKey: testAPIKey,
		EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey},
	}
	initial, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	req := testCreate()
	req.Workflow.Binding, err = initial.Verify(t.Context(), req.Workflow.Binding)
	if err != nil {
		t.Fatal(err)
	}
	if err := initial.ValidateBinding(req.Workflow.Binding); err != nil {
		t.Fatalf("original credential did not validate: %v", err)
	}
	cfg.APIKey = "other-test-api-key"
	cfg.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("mismatched credential reached the provider")
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	})}
	restarted, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Close(t.Context(), req, testSession); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("cleanup with changed credential returned %v", err)
	}
	if _, err := restarted.Verify(t.Context(), req.Workflow.Binding); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("adoption with changed credential returned %v", err)
	}
	oldInput := fmt.Sprintf("anthropic-runtime-v1 %q %q %q %q", cfg.BaseURL, "", cfg.Account, testEnv)
	req.Workflow.Binding.RuntimeScope = fmt.Sprintf("%x", sha256.Sum256([]byte(oldInput)))
	if err := initial.ValidateBinding(req.Workflow.Binding); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("old inferred binding was adopted: %v", err)
	}
}

func TestNewRejectsControlCharactersInCredentials(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"APIKey", "EnvironmentKeys"} {
		t.Run(field, func(t *testing.T) {
			for _, control := range []byte{0, 1, 8, 11, 12, 31, 127} {
				invalid := "fixture-" + string(control) + "-secret"
				cfg := Config{Account: "fixture", APIKey: "fixture-key"}
				switch field {
				case "APIKey":
					cfg.APIKey = invalid
				case "EnvironmentKeys":
					cfg.EnvironmentKeys = map[string]string{"env_fixture": invalid}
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
