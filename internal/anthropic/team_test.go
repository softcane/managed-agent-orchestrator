package anthropic

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestHostedTeamLifecycle(t *testing.T) {
	t.Parallel()
	const savedSystem = "  Preserve original specialist instructions.\n  "
	const savedTools = `[{"type":"agent_toolset_20260401","configs":[],"default_config":{"enabled":true,"permission_policy":{"type":"always_ask"}}},{"type":"custom","name":"workflow_result","input_schema":{"type":"object","properties":{}}}]`
	const rootTool = `{"type":"agent.custom_tool_use","id":"sevt_root","name":"workflow_result","input":{"outcome":"success","outputs":[]}}`
	const outOfBandTool = `{"type":"agent.custom_tool_use","id":"sevt_external","name":"workflow_delegate","input":{"role":"outside","text":"Already handled"}}`
	const outOfBandReply = `{"type":"user.custom_tool_result","id":"sevt_external_reply","custom_tool_use_id":"sevt_external","is_error":true,"content":[{"type":"text","text":"Handled elsewhere"}]}`
	const subTool = `{"type":"agent.custom_tool_use","id":"sevt_child","name":"workflow_result","session_thread_id":"sthr_child","input":{"outcome":"success","outputs":[]}}`
	req := testCreate()
	req.ParentTaskID = "task_parent"
	req.Workflow.Binding.Mode = task.Hosted
	req.Workflow.Binding.BudgetUSDCents = 0

	req.Workflow.OutputKinds = map[string]string{"package": "patch", "summary": "text"}
	var mu sync.Mutex
	var selectedSession, replyEvent, messageEvent string
	var createCount, replyCount, messageCount int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+testAPIKey {
			t.Error("hosted session used a queue credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/agents/" + testAgent:
			_, _ = fmt.Fprintf(w, `{"id":%q,"type":"agent","version":3,"tools":%s,"system":%q}`, testAgent, savedTools, savedSystem)
		case "GET /v1/environments/" + testEnv:
			_, _ = fmt.Fprintf(w, `{"id":%q,"type":"environment","config":{"type":"cloud"}}`, testEnv)
		case "POST /v1/sessions":
			createCount++
			var body struct {
				Agent         agentWithOverrides `json:"agent"`
				EnvironmentID string             `json:"environment_id"`
				Budget        json.RawMessage    `json:"budget"`
				Metadata      map[string]string  `json:"metadata"`
				Events        []eventRequest     `json:"initial_events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if body.Agent.Type != "agent_with_overrides" || body.Agent.Version != 3 ||
				body.Agent.ID != testAgent || body.EnvironmentID != testEnv ||
				body.Budget != nil ||
				body.Metadata[taskMetadata] != req.TaskID || body.Metadata[parentTaskMetadata] != req.ParentTaskID ||
				len(body.Events) != 1 || len(body.Events[0].Content) != 1 ||
				!strings.Contains(body.Events[0].Content[0].Text, "package (patch)") {
				t.Error("unexpected team session create body")
			}
			if body.Agent.System != savedSystem+"\n\n"+task.TeamInstructions(req.Workflow) ||
				!strings.Contains(body.Agent.System, req.Workflow.Instructions) ||
				len(body.Events) != 1 || len(body.Events[0].Content) != 1 ||
				strings.Contains(body.Events[0].Content[0].Text, savedSystem) {
				t.Error("saved and workflow instructions were not composed in the session system prompt")
			}
			var original []json.RawMessage
			if err := json.Unmarshal([]byte(savedTools), &original); err != nil {
				t.Error(err)
			}
			if len(body.Agent.Tools) != 1+len(task.TeamTools()) || string(body.Agent.Tools[0]) != string(original[0]) {
				t.Error("session did not preserve the unrelated provisioned tool")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			for i, definition := range task.TeamTools() {
				var injected customTool
				if err := json.Unmarshal(body.Agent.Tools[i+1], &injected); err != nil ||
					injected.Type != "custom" || injected.Name != definition.Name || string(injected.InputSchema) != definition.Schema {
					t.Errorf("managed tool %q was not injected with its shared schema", definition.Name)
				}
			}
			selectedSession = sessionJSON(req, testSession, "running")
			w.WriteHeader(http.StatusBadGateway)
		case "GET /v1/sessions":
			foreign := req
			foreign.ParentTaskID = "task_other"
			_, _ = fmt.Fprintf(w, `{"data":[%s,%s]}`, sessionJSON(foreign, "sesn_other", "running"), selectedSession)
		case "GET " + testSessionPath:
			_, _ = io.WriteString(w, selectedSession)
		case "GET " + testSessionPath + "/events":
			types := r.URL.Query()["types[]"]
			var data []string
			for _, kind := range types {
				switch kind {
				case "agent.custom_tool_use":
					data = append(data, subTool, outOfBandTool, rootTool)
				case "user.custom_tool_result":
					data = append(data, outOfBandReply)
					if replyEvent != "" {
						data = append(data, replyEvent)
					}
				case "user.message":
					if messageEvent != "" {
						data = append(data, messageEvent)
					}
				}
			}
			_, _ = fmt.Fprintf(w, `{"data":[%s]}`, strings.Join(data, ","))
		case "POST " + testSessionPath + "/events":
			var body struct {
				Events []map[string]any `json:"events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Events) != 1 {
				t.Error("unexpected events request")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			event := body.Events[0]
			event["id"] = "sevt_saved"
			raw, err := json.Marshal(event)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			switch event["type"] {
			case "user.custom_tool_result":
				replyCount++
				replyEvent = string(raw)
			case "user.message":
				messageCount++
				messageEvent = string(raw)
			default:
				t.Error("unexpected event type")
			}
			w.WriteHeader(http.StatusBadGateway)
		default:
			t.Errorf("unexpected provider route %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{BaseURL: server.URL, Account: "local", APIKey: testAPIKey})
	if err != nil {
		t.Fatal(err)
	}
	binding, err := client.Verify(t.Context(), req.Workflow.Binding)
	if err != nil {
		t.Fatal(err)
	}
	if binding.QueueScope != "" {
		t.Fatal("hosted session retained a queue scope")
	}
	req.Workflow.Binding = binding
	if _, err := client.Create(t.Context(), req); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("create error=%v", err)
	}
	session, found, err := client.Find(t.Context(), req)
	if err != nil || !found || session.ID != testSession || session.EnvironmentID != testEnv {
		t.Fatalf("recovery found=%v session=%+v error=%v", found, session, err)
	}
	observed, err := client.Observe(t.Context(), req, session.ID, task.Claim{})
	if err != nil || !observed.Connected || observed.Failed {
		t.Fatalf("hosted managed observation %+v error=%v", observed, err)
	}
	calls, err := client.ListCalls(t.Context(), req, session.ID)
	if err != nil || len(calls) != 1 || calls[0].ID != "sevt_root" || calls[0].Name != "workflow_result" {
		t.Fatalf("root-only calls %+v error=%v", calls, err)
	}
	reply := task.ToolReply{Call: calls[0], Content: `{"result_id":"result_saved"}`}
	if err := client.SubmitReply(t.Context(), req, session.ID, reply); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("reply error=%v", err)
	}
	mu.Lock()
	rootReply := replyEvent
	replyEvent = strings.Replace(rootReply, "{", `{"session_thread_id":"sthr_child",`, 1)
	mu.Unlock()
	if confirmed, err := client.HasReply(t.Context(), req, session.ID, reply); err != nil || confirmed {
		t.Fatalf("subthread tool reply confirmed a root delivery: %v %v", confirmed, err)
	}
	mu.Lock()
	replyEvent = rootReply
	mu.Unlock()
	if confirmed, err := client.HasReply(t.Context(), req, session.ID, reply); err != nil || !confirmed {
		t.Fatalf("reply confirmation=%v error=%v", confirmed, err)
	}
	message := task.Message{ID: "msg_1", Text: "Read the saved result.\n"}
	if err := client.SendMessage(t.Context(), req, session.ID, message); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("message error=%v", err)
	}
	mu.Lock()
	rootMessage := messageEvent
	messageEvent = strings.Replace(rootMessage, "{", `{"session_thread_id":"sthr_child",`, 1)
	mu.Unlock()
	if confirmed, err := client.HasMessage(t.Context(), req, session.ID, message); err != nil || confirmed {
		t.Fatalf("subthread message confirmed a root delivery: %v %v", confirmed, err)
	}
	mu.Lock()
	messageEvent = rootMessage
	mu.Unlock()
	if confirmed, err := client.HasMessage(t.Context(), req, session.ID, message); err != nil || !confirmed {
		t.Fatalf("message confirmation=%v error=%v", confirmed, err)
	}
	message.Text = "different text under original operation"
	if confirmed, err := client.HasMessage(t.Context(), req, session.ID, message); confirmed || (err != nil && !errors.Is(err, task.ErrUnknown)) {
		t.Fatalf("mismatched message confirmation=%v error=%v", confirmed, err)
	}
	forged := reply
	forged.Call.ID = "sevt_external"
	forged.Call.Name = "workflow_delegate"
	forged.Call.Arguments = `{"role":"outside","text":"Already handled"}`
	if err := client.SubmitReply(t.Context(), req, session.ID, forged); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("externally settled call accepted a duplicate reply: %v", err)
	}
	forged = reply
	forged.Call.Arguments = `{"outcome":"failed","outputs":[]}`
	if err := client.SubmitReply(t.Context(), req, session.ID, forged); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("altered provenance error=%v", err)
	}
	if _, _, err := client.Claim(t.Context(), binding); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("hosted queue error=%v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if createCount != 1 || replyCount != 1 || messageCount != 1 {
		t.Fatalf("mutation counts create=%d reply=%d message=%d", createCount, replyCount, messageCount)
	}
}

func TestComposeTeamSystemPreservesSupportedManagedAgentPrompt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, saved, instructions, want string
		invalid                         bool
	}{
		{name: "saved whitespace", saved: `"  Base\nInstructions  "`, instructions: "Workflow tool protocol", want: "  Base\nInstructions  \n\nWorkflow tool protocol"},
		{name: "missing", instructions: "Workflow tool protocol", want: "Workflow tool protocol"},
		{name: "null", saved: `null`, instructions: "Workflow tool protocol", want: "Workflow tool protocol"},
		{name: "unexpected block array", saved: `[{"type":"text","text":"Block","cache_control":{"type":"ephemeral"}}]`, instructions: "Workflow tool protocol", invalid: true},
		{name: "combined prompt exceeds limit", saved: `"Base"`, instructions: strings.Repeat("é", 99_999), invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			system, err := composeTeamSystem(json.RawMessage(tc.saved), tc.instructions)
			if tc.invalid {
				if !errors.Is(err, task.ErrInvalid) {
					t.Fatalf("invalid system prompt error=%v", err)
				}
				return
			}
			if err != nil || system != tc.want {
				t.Fatalf("system prompt did not preserve instructions: %v", err)
			}
		})
	}
}
