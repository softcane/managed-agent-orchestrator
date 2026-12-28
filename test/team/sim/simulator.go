// Package sim models the documented session history and event APIs using in-memory state.
package sim

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// OpenAIKey authenticates the fixture's primary OpenAI account.
const OpenAIKey = "fixture-openai-key"

// ClaudeKey authenticates the fixture's Claude account.
const ClaudeKey = "fixture-claude-key"

// Call represents a model-emitted function request on a named root turn.
type Call struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// Reply records a native provider tool response.
type Reply struct {
	Content string `json:"content"`
	IsError bool   `json:"is_error"`
}

// Session exposes fixture-only conversation evidence.
type Session struct {
	ID       string            `json:"id"`
	Provider string            `json:"provider"`
	Agent    string            `json:"agent"`
	Input    string            `json:"input"`
	Deleted  bool              `json:"deleted"`
	Replies  map[string]Reply  `json:"replies"`
	Messages []string          `json:"messages"`
	Metadata map[string]string `json:"metadata"`

	resource         map[string]any
	calls            []Call
	items            []map[string]any
	turns            map[string]string
	activeRun        string
	workState        string
	workPolled       time.Time
	workAcknowledged bool
	workHeartbeat    bool
}

// Faults drops selected HTTP responses once.
type Faults struct {
	LoseCreate bool `json:"lose_create"`
	OmitCreate bool `json:"omit_create"`
	LoseSend   bool `json:"lose_send"`
}

// Stats counts native mutations and peak open sessions.
type Stats struct {
	Creates            int `json:"creates"`
	Deletes            int `json:"deletes"`
	Replies            int `json:"replies"`
	Sends              int `json:"sends"`
	Peak               int `json:"peak"`
	Cancels            int `json:"cancels"`
	Interrupts         int `json:"interrupts"`
	StoppedAckAttempts int `json:"stopped_ack_attempts"`
	QueuePolls         int `json:"queue_polls"`
	ReusableDeletes    int `json:"reusable_deletes"`
}

// Simulator serves loopback provider and fixture controls.
type Simulator struct {
	// EnvironmentID optionally isolates the simulated self-hosted queue.
	EnvironmentID string

	mu       sync.Mutex
	sessions []*Session
	faults   Faults
	stats    Stats
}

func (s *Simulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.HasPrefix(r.URL.Path, "/fixture/") {
		s.fixture(w, r)
		return
	}
	switch r.Header.Get("Authorization") {
	case "Bearer " + OpenAIKey, "Bearer " + OpenAIKey + "-review":
		if strings.HasPrefix(r.URL.Path, "/v1/agents/") {
			s.openAI(w, r)
			return
		}
	case "Bearer " + ClaudeKey, "Bearer " + ClaudeEnvironmentKey, "Bearer " + ClaudeStandbyKey:
		environment, path, work := strings.Cut(strings.TrimPrefix(r.URL.Path, "/v1/environments/"), "/work")
		if work && s.environmentKey(environment) != "" {
			s.claudeWork(w, r, environment, path)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+ClaudeKey {
			break
		}
		s.claude(w, r)
		return
	}
	w.WriteHeader(http.StatusUnauthorized)
}

func (s *Simulator) fixture(w http.ResponseWriter, r *http.Request) {
	switch r.Method + " " + r.URL.Path {
	case "GET /fixture/sessions":
		writeJSON(w, s.sessions)
	case "GET /fixture/stats":
		writeJSON(w, s.stats)
	case "POST /fixture/native-activity":
		s.nativeActivity(w, r)
	case "POST /fixture/claude-connected", "POST /fixture/claude-work-status":
		s.claudeWorkFixture(w, r)
	case "POST /fixture/faults":
		if !readJSON(w, r, &s.faults) {
			return
		}
	case "POST /fixture/call":
		var command struct {
			Session string `json:"session"`
			Call    Call   `json:"call"`
		}
		if !readJSON(w, r, &command) {
			return
		}
		session := s.session(command.Session)
		if session == nil || session.Deleted || command.Call.ID == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		session.calls = append(session.calls, command.Call)
		session.turns[callTurn(command.Call.ID)] = "completed"
		session.items = append(session.items, session.nativeCall(command.Call))
	default:
		http.NotFound(w, r)
	}
}

func (s *Simulator) session(id string) *Session {
	for _, session := range s.sessions {
		if session.ID == id {
			return session
		}
	}
	return nil
}

func (s *Simulator) nativeActivity(w http.ResponseWriter, r *http.Request) {
	var command struct {
		Session       string `json:"session"`
		EnvironmentID string `json:"environment_id"`
		State         string `json:"state"`
	}
	if !readJSON(w, r, &command) {
		return
	}
	session := s.session(command.Session)
	if session == nil || session.Deleted {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	switch command.State {
	case "active":
		environment := session.resource["environment_id"]
		if session.Provider == "openai" {
			resource, _ := session.resource["environment"].(map[string]any)
			environment = resource["id"]
		}
		if command.EnvironmentID == "" || command.EnvironmentID != environment || session.resource["status"] != "idle" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if session.Provider == "openai" {
			session.turns[executionTurn] = "in_progress"
			session.resource["status"] = "in_progress"
		} else {
			session.activeRun = "run_" + nextItem(session)
			session.workflowRunEvent("workflow_run.created")
			session.claudeStatus("running")
		}
	case "failed":
		if session.Provider == "openai" {
			if session.turns[executionTurn] == "in_progress" {
				session.turns[executionTurn] = "failed"
			}
			session.resource["status"] = "failed"
		} else {
			session.claudeStatus("terminated")
		}
	default:
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Simulator) create(w http.ResponseWriter, provider, agent, input string,
	metadata map[string]string, resource map[string]any,
) {
	id := fmt.Sprintf("sess_%03d", s.stats.Creates+1)
	resource["id"] = id
	session := &Session{
		ID: id, Provider: provider, Agent: agent, Input: input,
		Replies: make(map[string]Reply), Metadata: metadata,
		resource: resource, items: []map[string]any{}, turns: map[string]string{},
	}
	s.stats.Creates++
	if s.faults.OmitCreate {
		s.faults.OmitCreate = false
		dropResponse(w)
		return
	}
	// Self-hosted work is visible immediately, even before a worker polls.
	// Deleting the session alone does not stop its queued item.
	if s.isClaudeWork(session) {
		session.workState = "queued"
	}
	s.sessions = append(s.sessions, session)
	s.stats.Peak = max(s.stats.Peak, len(s.sessions)-s.stats.Deletes)
	if s.faults.LoseCreate {
		s.faults.LoseCreate = false
		dropResponse(w)
		return
	}
	writeJSON(w, session.resource)
}

func (s *Simulator) close(w http.ResponseWriter, session *Session) {
	session.Deleted = true
	s.stats.Deletes++
	w.WriteHeader(http.StatusNoContent)
}

func (s *Simulator) list(w http.ResponseWriter, r *http.Request, provider string) {
	items := make([]map[string]any, 0)
	for _, session := range s.sessions {
		if session.Provider != provider || session.Deleted {
			continue
		}
		matches := true
		for key, values := range r.URL.Query() {
			if name, ok := strings.CutPrefix(key, "metadata["); ok {
				matches = matches && session.Metadata[strings.TrimSuffix(name, "]")] == values[0]
			}
		}
		if matches {
			items = append(items, session.resource)
		}
	}
	page(w, items)
}

func page(w http.ResponseWriter, records []map[string]any) {
	writeJSON(w, map[string]any{"data": records, "has_more": false, "next_page": nil})
}

func writeJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(data)
}

func readJSON(w http.ResponseWriter, r *http.Request, data any) bool {
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(data) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return false
	}
	return true
}

func dropResponse(w http.ResponseWriter) {
	connection, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	_ = connection.Close()
}

func (s *Session) nativeCall(call Call) map[string]any {
	if s.Provider == "anthropic" {
		return map[string]any{
			"type": "agent.custom_tool_use", "id": call.ID, "name": call.Name, "input": call.Arguments,
		}
	}
	return map[string]any{
		"type": "function_call", "id": "item_" + call.ID, "call_id": call.ID,
		"name": call.Name, "arguments": call.Arguments, "turn_id": callTurn(call.ID),
	}
}

func containsWorkflowTools(raw any, toolType, schemaField string) bool {
	tools, ok := raw.([]any)
	if !ok {
		return false
	}
	available := make(map[string]bool, len(tools))
	for _, item := range tools {
		tool, _ := item.(map[string]any)
		name, ok := tool["name"].(string)
		schema, _ := tool[schemaField].(map[string]any)
		if ok && tool["type"] == toolType && schema["type"] == "object" {
			available[name] = true
		}
	}
	for _, name := range []string{"workflow_delegate", "workflow_read_result", "workflow_message", "workflow_status", "workflow_result"} {
		if !available[name] {
			return false
		}
	}
	return true
}
