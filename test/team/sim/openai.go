package sim

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

func callTurn(callID string) string { return "turn_" + callID }

const executionTurn = "turn_fixture_execution"

func (s *Simulator) openAI(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/agents/")
	token := r.Header.Get("Authorization")
	if r.Method == http.MethodDelete && path != "sessions" && !strings.HasPrefix(path, "sessions/") {
		s.stats.ReusableDeletes++
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if id, ok := strings.CutPrefix(path, "environments/templates/"); ok && r.Method == http.MethodGet {
		if !validAccount(token, id) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		writeJSON(w, map[string]any{"id": id, "object": "agent.environment.template"})
		return
	}
	if !strings.HasPrefix(path, "sessions") && r.Method == http.MethodGet {
		if !validAccount(token, path) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		writeJSON(w, map[string]any{
			"id": path, "object": "agent", "instructions": "Compute and review fixture sales.",
			"tools": []any{}, "model": "fixture-model",
		})
		return
	}
	if path == "sessions" {
		if r.Method == http.MethodGet {
			s.list(w, r, "openai")
			return
		}
		var request struct {
			Agent       string            `json:"agent_id"`
			Environment map[string]any    `json:"environment"`
			Metadata    map[string]string `json:"metadata"`
			Input       string            `json:"input"`
			Override    map[string]any    `json:"agent"`
			Review      string            `json:"review"`
		}
		if r.Method != http.MethodPost || !readJSON(w, r, &request) {
			return
		}
		if !validAccount(token, request.Agent) || request.Environment == nil ||
			!containsWorkflowTools(request.Override["tools"], "function", "parameters") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		request.Environment["id"] = fmt.Sprintf("provider_environment_%03d", s.stats.Creates+1)
		if request.Environment["type"] == "self_hosted" {
			request.Environment["remote_url"] = "wss://fixture-relay.invalid/exec"
		}
		s.create(w, "openai", request.Agent, request.Input, request.Metadata, map[string]any{
			"object": "agent.session", "status": "idle", "environment": request.Environment,
			"agent": map[string]any{"id": request.Agent}, "metadata": request.Metadata, "review": request.Review,
		})
		return
	}
	path = strings.TrimPrefix(path, "sessions/")
	id, endpoint, _ := strings.Cut(path, "/")
	session := s.session(id)
	if session == nil || session.Deleted || session.Provider != "openai" {
		http.NotFound(w, r)
		return
	}
	if !validAccount(token, session.Agent) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if strings.HasPrefix(endpoint, "turns/") && r.Method == http.MethodGet {
		handleTurn(w, r, session, strings.TrimPrefix(endpoint, "turns/"))
		return
	}
	switch r.Method + " " + endpoint {
	case "GET ":
		pending := make([]map[string]any, 0)
		for _, call := range session.calls {
			if _, replied := session.Replies[call.ID]; !replied {
				pending = append(pending, session.nativeCall(call))
			}
		}
		session.resource["required_actions"] = pending
		writeJSON(w, session.resource)
	case "DELETE ":
		if session.turns[executionTurn] == "in_progress" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		s.close(w, session)
	case "GET items":
		openAIPage(w, r, session.items)
	case "GET turns":
		records := make([]map[string]any, 0, len(session.turns))
		for _, id := range slices.Sorted(maps.Keys(session.turns)) {
			records = append(records, turnResource(session, id))
		}
		openAIPage(w, r, records)
	case "POST events":
		s.openAIEvents(w, r, session)
	default:
		http.NotFound(w, r)
	}
}

func handleTurn(w http.ResponseWriter, r *http.Request, session *Session, path string) {
	turnID, endpoint, _ := strings.Cut(path, "/")
	if session.turns[turnID] == "" {
		http.NotFound(w, r)
		return
	}
	switch endpoint {
	case "":
		writeJSON(w, turnResource(session, turnID))
	case "items":
		items := make([]map[string]any, 0)
		for _, item := range session.items {
			if item["turn_id"] == turnID {
				items = append(items, item)
			}
		}
		openAIPage(w, r, items)
	default:
		http.NotFound(w, r)
	}
}

func turnResource(session *Session, id string) map[string]any {
	return map[string]any{"id": id, "session_id": session.ID, "status": session.turns[id], "started_at": 42}
}

func openAIPage(w http.ResponseWriter, r *http.Request, records []map[string]any) {
	ordered := slices.Clone(records)
	query := r.URL.Query()
	if query.Get("order") == "desc" {
		slices.Reverse(ordered)
	}
	if after := query.Get("after"); after != "" {
		index := slices.IndexFunc(ordered, func(item map[string]any) bool { return item["id"] == after })
		if index < 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ordered = ordered[index+1:]
	}
	limit, err := strconv.Atoi(query.Get("limit"))
	if err != nil || limit < 1 || limit > 100 {
		limit = 100
	}
	if len(ordered) > limit {
		writeJSON(w, map[string]any{"data": ordered[:limit], "has_more": true, "last_id": ordered[limit-1]["id"]})
		return
	}
	writeJSON(w, map[string]any{"data": ordered, "has_more": false})
}

func (s *Simulator) openAIEvents(w http.ResponseWriter, r *http.Request, session *Session) {
	var input struct {
		Events []struct {
			Type    string `json:"type"`
			CallID  string `json:"call_id"`
			TurnID  string `json:"turn_id"`
			Output  string `json:"output"`
			Success bool   `json:"success"`
			Error   string `json:"error"`
			Input   []struct {
				Type    string           `json:"type"`
				Role    string           `json:"role"`
				Content []map[string]any `json:"content"`
			} `json:"input"`
		} `json:"events"`
	}
	if !readJSON(w, r, &input) {
		return
	}
	if len(input.Events) != 1 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	event := input.Events[0]
	item := map[string]any{"id": "item_fixture_" + nextItem(session)}
	switch event.Type {
	case "agent.session.input.message":
		if len(event.Input) != 1 || len(event.Input[0].Content) != 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.stats.Sends++
		if s.faults.LoseSend {
			s.faults.LoseSend = false
			dropResponse(w)
			return
		}
		text, _ := event.Input[0].Content[0]["text"].(string)
		session.Messages = append(session.Messages, text)
		turn := "turn_message_" + nextItem(session)
		session.turns[turn] = "completed"
		item["turn_id"] = turn
		item["type"], item["role"], item["content"] = "message", "user", event.Input[0].Content
	case "agent.session.input.tool_result":
		if event.CallID == "" || event.TurnID != callTurn(event.CallID) || session.turns[event.TurnID] == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.stats.Replies++
		content := event.Output
		if !event.Success && event.Error != "" {
			content = event.Error
		}
		session.Replies[event.CallID] = Reply{Content: content, IsError: !event.Success}
		item["type"], item["call_id"], item["turn_id"] = "function_call_output", event.CallID, event.TurnID
		if event.Success {
			item["status"], item["output"] = "completed", event.Output
		} else {
			item["status"], item["error"] = "failed", event.Error
		}
	case "agent.session.input.cancel":
		if r.Header.Get("Idempotency-Key") == "" || session.turns[executionTurn] != "in_progress" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		s.stats.Cancels++
		session.turns[executionTurn] = "cancelled"
		session.resource["status"] = "idle"
		w.WriteHeader(http.StatusOK)
		return
	default:
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	session.items = append(session.items, item)
	w.WriteHeader(http.StatusOK)
}

func validAccount(token, resource string) bool {
	key := OpenAIKey
	if strings.HasSuffix(resource, "_reviewer") {
		key += "-review"
	}
	return token == "Bearer "+key
}
