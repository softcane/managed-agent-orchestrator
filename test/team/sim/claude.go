package sim

import (
	"net/http"
	"strconv"
	"strings"
)

func nextItem(session *Session) string { return strconv.Itoa(len(session.items) + 1) }

func (s *Simulator) claude(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	if r.Method == http.MethodDelete && (strings.HasPrefix(path, "agents/") || strings.HasPrefix(path, "environments/")) {
		s.stats.ReusableDeletes++
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if id, ok := strings.CutPrefix(path, "agents/"); ok && r.Method == http.MethodGet {
		writeJSON(w, map[string]any{"id": id, "type": "agent", "version": 7, "tools": []any{}})
		return
	}
	if id, ok := strings.CutPrefix(path, "environments/"); ok && r.Method == http.MethodGet && !strings.Contains(id, "/") {
		mode := "cloud"
		if s.environmentKey(id) != "" {
			mode = "self_hosted"
		}
		writeJSON(w, map[string]any{"id": id, "type": "environment", "config": map[string]string{"type": mode}})
		return
	}
	if path == "sessions" {
		if r.Method == http.MethodGet {
			s.list(w, r, "anthropic")
			return
		}
		var request struct {
			Environment string            `json:"environment_id"`
			Agent       map[string]any    `json:"agent"`
			Metadata    map[string]string `json:"metadata"`
			Events      []struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"initial_events"`
		}
		if r.Method != http.MethodPost || !readJSON(w, r, &request) {
			return
		}
		if len(request.Events) != 1 || len(request.Events[0].Content) != 1 ||
			request.Agent["version"] != float64(7) || request.Agent["type"] != "agent_with_overrides" ||
			!containsWorkflowTools(request.Agent["tools"], "custom", "input_schema") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		agent, _ := request.Agent["id"].(string)
		s.create(w, "anthropic", agent, request.Events[0].Content[0].Text, request.Metadata, map[string]any{
			"type": "session", "status": "idle", "environment_id": request.Environment,
			"agent": request.Agent, "metadata": request.Metadata,
		})
		return
	}
	path = strings.TrimPrefix(path, "sessions/")
	id, endpoint, _ := strings.Cut(path, "/")
	session := s.session(id)
	if session == nil || session.Deleted || session.Provider != "anthropic" {
		http.NotFound(w, r)
		return
	}
	switch r.Method + " " + endpoint {
	case "GET ":
		writeJSON(w, session.resource)
	case "DELETE ":
		if session.activeRun != "" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		s.close(w, session)
	case "GET events":
		page(w, session.items)
	case "POST events":
		s.claudeEvents(w, r, session)
	default:
		http.NotFound(w, r)
	}
}

func (s *Simulator) claudeEvents(w http.ResponseWriter, r *http.Request, session *Session) {
	var input struct {
		Events []struct {
			Type    string           `json:"type"`
			ToolID  string           `json:"custom_tool_use_id"`
			IsError bool             `json:"is_error"`
			Content []map[string]any `json:"content"`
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
	item := map[string]any{
		"id": "event_fixture_" + nextItem(session), "type": event.Type, "content": event.Content,
	}
	if event.Type == "user.interrupt" {
		if len(event.Content) != 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.stats.Interrupts++
		session.items = append(session.items, item)
		session.claudeStatus("idle")
		page(w, []map[string]any{item})
		return
	}
	if len(event.Content) != 1 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	text, _ := event.Content[0]["text"].(string)
	switch event.Type {
	case "user.message":
		s.stats.Sends++
		if s.faults.LoseSend {
			s.faults.LoseSend = false
			dropResponse(w)
			return
		}
		session.Messages = append(session.Messages, text)
	case "user.custom_tool_result":
		s.stats.Replies++
		session.Replies[event.ToolID] = Reply{Content: text, IsError: event.IsError}
		item["custom_tool_use_id"], item["is_error"] = event.ToolID, event.IsError
	default:
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	session.items = append(session.items, item)
	page(w, []map[string]any{item})
}

func (s *Session) claudeStatus(status string) {
	if status != "running" && s.activeRun != "" {
		s.workflowRunEvent("workflow_run.status_ended")
		s.activeRun = ""
	}
	s.resource["status"] = status
	s.items = append(s.items, map[string]any{
		"id": "event_fixture_" + nextItem(s), "type": "session.status_" + status,
	})
}

func (s *Session) workflowRunEvent(eventType string) {
	s.items = append(s.items, map[string]any{
		"id": "event_fixture_" + nextItem(s), "type": eventType, "workflow_run_id": s.activeRun,
	})
}
