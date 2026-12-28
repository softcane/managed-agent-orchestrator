package sim

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// ClaudeEnvironment is the default self-hosted fixture work queue.
	ClaudeEnvironment = "fixture_self_hosted"
	// ClaudeEnvironmentKey authenticates work mutations in the fixture queue.
	ClaudeEnvironmentKey = "fixture-claude-environment-key"
	// ClaudeStandbyKey is distinct so crossing queue credentials fails the test.
	ClaudeStandbyKey = "fixture-standby-key"
	claudeTimestamp  = "2026-01-01T00:00:00Z"
)

// ClaudeWorkSecret is a fixture-only credential unique to a simulated session.
func ClaudeWorkSecret(sessionID string) string { return "fixture-work-secret-sensitive:" + sessionID }

func (s *Simulator) claudeEnvironment() string {
	if s.EnvironmentID != "" {
		return s.EnvironmentID
	}
	return ClaudeEnvironment
}

func (s *Simulator) environmentKey(id string) string {
	switch id {
	case s.claudeEnvironment():
		return ClaudeEnvironmentKey
	case s.claudeEnvironment() + "_standby":
		return ClaudeStandbyKey
	default:
		return ""
	}
}

func (s *Simulator) claudeWork(w http.ResponseWriter, r *http.Request, environment, path string) {
	key := s.environmentKey(environment)
	auth := r.Header.Get("Authorization")
	if path == "/poll" && r.Method == http.MethodGet && auth == "Bearer "+key {
		s.stats.QueuePolls++
		reclaimMS, err := strconv.ParseInt(r.URL.Query().Get("reclaim_older_than_ms"), 10, 64)
		if err != nil {
			reclaimMS = 5000
		}
		now := time.Now()
		for _, session := range s.sessions {
			if session.resource["environment_id"] != environment || session.workAcknowledged || (session.workState != "queued" && session.workState != "stopped") {
				continue
			}
			// Stopping an item does not remove its outstanding queue delivery.
			if !session.workPolled.IsZero() && now.Sub(session.workPolled).Milliseconds() < reclaimMS {
				continue
			}
			session.workPolled = now
			result := session.claudeWorkView()
			result["secret"] = ClaudeWorkSecret(session.ID)
			writeJSON(w, result)
			return
		}
		writeJSON(w, nil)
		return
	}
	if path == "" && r.Method == http.MethodGet && auth == "Bearer "+key {
		var records = make([]map[string]any, 0)
		for _, session := range s.sessions {
			if session.resource["environment_id"] == environment && session.workState != "" {
				records = append(records, session.claudeWorkView())
			}
		}
		page(w, records)
		return
	}
	id, endpoint, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	session := s.session(strings.TrimPrefix(id, "work_"))
	if session == nil || id != "work_"+session.ID || session.resource["environment_id"] != environment || session.workState == "" {
		http.NotFound(w, r)
		return
	}
	switch {
	case r.Method == http.MethodGet && endpoint == "" && auth == "Bearer "+ClaudeKey:
		writeJSON(w, session.claudeWorkView())
	case r.Method == http.MethodPost && endpoint == "ack" && session.workState == "stopped":
		s.stats.StoppedAckAttempts++
		http.NotFound(w, r)
	case r.Method == http.MethodPost && endpoint == "ack" && auth == "Bearer "+key && !session.workPolled.IsZero() && session.workState == "queued":
		session.workAcknowledged = true
		session.workState = "starting"
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && endpoint == "stop" && auth == "Bearer "+key:
		session.workState = "stopped"
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}

func (s *Simulator) isClaudeWork(session *Session) bool {
	id, _ := session.resource["environment_id"].(string)
	return session.Provider == "anthropic" && s.environmentKey(id) != ""
}

func (s *Session) claudeWorkView() map[string]any {
	work := map[string]any{
		"id": "work_" + s.ID, "type": "work", "environment_id": s.resource["environment_id"],
		"state": s.workState, "data": map[string]string{"type": "session", "id": s.ID},
	}
	if s.workAcknowledged {
		work["acknowledged_at"] = claudeTimestamp
	}
	if s.workHeartbeat {
		work["latest_heartbeat_at"] = claudeTimestamp
	}
	return work
}

func (s *Simulator) claudeWorkFixture(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Session string `json:"session"`
	}
	if !readJSON(w, r, &input) {
		return
	}
	session := s.session(input.Session)
	if r.URL.Path == "/fixture/claude-work-status" && session != nil && s.isClaudeWork(session) {
		writeJSON(w, session.claudeWorkView())
		return
	}
	if session == nil || !s.isClaudeWork(session) || session.Deleted || session.workState != "starting" {
		w.WriteHeader(http.StatusConflict)
		return
	}
	session.workHeartbeat = true
	session.workState = "active"
	w.WriteHeader(http.StatusNoContent)
}
