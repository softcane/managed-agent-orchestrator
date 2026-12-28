package sim

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestStoppedWorkDeliveryAndReclaim(t *testing.T) {
	t.Parallel()
	work := func(id, state string) *Session {
		return &Session{ID: id, workState: state, resource: map[string]any{"environment_id": ClaudeEnvironment}}
	}
	stopped := work("old", "stopped")
	stopped.Deleted = true
	fresh := work("new", "queued")
	s := &Simulator{sessions: []*Session{stopped, fresh}}
	poll := func(age, want string) {
		t.Helper()
		path := "/poll"
		if age != "" {
			path += "?reclaim_older_than_ms=" + age
		}
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+ClaudeEnvironmentKey)
		w := httptest.NewRecorder()
		s.claudeWork(w, r, ClaudeEnvironment, "/poll")
		var result struct {
			ID string `json:"id"`
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.ID != want {
			t.Fatalf("poll returned status %d and work %q, want %q", w.Code, result.ID, want)
		}
	}
	poll("3153600000000", "work_old")
	stopped.workPolled = time.Now().Add(-time.Hour)
	poll("60000", "work_old")
	stopped.workPolled = time.Now().Add(-time.Hour)
	poll("3153600000000", "work_new")
	poll("3153600000000", "")
	stopped.workPolled = time.Now()
	poll("", "")
	stopped.workPolled = time.Now().Add(-6 * time.Second)
	poll("", "work_old")
}

func TestAcknowledgedStoppedWorkStaysOffQueue(t *testing.T) {
	t.Parallel()
	for _, active := range []bool{false, true} {
		session := &Session{ID: "owned", Provider: "anthropic", workState: "queued",
			resource: map[string]any{"environment_id": ClaudeEnvironment}}
		s := &Simulator{sessions: []*Session{session}}
		request := func(method, path string, want int) string {
			t.Helper()
			r := httptest.NewRequest(method, path, nil)
			r.Header.Set("Authorization", "Bearer "+ClaudeEnvironmentKey)
			w := httptest.NewRecorder()
			s.claudeWork(w, r, ClaudeEnvironment, r.URL.Path)
			if w.Code != want {
				t.Fatalf("%s returned %d, want %d", path, w.Code, want)
			}
			return w.Body.String()
		}
		request(http.MethodGet, "/poll", http.StatusOK)
		request(http.MethodPost, "/work_owned/ack", http.StatusNoContent)
		if active {
			r := httptest.NewRequest(http.MethodPost, "/fixture/claude-connected", strings.NewReader(`{"session":"owned"}`))
			w := httptest.NewRecorder()
			s.claudeWorkFixture(w, r)
			if w.Code != http.StatusNoContent {
				t.Fatal("fixture could not activate acknowledged work")
			}
		}
		request(http.MethodPost, "/work_owned/stop", http.StatusNoContent)
		view := session.claudeWorkView()
		_, heartbeat := view["latest_heartbeat_at"]
		if view["state"] != "stopped" || view["acknowledged_at"] != claudeTimestamp || heartbeat != active {
			t.Fatal("stop lost acknowledgement or changed heartbeat history")
		}
		session.workPolled = time.Now().Add(-time.Hour)
		if strings.TrimSpace(request(http.MethodGet, "/poll", http.StatusOK)) != "null" {
			t.Fatal("acknowledged work reentered delivery after stop")
		}
	}
}
