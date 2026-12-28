package anthropic

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestVerifyRetiredClaimRequiresExactStoppedWorkAndAbsentSession(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, work                string
		workStatus, sessionStatus int
		verified, sessionRead     bool
		want                      error
	}{
		{name: "retired", work: workJSON("stopped", "", "", "private-secret"), sessionStatus: 404, verified: true, sessionRead: true},
		{name: "session alive", work: workJSON("stopped", "", "", "private-secret"), sessionStatus: 200, sessionRead: true},
		{name: "session unavailable", work: workJSON("stopped", "", "", "private-secret"), sessionStatus: 503, sessionRead: true, want: task.ErrUnavailable},
		{name: "work active", work: workJSON("active", "", "", "private-secret")},
		{name: "work absent", workStatus: 404, want: task.ErrNotFound},
		{name: "foreign environment", work: strings.ReplaceAll(workJSON("stopped", "", "", "private-secret"), testEnv, "env_foreign"), want: task.ErrUnknown},
		{name: "foreign session", work: strings.ReplaceAll(workJSON("stopped", "", "", "private-secret"), testSession, "sesn_foreign"), want: task.ErrUnknown},
		{name: "foreign work", work: strings.ReplaceAll(workJSON("stopped", "", "", "private-secret"), testWork, "work_foreign"), want: task.ErrUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var sessions atomic.Int32
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Error("retired verification mutated provider")
					w.WriteHeader(405)
					return
				}
				switch r.URL.Path {
				case testWorkPath + "/" + testWork:
					if tc.workStatus != 0 {
						w.WriteHeader(tc.workStatus)
						return
					}
					_, _ = io.WriteString(w, tc.work)
				case testSessionPath:
					sessions.Add(1)
					w.WriteHeader(tc.sessionStatus)
					if tc.sessionStatus == 200 {
						_, _ = io.WriteString(w, sessionJSON(testCreate(), testSession, "running"))
					} else {
						_, _ = io.WriteString(w, `{"error":"private-secret"}`)
					}
				default:
					t.Error("retired verification used poll, ack, stop, or unexpected endpoint")
					w.WriteHeader(400)
				}
			})
			binding := testBinding()
			client.bindTestScopes(&binding)
			verified, err := client.VerifyRetiredClaim(t.Context(), binding, task.Claim{ID: testWork, SessionID: testSession})
			if verified != tc.verified || !errors.Is(err, tc.want) || (sessions.Load() > 0) != tc.sessionRead {
				t.Fatalf("retired verification: verified=%v err=%v sessionReads=%d", verified, err, sessions.Load())
			}
			if err != nil && strings.Contains(err.Error(), "private-secret") {
				t.Fatal("read verification leaked provider response")
			}
		})
	}
}

func retiredTestConfig() Config {
	return Config{BaseURL: "http://127.0.0.1", Account: "local", WorkspaceID: testWorkspace, APIKey: testAPIKey,
		EnvironmentKeys: map[string]string{testEnv: testEnvironmentKey, "env_other": "fixture-other-key"}}
}

func TestRetiredWorkPolicyIsExactAndFrozenInRuntimeScope(t *testing.T) {
	t.Parallel()
	for _, inferred := range []bool{false, true} {
		name := "explicit workspace"
		if inferred {
			name = "inferred workspace"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			config := retiredTestConfig()
			if inferred {
				config.WorkspaceID = ""
			}
			original, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			config.RetiredWork = []task.RetiredWork{{EnvironmentID: testEnv, WorkID: testWork, SessionID: testSession}, {EnvironmentID: testEnv, WorkID: "work_second", SessionID: "sesn_second"}}
			client, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			config.RetiredWork[0], config.RetiredWork[1] = config.RetiredWork[1], config.RetiredWork[0]
			reordered, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			binding := testBinding()
			client.bindTestScopes(&binding)
			if binding.RuntimeScope == original.bindingScope(binding) || binding.RuntimeScope != reordered.bindingScope(binding) {
				t.Fatal("retirement authority not frozen deterministically")
			}
			if client.queueScope(testEnv) != original.queueScope(testEnv) {
				t.Fatal("retirement configuration changed exclusive queue identity")
			}
			other := task.Binding{EnvironmentID: "env_other", Mode: task.OrchestratorManaged}
			if original.bindingScope(other) != client.bindingScope(other) {
				t.Fatal("retirement configuration changed unrelated environment scope")
			}
			observation := task.PollObservation{Received: true, HTTPStatus: 200, EnvironmentID: testEnv, WorkID: testWork, SessionID: testSession, State: "stopped", Failure: "unexpected_state"}
			if !client.KnownRetiredClaim(binding, observation) {
				t.Fatal("exact configured retired item rejected")
			}
			for _, change := range []func(*task.PollObservation){
				func(o *task.PollObservation) { o.EnvironmentID = "env_other" }, func(o *task.PollObservation) { o.WorkID = "work_other" },
				func(o *task.PollObservation) { o.SessionID = "sesn_other" }, func(o *task.PollObservation) { o.Received = false },
				func(o *task.PollObservation) { o.HTTPStatus = 0 }, func(o *task.PollObservation) { o.State = "active" },
				func(o *task.PollObservation) { o.Failure = "transport_error" },
			} {
				changed := observation
				change(&changed)
				if client.KnownRetiredClaim(binding, changed) {
					t.Fatal("retirement allowlist expanded beyond exact evidence")
				}
			}
			stale := binding
			stale.RuntimeScope = original.bindingScope(binding)
			if client.KnownRetiredClaim(stale, observation) {
				t.Fatal("new retirement authority applied to old accepted scope")
			}

			config.RetiredWork[1].SessionID = "mutated-after-construction"
			if !client.KnownRetiredClaim(binding, task.PollObservation{Received: true, HTTPStatus: 200, EnvironmentID: testEnv, WorkID: testWork, SessionID: testSession, State: "stopped", Failure: "unexpected_state"}) {
				t.Fatal("caller mutated client retirement configuration")
			}
		})
	}
}

func TestRetiredWorkConfigurationRejectsInvalidAndDuplicateIdentities(t *testing.T) {
	t.Parallel()
	valid := task.RetiredWork{EnvironmentID: testEnv, WorkID: testWork, SessionID: testSession}
	for _, tc := range []struct {
		name    string
		records []task.RetiredWork
	}{
		{name: "duplicate", records: []task.RetiredWork{valid, valid}},
		{name: "conflicting session", records: []task.RetiredWork{valid, {EnvironmentID: testEnv, WorkID: testWork, SessionID: "sesn_other"}}},
		{name: "invalid identity", records: []task.RetiredWork{{EnvironmentID: testEnv, WorkID: "../work", SessionID: testSession}}},
		{name: "unknown environment", records: []task.RetiredWork{{EnvironmentID: "env_unconfigured", WorkID: testWork, SessionID: testSession}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := retiredTestConfig()
			config.RetiredWork = tc.records
			if _, err := New(config); !errors.Is(err, task.ErrInvalid) {
				t.Fatalf("invalid retirement config accepted: %v", err)
			}
		})
	}
}

func TestObserveClaimUsesExplicitReclaimDelay(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != testWorkPath+"/poll" || r.URL.Query().Encode() != "reclaim_older_than_ms=3153600000000" {
			t.Error("poll did not use exact bounded reclaim setting")
		}
		_, _ = io.WriteString(w, "null")
	})
	binding := testBinding()
	client.bindTestScopes(&binding)
	if _, found, _, err := client.ObserveClaim(t.Context(), binding); err != nil || found {
		t.Fatalf("empty poll failed: %v", err)
	}
}

func TestObserveClaimSkipsPendingButReportsFreshStoppedDelivery(t *testing.T) {
	t.Parallel()
	var polls atomic.Int32
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		threshold, err := strconv.ParseInt(r.URL.Query().Get("reclaim_older_than_ms"), 10, 64)
		if err != nil {
			t.Error("missing or invalid reclaim threshold")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Model an unacknowledged delivery from a year ago ahead of fresh work.
		if threshold <= (365 * 24 * time.Hour).Milliseconds() {
			_, _ = io.WriteString(w, strings.ReplaceAll(workJSON("stopped", "", "", ""), testWork, "work_pending"))
			return
		}
		if polls.Add(1) == 1 {
			_, _ = io.WriteString(w, workJSON("stopped", "", "", ""))
			return
		}
		_, _ = io.WriteString(w, "null")
	})
	binding := testBinding()
	client.bindTestScopes(&binding)
	claim, found, observation, err := client.ObserveClaim(t.Context(), binding)
	if !errors.Is(err, task.ErrUnknown) || !found || claim.ID != testWork || observation.State != "stopped" || observation.Failure != "unexpected_state" {
		t.Fatal("fresh stopped delivery must remain visible and rejected")
	}
	if _, found, _, err := client.ObserveClaim(t.Context(), binding); err != nil || found {
		t.Fatal("pending delivery was reclaimed")
	}
}
