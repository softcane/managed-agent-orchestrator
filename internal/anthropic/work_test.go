package anthropic

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestObserveClaimPreservesSafeRejectedWorkEvidence(t *testing.T) {
	t.Parallel()
	const sensitive = "secret-value-must-not-enter-observation"
	for _, tc := range []struct {
		name, state, acknowledged, failure string
	}{
		{name: "stopped", state: "stopped", failure: "unexpected_state"},
		{name: "active", state: "active", failure: "unexpected_state"},
		{name: "acknowledged", state: "starting", acknowledged: sensitive, failure: "already_acknowledged"},
		{name: "unrecognized state", state: sensitive, failure: "unexpected_state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var polls atomic.Int32
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != testWorkPath+"/poll" {
					t.Error("unexpected mutation or endpoint")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				polls.Add(1)
				_, _ = io.WriteString(w, workJSON(tc.state, tc.acknowledged, "", sensitive))
			})
			binding := testBinding()
			binding.RuntimeScope = client.runtimeScope(testEnv)
			claim, found, observation, err := client.ObserveClaim(t.Context(), binding)
			if !errors.Is(err, task.ErrUnknown) || !found || polls.Load() != 1 ||
				claim != (task.Claim{ID: testWork, SessionID: testSession}) || !observation.Received ||
				observation.WorkID != testWork || observation.SessionID != testSession || observation.EnvironmentID != testEnv ||
				observation.Failure != tc.failure || observation.HTTPStatus != http.StatusOK || !observation.SecretPresent ||
				observation.Acknowledged != (tc.acknowledged != "") {
				t.Fatalf("rejected poll evidence lost: found=%v error=%v", found, err)
			}
			expectedState := tc.state
			if tc.state == sensitive {
				expectedState = ""
			}
			if observation.State != expectedState {
				t.Error("state was not restricted to known values")
			}
			raw, marshalErr := json.Marshal(observation)
			if marshalErr != nil || strings.Contains(string(raw), sensitive) || strings.Contains(err.Error(), sensitive) {
				t.Fatal("poll observation exposed sensitive response values")
			}
		})
	}
}

func TestObserveClaimCapturesLostResponseAndHTTPFailuresWithoutRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, failure string
		status        int
	}{
		{name: "lost response", failure: "transport_error"},
		{name: "HTTP error", failure: "http_error", status: http.StatusServiceUnavailable},
		{name: "invalid response", failure: "invalid_response", status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var polls atomic.Int32
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != testWorkPath+"/poll" || r.Method != http.MethodGet {
					t.Error("unexpected endpoint")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				polls.Add(1)
				if tc.status == 0 {
					_, _ = io.Copy(io.Discard, r.Body)
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					_ = conn.Close()
					return
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, `{"secret":"do-not-expose-provider-body",`)
			})
			binding := testBinding()
			binding.RuntimeScope = client.runtimeScope(testEnv)
			claim, found, observation, err := client.ObserveClaim(t.Context(), binding)
			if !errors.Is(err, task.ErrUnknown) || found || claim != (task.Claim{}) || polls.Load() != 1 ||
				observation != (task.PollObservation{Failure: tc.failure, HTTPStatus: tc.status}) {
				t.Fatalf("uncertain poll lost safe diagnosis or retried: polls=%d found=%v error=%v", polls.Load(), found, err)
			}
			raw, marshalErr := json.Marshal(observation)
			if marshalErr != nil || strings.Contains(string(raw), "do-not-expose-provider-body") || strings.Contains(err.Error(), "do-not-expose-provider-body") {
				t.Fatal("uncertain poll leaked provider body")
			}
		})
	}
}

func TestObserveClaimEmptyPollPreservesDefinitiveEmptyResponse(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusOK, http.StatusNoContent} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()
			client := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				if status == http.StatusOK {
					_, _ = io.WriteString(w, "null")
				}
			})
			binding := testBinding()
			binding.RuntimeScope = client.runtimeScope(testEnv)
			claim, found, observation, err := client.ObserveClaim(t.Context(), binding)
			if err != nil || found || claim != (task.Claim{}) || observation != (task.PollObservation{Received: true, HTTPStatus: status, Failure: "empty"}) {
				t.Fatalf("empty queue response evidence was lost: found=%v err=%v", found, err)
			}
		})
	}
}

func TestFindClaimInspectsCompleteQueueWithSeparateCredentials(t *testing.T) {
	t.Parallel()
	var listCalls, confirmCalls atomic.Int32
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("cleanup inspection mutated provider")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case testWorkPath:
			listCalls.Add(1)
			if r.URL.Query().Get("limit") != "100" {
				t.Error("unbounded work listing")
			}
			switch r.URL.Query().Get("page") {
			case "":
				foreign := strings.ReplaceAll(strings.ReplaceAll(workJSON("active", "", "", "unrelated-secret"), testSession, "sesn_other"), testWork, "work_other")
				_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":"a+/="}`, foreign)
			case "a+/=":
				_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":"last"}`, workJSON("active", "", "", "must-not-return"))
			case "last":
				_, _ = io.WriteString(w, `{"data":[],"next_page":null}`)
			default:
				t.Error("incorrect pagination cursor")
				w.WriteHeader(http.StatusBadRequest)
			}
		case testWorkPath + "/" + testWork:
			confirmCalls.Add(1)
			if listCalls.Load() != 3 {
				t.Error("confirmed before complete uniqueness scan")
			}
			_, _ = io.WriteString(w, workJSON("starting", "", "", "also-must-not-return"))
		default:
			t.Error("inspection used poll or another unexpected endpoint")
			w.WriteHeader(http.StatusNotFound)
		}
	})
	binding := testBinding()
	binding.RuntimeScope = client.runtimeScope(testEnv)
	claim, found, err := client.FindClaim(t.Context(), binding, testSession)
	if err != nil || !found || claim != (task.Claim{ID: testWork, SessionID: testSession}) || confirmCalls.Load() != 1 {
		t.Fatalf("cleanup identity inspection failed: found=%v err=%v", found, err)
	}
}

func TestFindClaimRejectsAmbiguousMalformedAndIncompleteEvidence(t *testing.T) {
	t.Parallel()
	valid := workJSON("active", "", "", "redacted")
	for _, tc := range []struct {
		name, first, second, confirmation string
		listStatus, confirmStatus         int
		found                             bool
		want                              error
	}{
		{name: "absent", first: `{"data":[],"next_page":null}`},
		{name: "duplicate identity", first: fmt.Sprintf(`{"data":[%s,%s],"next_page":null}`, valid, valid), want: task.ErrUnknown},
		{name: "two work identities", first: fmt.Sprintf(`{"data":[%s],"next_page":"next"}`, valid), second: fmt.Sprintf(`{"data":[%s],"next_page":null}`, strings.ReplaceAll(valid, testWork, "work_second")), want: task.ErrUnknown},
		{name: "wrong environment", first: fmt.Sprintf(`{"data":[%s],"next_page":null}`, strings.ReplaceAll(valid, testEnv, "env_wrong")), want: task.ErrUnknown},
		{name: "invalid work id", first: fmt.Sprintf(`{"data":[%s],"next_page":null}`, strings.ReplaceAll(valid, testWork, "../work")), want: task.ErrUnknown},
		{name: "wrong data type", first: fmt.Sprintf(`{"data":[%s],"next_page":null}`, strings.ReplaceAll(valid, `"type":"session"`, `"type":"other"`)), want: task.ErrUnknown},
		{name: "missing data", first: `{"next_page":null}`, want: task.ErrUnknown},
		{name: "missing pagination", first: fmt.Sprintf(`{"data":[%s]}`, valid), want: task.ErrUnknown},
		{name: "invalid pagination", first: `{"data":[],"next_page":123}`, want: task.ErrUnknown},
		{name: "looped pagination", first: fmt.Sprintf(`{"data":[%s],"next_page":"next"}`, valid), second: `{"data":[],"next_page":"next"}`, want: task.ErrUnknown},
		{name: "partial listing failure", first: fmt.Sprintf(`{"data":[%s],"next_page":"next"}`, valid), listStatus: http.StatusServiceUnavailable, want: task.ErrUnknown},
		{name: "wrong confirmed session", first: fmt.Sprintf(`{"data":[%s],"next_page":null}`, valid), confirmation: strings.ReplaceAll(valid, testSession, "sesn_other"), want: task.ErrUnknown},
		{name: "exact work missing", first: fmt.Sprintf(`{"data":[%s],"next_page":null}`, valid), confirmStatus: http.StatusNotFound, want: task.ErrUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Error("cleanup inspection mutated provider")
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
				switch r.URL.Path {
				case testWorkPath:
					if r.URL.Query().Get("page") == "" {
						_, _ = io.WriteString(w, tc.first)
						return
					}
					if tc.listStatus != 0 {
						w.WriteHeader(tc.listStatus)
						return
					}
					_, _ = io.WriteString(w, tc.second)
				case testWorkPath + "/" + testWork:
					if tc.confirmStatus != 0 {
						w.WriteHeader(tc.confirmStatus)
						return
					}
					if tc.confirmation == "" {
						t.Error("unexpected exact-work read")
					}
					_, _ = io.WriteString(w, tc.confirmation)
				default:
					t.Error("unexpected cleanup mutation or endpoint")
					w.WriteHeader(http.StatusNotFound)
				}
			})
			binding := testBinding()
			binding.RuntimeScope = client.runtimeScope(testEnv)
			claim, found, err := client.FindClaim(t.Context(), binding, testSession)
			if !errors.Is(err, tc.want) || found != tc.found || claim != (task.Claim{}) {
				t.Fatalf("unexpected cleanup inspection: found=%v err=%v", found, err)
			}
		})
	}
}

func TestFindClaimRejectsInvalidScope(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != testWorkPath {
			t.Error("unexpected inspection endpoint")
		}
		_, _ = fmt.Fprintf(w, `{"data":[],"next_page":%q}`, strconv.Itoa(int(calls.Add(1))))
	})
	binding := testBinding()
	binding.RuntimeScope = client.runtimeScope(testEnv)
	if _, _, err := client.FindClaim(t.Context(), binding, "../session"); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("invalid session accepted: %v", err)
	}
	binding.RuntimeScope = "wrong"
	if _, _, err := client.FindClaim(t.Context(), binding, testSession); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("unowned runtime accepted: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("invalid scope contacted provider")
	}
}
