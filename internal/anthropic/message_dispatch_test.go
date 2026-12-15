package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestSendMessageDefersUntilRootToolSettles(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		callType   string
		resultType string
	}{
		{name: "native", callType: "agent.tool_use", resultType: "user.tool_result"},
		{name: "custom", callType: "agent.custom_tool_use", resultType: "user.custom_tool_result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			request := testCreate()
			var posts atomic.Int32
			var settled atomic.Bool
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET " + testSessionPath:
					_, _ = io.WriteString(w, sessionJSON(request, testSession, "running"))
				case "GET " + testSessionPath + "/events":
					events := []eventResource{
						{Type: tc.callType, ID: "sevt_current", Name: "bash"},
						{Type: tc.callType, ID: "sevt_child", Name: "bash", SessionThreadID: "sthr_child"},
					}
					if settled.Load() {
						events = append(events, eventResource{Type: tc.resultType, ID: "sevt_settled", ToolUseID: "sevt_current", CustomToolUseID: "sevt_current"})
					}
					_ = json.NewEncoder(w).Encode(page[eventResource]{Data: events})
				case "POST " + testSessionPath + "/events":
					posts.Add(1)
					if !settled.Load() {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					var sent struct{ Events []eventRequest }
					if err := json.NewDecoder(r.Body).Decode(&sent); err != nil || len(sent.Events) != 1 {
						t.Error("single message expected")
						return
					}
					content, _ := json.Marshal(sent.Events[0].Content)
					_ = json.NewEncoder(w).Encode(page[eventResource]{Data: []eventResource{{Type: "user.message", ID: "sevt_delivered", Content: content}}})
				default:
					t.Errorf("unexpected provider endpoint %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			request.Workflow.Binding.RuntimeScope = client.runtimeScope(testEnv)
			message := task.Message{ID: "message_test", Text: "Please review the new commit."}
			if err := client.SendMessage(t.Context(), request, testSession, message); !errors.Is(err, task.ErrNotDispatched) || posts.Load() != 0 {
				t.Fatalf("pending root call was not deferred: posts=%d err=%v", posts.Load(), err)
			}
			settled.Store(true)
			if err := client.SendMessage(t.Context(), request, testSession, message); err != nil || posts.Load() != 1 {
				t.Fatalf("settled root call did not allow delivery despite child call: posts=%d err=%v", posts.Load(), err)
			}
		})
	}
}

func TestSendMessageMarksOnlyPreTransferFailure(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusBadRequest, http.StatusConflict, http.StatusTooManyRequests, http.StatusBadGateway} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			request := testCreate()
			var posts atomic.Int32
			var reachable atomic.Bool
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET " + testSessionPath:
					if !reachable.Load() {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					_, _ = io.WriteString(w, sessionJSON(request, testSession, "idle"))
				case "GET " + testSessionPath + "/events":
					oldCall := eventResource{Type: "agent.tool_use", ID: "sevt_old", Name: "bash"}
					idle := eventResource{Type: "session.status_idle", ID: "sevt_idle"}
					idle.StopReason.Type = "end_turn"
					_ = json.NewEncoder(w).Encode(page[eventResource]{Data: []eventResource{oldCall, idle}})
				case "POST " + testSessionPath + "/events":
					posts.Add(1)
					w.WriteHeader(status)
				default:
					t.Errorf("unexpected provider endpoint %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			request.Workflow.Binding.RuntimeScope = client.runtimeScope(testEnv)
			message := task.Message{ID: "message_test", Text: "Please review the new commit."}
			if err := client.SendMessage(t.Context(), request, testSession, message); !errors.Is(err, task.ErrNotDispatched) || posts.Load() != 0 {
				t.Fatalf("preflight failure wasn't safe: posts=%d err=%v", posts.Load(), err)
			}
			reachable.Store(true)
			if err := client.SendMessage(t.Context(), request, testSession, message); err == nil || errors.Is(err, task.ErrNotDispatched) || posts.Load() != 1 {
				t.Fatalf("actual POST or historical pending call was misclassified: posts=%d err=%v", posts.Load(), err)
			}
		})
	}
}

func TestSendMessageRechecksAuthorityAfterReadinessScan(t *testing.T) {
	t.Parallel()
	request := testCreate()
	var posts atomic.Int32
	var revoked atomic.Bool
	readStarted := make(chan struct{})
	readReleased := make(chan struct{})
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testSessionPath:
			_, _ = io.WriteString(w, sessionJSON(request, testSession, "idle"))
		case "GET " + testSessionPath + "/events":
			close(readStarted)
			<-readReleased
			_, _ = io.WriteString(w, `{"data":[]}`)
		case "POST " + testSessionPath + "/events":
			posts.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		default:
			t.Errorf("unexpected provider endpoint %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	request.Workflow.Binding.RuntimeScope = client.runtimeScope(testEnv)
	ctx := task.WithMessageDispatchCheck(t.Context(), func(context.Context) error {
		if revoked.Load() {
			return task.ErrConflict
		}
		return nil
	})
	sent := make(chan error, 1)
	go func() {
		sent <- client.SendMessage(ctx, request, testSession, task.Message{ID: "message_test", Text: "Read this."})
	}()
	select {
	case <-readStarted:
	case err := <-sent:
		close(readReleased)
		t.Fatalf("sender returned before preflight reached the provider: %v", err)
	case <-time.After(5 * time.Second):
		close(readReleased)
		t.Fatal("provider preflight did not start")
	}
	revoked.Store(true)
	close(readReleased)
	if err := <-sent; !errors.Is(err, task.ErrConflict) || !errors.Is(err, task.ErrNotDispatched) || posts.Load() != 0 {
		t.Fatalf("revoked authorization did not prevent the provider POST: posts=%d err=%v", posts.Load(), err)
	}
}
