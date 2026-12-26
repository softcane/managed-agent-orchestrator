package anthropic

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Simulate QueueHandoff's cleanupOnly counterexample. An environment poll
// reaches the provider but has not selected an item. Finding and stopping A
// does not prove that the poll selected A. Production blocks B here.
func TestCleanupReadbackCannotIdentifyDelayedPoll(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	waiting := make(chan struct{})
	admitB := make(chan struct{})
	var stopped atomic.Bool
	var polls atomic.Int32
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testWorkPath + "/poll":
			if polls.Add(1) != 1 {
				t.Error("unexpected second poll")
				w.WriteHeader(http.StatusConflict)
				return
			}
			close(waiting)
			select {
			case <-admitB:
				item := strings.NewReplacer(testSession, "sesn_b", testWork, "work_b")
				_, _ = io.WriteString(w, item.Replace(workJSON("queued", "", "", "fixture")))
			case <-ctx.Done():
				w.WriteHeader(http.StatusRequestTimeout)
			}
		case "GET " + testWorkPath:
			// A work item may exist from session creation, before poll delivery.
			_, _ = fmt.Fprintf(w, `{"data":[%s],"next_page":null}`, workJSON("queued", "", "", ""))
		case "GET " + testWorkPath + "/" + testWork:
			state := "queued"
			if stopped.Load() {
				state = "stopped"
			}
			_, _ = io.WriteString(w, workJSON(state, "", "", ""))
		case "POST " + testWorkPath + "/" + testWork + "/stop":
			stopped.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "GET " + testSessionPath:
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Error("unexpected provider operation")
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	binding := testBinding()
	client.bindTestScopes(&binding)
	result := make(chan bool, 1)
	go func() {
		_, found, observation, err := client.ObserveClaim(ctx, binding)
		result <- err == nil && found && observation.WorkID == "work_b" && observation.SessionID == "sesn_b"
	}()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("poll never reached the simulated provider")
	}
	claim, found, err := client.FindClaim(ctx, binding, testSession)
	if err != nil || !found || claim.ID != testWork || claim.SessionID != testSession {
		t.Fatal("could not identify A for cleanup")
	}
	if err := client.StopWork(ctx, binding, claim); err != nil {
		t.Fatal("failed to stop A")
	}
	if ok, err := client.VerifyRetiredClaim(ctx, binding, claim); err != nil || !ok {
		t.Fatal("expected stopped work and an absent session")
	}
	// Inject the unsafe handoff only into the simulator. No ack or launch.
	close(admitB)
	if !<-result || polls.Load() != 1 {
		t.Fatal("the outstanding environment poll did not receive B")
	}
}
