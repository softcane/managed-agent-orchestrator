//go:build integration

package durablejourney_test

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestRejectedSessionCancellationAfterRestart(t *testing.T) {
	f := newFixture(t)
	f.rejectSession.Store(true)
	submit := func() []byte {
		return f.taskRequest(http.MethodPost, "", "rejected-create", f.repositorySubmission(), http.StatusAccepted)
	}
	receipt := submit()
	id := decode[durable.Receipt](t, receipt).TaskID
	f.until("definitive rejection visible", func() bool {
		g := f.graph(id)
		return len(g.Members) == 1 && g.Members[0].Reason == "session_create_rejected"
	})
	f.restart()
	f.waitStatusAfterRestart(id)
	if !bytes.Equal(receipt, submit()) {
		t.Fatal("submission replay changed receipt")
	}
	checkFailure := func() {
		t.Helper()
		want := task.SessionCreateFailure{Stage: "dispatch", HTTPStatus: http.StatusForbidden, Category: "model_read_required", DefinitelyNotCreated: true}
		status := decode[struct {
			Graph struct {
				Members []struct {
					Failure *task.SessionCreateFailure `json:"create_failure"`
				} `json:"members"`
			} `json:"graph"`
		}](t, f.taskRequest(http.MethodGet, "/"+id, "", nil, http.StatusOK))
		if len(status.Graph.Members) != 1 || status.Graph.Members[0].Failure == nil || *status.Graph.Members[0].Failure != want {
			t.Fatal("missing or incorrect session rejection evidence")
		}
	}
	checkFailure()
	cancel := func() []byte {
		return f.taskRequest(http.MethodPost, "/"+id+"/commands", "cancel-rejected", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	}
	original := cancel()
	f.until("cancellation applied without a provider session", func() bool {
		return f.status(id).State == durable.Cancelled && f.commandState(id, "cancel-rejected") == durable.Applied && f.graph(id).State == "closed"
	})
	if !bytes.Equal(original, cancel()) {
		t.Fatal("cancel replay changed receipt")
	}
	checkFailure()
	if f.sessionCreates.Load() != 1 || f.sessionLookups.Load() != 0 || f.stats().Creates != 0 {
		t.Fatal("rejected create retried or looked up during cancellation")
	}
}

func TestCancelWaitsForHiddenSessionToBecomeVisible(t *testing.T) {
	f := newFixture(t)
	f.hideCreatedSession.Store(true)
	raw := f.taskRequest(http.MethodPost, "", "lost-create-reply", f.repositorySubmission(), http.StatusAccepted)
	id := decode[durable.Receipt](t, raw).TaskID
	f.until("uncertain create held without retry", func() bool {
		g := f.graph(id)
		return len(g.Members) == 1 && g.Members[0].Reason == "session_create_outcome_unknown"
	})
	f.taskRequest(http.MethodPost, "/"+id+"/commands", "cancel-hidden", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	f.until("blocked cancellation while provider list is empty", func() bool {
		return f.status(id).State == "blocked" && f.graph(id).Members[0].Reason == "cleanup_session_identity_unknown"
	})
	if f.commandState(id, "cancel-hidden") == durable.Applied || f.stats().Deletes != 0 {
		t.Fatal("cancellation acknowledged without finding the owned session")
	}
	f.hideCreatedSession.Store(false)
	f.until("delayed readback permits cleanup", func() bool {
		return f.status(id).State == durable.Cancelled && f.commandState(id, "cancel-hidden") == durable.Applied
	})
	if stats := f.stats(); f.sessionCreates.Load() != 1 || stats.Creates != 1 || stats.Deletes != 1 {
		t.Fatal("recovery must close the original session without another create")
	}
}
