package openai

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestSendMessageDistinguishesOwnershipReadAndMutation(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	request := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	message := task.Message{ID: "delivery_fixture", Text: "Please review the new commit."}
	fixture.expect(wireStep{method: http.MethodGet, path: path, status: http.StatusServiceUnavailable})
	if err := client.SendMessage(t.Context(), request, fixtureSession, message); !errors.Is(err, task.ErrNotDispatched) {
		t.Fatalf("failed ownership read did not prove non-dispatch: %v", err)
	}

	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(request, "idle")},
		wireStep{method: http.MethodPost, path: path + "/events", status: http.StatusServiceUnavailable},
	)
	if err := client.SendMessage(t.Context(), request, fixtureSession, message); !errors.Is(err, task.ErrUnknown) || errors.Is(err, task.ErrNotDispatched) {
		t.Fatalf("failed POST was not kept ambiguous: %v", err)
	}
}

func TestSendMessageRechecksAuthorityAfterOwnershipRead(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	request := fixtureRequest(t, client, task.ProviderHosted)
	path := sessionsPath + "/" + fixtureSession
	readStarted := make(chan struct{})
	readReleased := make(chan struct{})
	fixture.expect(wireStep{
		method: http.MethodGet, path: path, body: fixtureSessionResponse(request, "idle"),
		check: func(*http.Request) {
			close(readStarted)
			<-readReleased
		},
	})
	var revoked atomic.Bool
	ctx := task.WithMessageDispatchCheck(t.Context(), func(context.Context) error {
		if revoked.Load() {
			return task.ErrConflict
		}
		return nil
	})
	sent := make(chan error, 1)
	go func() {
		sent <- client.SendMessage(ctx, request, fixtureSession, task.Message{ID: "delivery_fixture", Text: "Read this."})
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
	if err := <-sent; !errors.Is(err, task.ErrConflict) || !errors.Is(err, task.ErrNotDispatched) {
		t.Fatalf("revoked authorization did not prevent the provider POST: %v", err)
	}
}
