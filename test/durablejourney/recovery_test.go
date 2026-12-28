//go:build integration

package durablejourney_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
	"go.temporal.io/sdk/client"
)

// Commit the simulated provider operation, then hold the HTTP response
// outside the simulator lock. No response bytes enter the trace.
type replyGate struct {
	committed    chan int
	release      chan struct{}
	disconnected chan struct{}
	once         sync.Once
}

func newGate(t *testing.T) *replyGate {
	g := &replyGate{committed: make(chan int, 1), release: make(chan struct{}), disconnected: make(chan struct{})}
	t.Cleanup(g.open)
	return g
}
func (g *replyGate) open() { g.once.Do(func() { close(g.release) }) }
func (g *replyGate) delay(w http.ResponseWriter, r *http.Request, provider http.Handler) {
	response := httptest.NewRecorder()
	provider.ServeHTTP(response, r)
	g.committed <- response.Code
	select {
	case <-r.Context().Done():
		close(g.disconnected)
		return
	case <-g.release:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(response.Code)
		_, _ = w.Write(response.Body.Bytes())
	}
}
func (g *replyGate) requirePending(t *testing.T) {
	t.Helper()
	select {
	case <-g.disconnected:
		t.Fatal("provider request ended before fault injection")
	default:
	}
}
func (g *replyGate) wait(t *testing.T) {
	t.Helper()
	select {
	case code := <-g.committed:
		if code != http.StatusOK {
			t.Fatalf("simulator operation returned HTTP %d", code)
		}
	case <-time.After(time.Minute):
		t.Fatal("provider did not reach response barrier")
	}
}

func TestCombinedRecovery(t *testing.T) {
	if os.Getenv("MAO_CLAIM_CHILD") == "1" {
		runClaimWorker(t)
		return
	}
	if os.Getenv("TEMPORAL_ADDRESS") == "" {
		t.Skip("run make test-integration")
	}
	plans := formal.Generate(t)
	for i := range plans["create"] {
		t.Run(fmt.Sprintf("hidden-%d", i), func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			runHiddenCreate(f, plans, i)
		})
	}
	t.Run("cancel", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		runCancellation(f, plans)
	})
	t.Run("claim", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		runClaimCrash(f, plans)
	})
}

func (f *fixture) submitRecovery(key string) string {
	return decode[durable.Receipt](f.t, f.taskRequest(http.MethodPost, "", key, f.repositorySubmission(), http.StatusAccepted)).TaskID
}
func (f *fixture) lifecycle(id, kind string) {
	f.taskRequest(http.MethodPost, "/"+id+"/commands", kind, durable.CommandInput{Kind: kind}, http.StatusAccepted)
}

func runHiddenCreate(f *fixture, plans formal.Schedules, index int) {
	t := f.t
	var id string
	plans.Run(t, f.evidence, "create", index, func(action string) formal.Observation {
		switch action {
		case "lose-create":
			f.hideCreatedSession.Store(true)
			id = f.submitRecovery("lost-create")
			f.until("uncertain session held", func() bool {
				g := f.graph(id)
				return len(g.Members) == 1 && g.Members[0].Reason == "session_create_outcome_unknown"
			})
		case "restart":
			f.restart()
			f.waitStatusAfterRestart(id)
			if f.submitRecovery("lost-create") != id {
				t.Fatal("submission identity changed")
			}
		case "cancel":
			f.lifecycle(id, "cancel")
			f.until("cancellation blocked by hidden session", func() bool {
				return f.status(id).State == "blocked" && f.graph(id).Members[0].Reason == "cleanup_session_identity_unknown"
			})
		case "reveal":
			f.hideCreatedSession.Store(false)
			// A worker restart can cost a full activity timeout followed by
			// the hidden-identity polling interval. Wait for durable closure
			// under the fixture deadline before checking the HTTP projection.
			workflowID := durable.TemporalWorkflowID(f.namespace, id)
			must(t, f.temporal.GetWorkflow(f.ctx, workflowID, "").Get(f.ctx, nil))
			f.until("owned session cleaned up", func() bool {
				return f.status(id).State == durable.Cancelled && f.commandState(id, "cancel") == durable.Applied
			})
		default:
			t.Fatalf("unexpected action %q", action)
		}
		stats := f.stats()
		if int(f.sessionCreates.Load()) != stats.Creates {
			t.Fatal("unaccounted session request")
		}
		outcome := f.status(id).State
		if outcome != durable.Cancelled {
			m := f.graph(id).Members[0]
			if m.Reason == "session_create_outcome_unknown" && m.State == task.Held {
				outcome = "held"
			}
			if outcome == "blocked" && (m.Reason != "cleanup_session_identity_unknown" || f.commandState(id, "cancel") == durable.Applied) {
				t.Fatal("unverified cleanup hold")
			}
		}
		return formal.Observation{Result: outcome, Creates: stats.Creates, Deletes: stats.Deletes}
	})
}

func runCancellation(f *fixture, plans formal.Schedules) {
	t := f.t
	id := f.submitRecovery("in-flight")
	original := f.running(id, "coordinator")
	gate := newGate(t)
	baseline := f.stats()
	releases := f.workspace.releases.Load()
	plans.Run(t, f.evidence, "cancel", 0, func(action string) formal.Observation {
		outcome := ""
		switch action {
		case "pause":
			f.lifecycle(id, "pause")
			f.until("pause closes original execution", func() bool { return f.commandState(id, "pause") == durable.Applied })
			if f.graph(id).Members[0].State == task.Closed {
				outcome = "closed"
			}
		case "resume":
			f.createGate.Store(gate)
			f.lifecycle(id, "resume")
			gate.wait(t)
			member := f.graph(id).Members[0]
			if member.Attempt == original.Attempt+1 && member.ExecutionID != original.ExecutionID && member.SessionID == "" {
				outcome = "in-flight"
			}
		case "cancel":
			f.lifecycle(id, "cancel")
			status := f.status(id)
			if status.DesiredState == durable.Cancelled && !status.AllowsNewWork(time.Now()) && f.commandState(id, "cancel") != durable.Applied {
				outcome = "fenced"
			}
		case "release-reply":
			gate.requirePending(t)
			gate.open()
			f.until("in-flight session cancelled", func() bool {
				return f.status(id).State == durable.Cancelled && f.commandState(id, "cancel") == durable.Applied
			})
			outcome = f.status(id).State
		default:
			t.Fatalf("unexpected action %q", action)
		}
		if f.workspace.releases.Load() != releases {
			t.Fatal("replacement connector released despite cancellation")
		}
		stats := f.stats()
		return formal.Observation{Result: outcome, Creates: stats.Creates - baseline.Creates, Deletes: stats.Deletes - baseline.Deletes}
	})
}

// The parent owns the simulator, Temporal server and artifact directory.
// Only this child runs the worker while the claim response is outstanding.
type childConfig struct {
	Namespace, Provider, Evidence, Repositories, Workspaces string
}

func runClaimWorker(t *testing.T) {
	var cfg childConfig
	must(t, json.NewDecoder(os.Stdin).Decode(&cfg))
	if !strings.HasPrefix(cfg.Provider, "http://127.0.0.1:") || !strings.HasPrefix(cfg.Namespace, "journey-") {
		t.Fatal("expected a local fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	f := &fixture{ctx: ctx, t: t, namespace: cfg.Namespace, evidence: cfg.Evidence, repositoryRoot: cfg.Repositories, workspaces: cfg.Workspaces,
		catalog:  fixtureCatalog{namespace: cfg.Namespace, claudeEnvironment: "fixture_self_hosted_" + cfg.Namespace},
		provider: &httptest.Server{URL: cfg.Provider}}
	f.connect()
	<-ctx.Done()
	t.Fatal("worker never reached the claim barrier")
}

func (f *fixture) crashAtPoll() {
	t := f.t
	gate := newGate(t)
	f.pollGate.Store(gate)
	exe, err := os.Executable()
	must(t, err)
	cmd := exec.CommandContext(f.ctx, exe, "-test.run=^TestCombinedRecovery$")
	cmd.Env = []string{"MAO_CLAIM_CHILD=1", "TEMPORAL_ADDRESS=" + os.Getenv("TEMPORAL_ADDRESS"), "PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir()}
	config, err := json.Marshal(childConfig{Namespace: f.namespace, Provider: f.provider.URL, Evidence: f.evidence, Repositories: f.repositoryRoot, Workspaces: f.workspaces})
	must(t, err)
	cmd.Stdin = bytes.NewReader(config)
	must(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	gate.wait(t)
	gate.requirePending(t)
	must(t, cmd.Process.Kill())
	if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != -1 {
		t.Fatal("worker did not die at the poll boundary")
	}
	gate.open()
}

func runClaimCrash(f *fixture, plans formal.Schedules) {
	t := f.t
	id := f.submitRecovery("claim-owner")
	coordinator := f.running(id, "coordinator")
	f.inject(coordinator, "plan", "workflow_plan", map[string]any{"text": "Delegate the fixture work.", "work_item_ids": []string{}})
	f.reply(coordinator, "plan")
	baseline := f.stats()
	var session, owner string
	key := sha256.Sum256([]byte("anthropic\x00" + f.catalog.claudeEnvironment))
	queueID := fmt.Sprintf("mao-queue-%x", key)
	plans.Run(t, f.evidence, "claim", 0, func(action string) formal.Observation {
		outcome := ""
		switch action {
		case "crash-after-poll":
			f.close()
			f.inject(coordinator, "delegate", "workflow_delegate", map[string]any{"role": "worker", "work_key": "implementation", "repositories": repositoryAliases(), "text": "Run the fixture."})
			f.crashAtPoll()
			for _, s := range f.sessions() {
				if s.Provider == "anthropic" {
					session = s.ID
				}
			}
			if session == "" {
				t.Fatal("provider did not create an Anthropic session")
			}
			outcome = f.nativeWorkState(session)
		case "restart":
			f.restart()
			f.waitStatusAfterRestart(id)
			f.until("restarted worker holds the lost poll", func() bool {
				for _, m := range f.graph(id).Members {
					if m.Role == "worker" && m.State == task.Held && m.Reason == "work_claim_outcome_unknown" && m.SessionID == session && !f.workspace.released(m.ExecutionID) {
						owner = f.namespace + "/" + m.ExecutionID
						outcome = string(m.State)
						return true
					}
				}
				return false
			})
		case "compete", "compete-again":
			handle, err := f.temporal.UpdateWorkflow(f.ctx, client.UpdateWorkflowOptions{
				WorkflowID: queueID, UpdateName: "reserve", WaitForStage: client.WorkflowUpdateStageCompleted,
				Args: []any{temporalstate.QueueCommand{Owner: f.namespace + "/competitor"}},
			})
			must(t, err)
			var granted bool
			must(t, handle.Get(f.ctx, &granted))
			encoded, err := f.temporal.QueryWorkflow(f.ctx, queueID, "", "owner")
			must(t, err)
			var actual string
			must(t, encoded.Get(&actual))
			if !granted && actual == owner {
				outcome = "denied"
			}
		case "cancel":
			f.lifecycle(id, "cancel")
			f.until("claim owner cancelled", func() bool {
				return f.status(id).State == durable.Cancelled && f.commandState(id, "cancel") == durable.Applied
			})
			outcome = f.nativeWorkState(session)
		default:
			t.Fatalf("unexpected action %q", action)
		}
		stats := f.stats()
		return formal.Observation{Result: outcome, Creates: stats.Creates - baseline.Creates, Deletes: stats.Deletes - baseline.Deletes, Polls: int(f.polls.Load())}
	})

	// No receipt was reconstructed. A new task must still be able to
	// delegate without polling or releasing the quarantined environment.
	next := f.submitPooled(100)
	spare := f.pooledWorker(next, f.catalog.claudeEnvironment+"_standby")
	f.inject(spare, "after-crash", "workflow_status", map[string]any{})
	f.reply(spare, "after-crash")
	f.cancelPooled(next)
	encoded, err := f.temporal.QueryWorkflow(f.ctx, queueID, "", "owner")
	must(t, err)
	var stillHeld string
	must(t, encoded.Get(&stillHeld))
	if stillHeld != owner || f.polls.Load() != 1 || f.stats().Deletes != f.stats().Creates {
		t.Fatal("standby disturbed the quarantined queue or leaked a session")
	}
	t.Log("fresh task used the standby and preserved the original quarantine")
}
func (f *fixture) nativeWorkState(session string) string {
	return decode[struct{ State string }](f.t, f.request(f.provider, http.MethodPost, "/fixture/claude-work-status", "", map[string]string{"session": session}, http.StatusOK)).State
}
