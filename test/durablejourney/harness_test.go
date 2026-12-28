//go:build integration

package durablejourney_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/coordination"
	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/httpapi"
	"github.com/softcane/managed-agent-orchestrator/internal/repository"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalexec"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
)

type fixture struct {
	converter             converter.DataConverter
	t                     *testing.T
	ctx                   context.Context
	namespace             string
	archive               *temporalpayload.Archive
	catalog               fixtureCatalog
	provider              *httptest.Server
	rejectSession         atomic.Bool
	hideCreatedSession    atomic.Bool
	sessionCreates        atomic.Int32
	createGate            atomic.Pointer[replyGate]
	claudeCreateGate      atomic.Pointer[replyGate]
	pollGate              atomic.Pointer[replyGate]
	polls                 atomic.Int32
	sessionLookups        atomic.Int32
	staleClaim            atomic.Pointer[task.PollObservation]
	retiredSessionPresent atomic.Pointer[string]
	deleteFault           atomic.Pointer[sessionDeleteFault]
	rejectEventsPath      atomic.Pointer[string]
	repositoryRoot        string
	repositoryPaths       map[string]string
	baseCommits           map[string]string
	workspaces            string
	workspace             *localWorkspace
	disableSandbox        bool
	externalWorker        task.ExternalWorker
	api                   *httptest.Server
	db                    *temporalstate.Client
	records               *durable.Service
	service               *workflow.Service
	engine                *workflow.Engine
	temporal              client.Client
	workers               *temporalexec.Workers
	workerOptions         temporalexec.Options
	evidence              string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	return newExecutionFixture(t, false, nil)
}

func newExecutionFixture(t *testing.T, disableSandbox bool, externalWorker task.ExternalWorker) *fixture {
	t.Helper()
	if os.Getenv("TEMPORAL_ADDRESS") == "" {
		t.Skip("run hack/test-integration.sh with this package")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	ns := "journey-" + strings.ToLower(rand.Text()[:10])
	f := &fixture{
		t: t, ctx: ctx, namespace: ns, evidence: os.Getenv("TEMPORAL_EVIDENCE_DIR"),
		disableSandbox: disableSandbox, externalWorker: externalWorker,
	}
	if f.evidence == "" {
		f.evidence = t.TempDir()
	}
	must(t, os.MkdirAll(f.evidence, 0700))
	if !disableSandbox {
		f.repositoryRoot = t.TempDir()
		f.workspaces = t.TempDir()
		f.repositoryPaths = make(map[string]string)
		f.baseCommits = make(map[string]string)
		f.seedRepository("calculator", "1")
		f.seedRepository("formatter", "2")
	}
	f.catalog = fixtureCatalog{namespace: ns, claudeEnvironment: "fixture_self_hosted_" + ns}
	providerFixture := &sim.Simulator{EnvironmentID: f.catalog.claudeEnvironment}
	f.provider = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if path := f.rejectEventsPath.Load(); path != nil && r.Method == http.MethodPost && r.URL.Path == *path {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if fault := f.deleteFault.Load(); fault != nil && r.Method == http.MethodDelete && r.URL.Path == fault.path {
			fault.attempts.Add(1)
			if fault.enabled.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/sessions" {
			if gate := f.claudeCreateGate.Swap(nil); gate != nil {
				gate.delay(w, r, providerFixture)
				return
			}
		}
		if r.URL.Path == "/v1/agents/sessions" {
			switch r.Method {
			case http.MethodPost:
				f.sessionCreates.Add(1)
				if gate := f.createGate.Swap(nil); gate != nil {
					gate.delay(w, r, providerFixture)
					return
				}
				if f.hideCreatedSession.Load() {
					// The provider commits the session but loses the response.
					providerFixture.ServeHTTP(httptest.NewRecorder(), r)
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				if f.rejectSession.Load() {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusForbidden)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"error": map[string]string{"code": "forbidden", "message": "Fixture requires model read access " + sim.OpenAIKey},
					})
					return
				}
			case http.MethodGet:
				f.sessionLookups.Add(1)
				if f.hideCreatedSession.Load() {
					_, _ = io.WriteString(w, `{"data":[],"has_more":false}`)
					return
				}
			}
		}
		if session := f.retiredSessionPresent.Load(); session != nil && r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/"+*session {
			// A stopped work record is insufficient while native session readback is 200.
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"id": *session})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/environments/"+f.catalog.claudeEnvironment+"/work/poll" {
			f.polls.Add(1)
			if gate := f.pollGate.Swap(nil); gate != nil {
				gate.delay(w, r, providerFixture)
				return
			}
			if stale := f.staleClaim.Swap(nil); stale != nil {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id": stale.WorkID, "type": "work", "state": "stopped", "environment_id": stale.EnvironmentID,
					"data":   map[string]string{"type": "session", "id": stale.SessionID},
					"secret": sim.ClaudeWorkSecret(stale.SessionID),
				})
				return
			}
		}
		providerFixture.ServeHTTP(w, r)
	}))
	t.Cleanup(f.provider.Close)
	f.connect()
	return f
}

func journeyKey() [32]byte { return sha256.Sum256([]byte("durable journey fixture key")) }

func (f *fixture) connect() {
	t, ctx, ns := f.t, f.ctx, f.namespace
	key := journeyKey()
	codec, err := temporalpayload.New(key[:], filepath.Join(f.evidence, ns, "artifacts"))
	must(t, err)
	f.converter = codec
	f.archive, err = temporalpayload.NewArchive(key[:], filepath.Join(f.evidence, ns, "artifacts"))
	must(t, err)
	c, err := client.DialContext(ctx, client.Options{HostPort: os.Getenv("TEMPORAL_ADDRESS"), DataConverter: codec, Logger: temporallog.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))})
	must(t, err)
	f.temporal = c
	t.Cleanup(c.Close)
	f.workerOptions = temporalexec.Options{TaskQueue: ns, ActivityQueue: ns + "-activities", Deployment: ns, BuildID: "integration-v1"}
	t.Cleanup(f.close)
	f.restart()
}

func (f *fixture) close() {
	if f.workers != nil {
		f.workers.Stop()
		f.workers = nil
	}
	if f.api != nil {
		f.api.Close()
		f.api = nil
	}

}

func (f *fixture) restart() {
	f.t.Helper()
	f.close()
	var err error
	f.db = temporalstate.NewClient(f.temporal, temporalstate.Config{DataConverter: f.converter, Namespace: f.namespace, TaskQueue: f.workerOptions.TaskQueue, WorkflowName: temporalexec.TaskWorkflowName, Archive: f.archive, Input: func(state *temporalstate.State) any {
		return temporalexec.TaskInput{State: state, Namespace: f.namespace, TaskID: state.Graph.ID, ActivityQueue: f.workerOptions.ActivityQueue, PollInterval: 100 * time.Millisecond, RolloverAfter: 12}
	}})
	registry := newProviderRegistry(f.t, f.provider.URL, f.provider.Client(), f.catalog.claudeEnvironment)
	service, err := workflow.NewService(f.db.Workflows(), f.catalog, registry)
	must(f.t, err)
	service.DisableSandbox = f.disableSandbox
	service.ExternalWorker = f.externalWorker
	f.service = service
	f.records, err = durable.NewService(f.db.Durable())
	must(f.t, err)
	var compute task.Compute
	tools := &coordination.Tools{Records: f.records, Graphs: f.db.Workflows(), Executions: f.db}
	if !f.disableSandbox {
		f.workspace = &localWorkspace{root: f.workspaces, provider: f.provider, verificationConflicts: make(chan string, 16)}
		compute = f.workspace
		tools.Workspace = f.workspace
		resolver := &repository.Resolver{LocalRoot: f.repositoryRoot}
		service.Repositories = resolver
		tools.Repositories = resolver
	}
	f.engine, err = workflow.NewEngine(f.db.Workflows(), f.db, registry, compute)
	must(f.t, err)
	f.engine.SetExternalWorker(f.externalWorker)
	f.engine.Tools = tools
	f.engine.Authority = f.records
	handler, err := httpapi.NewDurable(service, f.records, httpapi.DurableConfig{Namespace: f.namespace})
	must(f.t, err)
	f.api = httptest.NewServer(handler)
	f.workers, err = temporalexec.NewWorkers(f.temporal, &temporalexec.Activities{Graph: tracedGraph{Engine: f.engine, t: f.t}, Commands: f.records, Preparation: tools, Archive: f.db}, f.workerOptions)
	must(f.t, err)
	must(f.t, f.workers.Start())
	must(f.t, temporalexec.EnsureCurrentDeployment(f.ctx, f.temporal, f.workerOptions))

}

func (f *fixture) seedRepository(alias, operand string) {
	f.t.Helper()
	source := f.t.TempDir()
	body := map[string]string{
		"calc.sh":      "left=$1; right=$2; echo $((left - right))\n",
		"test_calc.sh": "set -eu\ntest \"$(/bin/sh calc.sh " + operand + " 3)\" = " + map[string]string{"1": "4", "2": "5"}[operand] + "\n",
	}
	for name, content := range body {
		must(f.t, os.WriteFile(filepath.Join(source, name), []byte(content), 0600))
	}
	f.git(source, "init", "-q", "-b", "main")
	f.git(source, "add", "calc.sh", "test_calc.sh")
	f.commit(source, "Defective fixture input")
	baseline := exec.CommandContext(f.ctx, "/bin/sh", "test_calc.sh")
	baseline.Dir = source
	var status *exec.ExitError
	if err := baseline.Run(); !errors.As(err, &status) || status.ExitCode() != 1 {
		f.t.Fatalf("baseline %s must fail its own test with status 1: %v", alias, err)
	}
	f.baseCommits[alias] = f.git(source, "rev-parse", "HEAD")
	f.repositoryPaths[alias] = filepath.Join(f.repositoryRoot, alias+".git")
	f.git(source, "clone", "-q", "--bare", source, f.repositoryPaths[alias])
}

func (f *fixture) git(directory string, arguments ...string) string {
	f.t.Helper()
	args := append([]string{"-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false"}, arguments...)
	cmd := exec.CommandContext(f.ctx, "git", args...)
	cmd.Dir = directory
	cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null")
	out, err := cmd.CombinedOutput()
	if err != nil {
		f.t.Fatalf("git %v: %v %s", arguments, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (f *fixture) commit(directory, message string) {
	f.t.Helper()
	f.git(directory, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", message)
}

func (f *fixture) repositorySubmission() map[string]any {
	repositories := make(map[string]task.RepositoryInput, len(f.repositoryPaths))
	for alias, url := range f.repositoryPaths {
		repositories[alias] = task.RepositoryInput{URL: url, Ref: "main", Access: task.RepositoryWrite}
	}
	return map[string]any{
		"workflow":     "repository-team",
		"goal":         "Repair both calculators, verify the exact commits, and independently review them.",
		"repositories": repositories,
		"checkout":     []string{"calculator", "formatter"},
		"acceptance":   []string{"Both original tests pass against the saved commits", "Independent review is retained"},
	}
}

func (f *fixture) taskRequest(method, suffix, key string, body any, status int) []byte {
	f.t.Helper()
	raw := f.request(f.api, method, "/v1/namespaces/"+f.namespace+"/tasks"+suffix, key, body, status)
	if bytes.Contains(raw, []byte(sim.OpenAIKey)) || bytes.Contains(raw, []byte(sim.ClaudeKey)) {
		f.t.Fatal("HTTP response exposed provider fixture credential")
	}
	return raw
}

func (f *fixture) status(id string) durable.Task {
	f.t.Helper()
	return decode[durable.Task](f.t, f.taskRequest(http.MethodGet, "/"+id, "", nil, http.StatusOK))
}

// Starting worker pollers does not mean a pinned workflow can answer queries
// yet. Retry only the documented unavailable response at a restart boundary.
func (f *fixture) waitStatusAfterRestart(id string) {
	f.t.Helper()
	f.until("task reads recover after worker restart", func() bool {
		request, err := http.NewRequestWithContext(f.ctx, http.MethodGet,
			f.api.URL+"/v1/namespaces/"+f.namespace+"/tasks/"+id, nil)
		must(f.t, err)
		response, err := f.api.Client().Do(request)
		must(f.t, err)
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		must(f.t, err)
		if response.StatusCode == http.StatusServiceUnavailable {
			f.t.Log("task query temporarily unavailable while restarted worker reconnects")
			return false
		}
		if response.StatusCode != http.StatusOK {
			f.t.Fatalf("post-restart task status = %d: %s", response.StatusCode, body)
		}
		return true
	})
}
func (f *fixture) graph(id string) workflow.Record {
	f.t.Helper()
	r, err := f.db.Workflows().Get(f.ctx, f.namespace, id)
	must(f.t, err)
	return r
}
func (f *fixture) until(label string, check func() bool) {
	f.t.Helper()
	timer := time.NewTimer(90 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			f.t.Log("observed", label)
			return
		}
		select {
		case <-f.ctx.Done():
			f.t.Fatalf("waiting for %s: overall timeout", label)
		case <-timer.C:
			f.t.Fatalf("waiting for %s: timeout", label)
		case <-ticker.C:
		}
	}
}
func (f *fixture) running(id, role string) workflow.Member {
	f.t.Helper()
	var found workflow.Member
	f.until(role+" session", func() bool {
		for _, m := range f.graph(id).Members {
			if m.Role == role && m.SessionID != "" && m.State == task.Running && f.workspace.released(m.ExecutionID) {
				found = m
				return true
			}
		}
		return false
	})
	return found
}
func (f *fixture) inject(member workflow.Member, callID, name string, arguments map[string]any) {
	f.t.Helper()
	f.request(f.provider, http.MethodPost, "/fixture/call", "", map[string]any{"session": member.SessionID, "call": sim.Call{ID: callID, Name: name, Arguments: arguments}}, http.StatusOK)
}
func (f *fixture) reply(member workflow.Member, callID string) sim.Reply {
	return f.replyWithError(member, callID, false)
}
func (f *fixture) replyWithError(member workflow.Member, callID string, wantError bool) sim.Reply {
	f.t.Helper()
	var reply sim.Reply
	f.until("reply "+callID, func() bool {
		for _, s := range f.sessions() {
			if s.ID == member.SessionID {
				if r, ok := s.Replies[callID]; ok {
					reply = r
					return true
				}
			}
		}
		return false
	})
	if reply.IsError != wantError {
		f.t.Fatalf("tool %s error=%t want=%t: %s", callID, reply.IsError, wantError, reply.Content)
	}
	return reply
}
func (f *fixture) sessions() []sim.Session {
	return decode[[]sim.Session](f.t, f.request(f.provider, http.MethodGet, "/fixture/sessions", "", nil, http.StatusOK))
}
func (f *fixture) stats() sim.Stats {
	return decode[sim.Stats](f.t, f.request(f.provider, http.MethodGet, "/fixture/stats", "", nil, http.StatusOK))
}
func (f *fixture) request(server *httptest.Server, method, path, key string, payload any, status int) []byte {
	f.t.Helper()
	var data []byte
	var err error
	if payload != nil {
		data, err = json.Marshal(payload)
		must(f.t, err)
	}
	request, err := http.NewRequestWithContext(f.ctx, method, server.URL+path, bytes.NewReader(data))
	must(f.t, err)
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	response, err := server.Client().Do(request)
	must(f.t, err)
	defer func() { _ = response.Body.Close() }()
	result, err := io.ReadAll(response.Body)
	must(f.t, err)
	if response.StatusCode != status {
		f.t.Fatalf("HTTP %s %s = %d, want%d: %s", method, path, response.StatusCode, status, result)
	}
	return result
}

// localWorkspace supplies only the compute identity and startup gate. The
// production backend and helper run real Git in these separately owned roots.
type localWorkspace struct {
	root                  string
	provider              *httptest.Server
	verificationConflicts chan string
	dirtyAfterNativeStop  atomic.Pointer[string]
	failedExecution       atomic.Pointer[string]
	releases              atomic.Int32
}

func (w *localWorkspace) directory(execution string) string {
	return filepath.Join(w.root, execution)
}
func (w *localWorkspace) released(execution string) bool {
	_, err := os.Stat(filepath.Join(w.directory(execution), "released"))
	return err == nil
}
func (w *localWorkspace) Ensure(_ context.Context, r task.Record) (task.SandboxObservation, error) {
	if failed := w.failedExecution.Load(); failed != nil && *failed == r.ID {
		return task.SandboxObservation{Name: r.ID, UID: r.ID, FailedPod: &task.FailedPod{Name: r.ID, UID: r.ID}, Pod: &task.PodIdentity{Name: r.ID, UID: r.ID}}, nil
	}
	if err := os.MkdirAll(w.directory(r.ID), 0700); err != nil {
		return task.SandboxObservation{}, err
	}
	return task.SandboxObservation{
		Name: r.ID, UID: r.ID, Ready: true,
		Pod: &task.PodIdentity{Name: r.ID, UID: r.ID},
	}, nil
}
func (w *localWorkspace) Delete(_ context.Context, r task.Record) (bool, error) {
	err := os.RemoveAll(w.directory(r.ID))
	return err == nil, err
}
func (w *localWorkspace) Prepared(_ context.Context, r task.Record) (string, bool, error) {
	return r.ID, w.released(r.ID), nil
}
func (w *localWorkspace) Release(ctx context.Context, r task.Record) error {
	w.releases.Add(1)
	if r.Workflow.Binding.Provider == "anthropic" {
		raw, err := json.Marshal(map[string]string{"session": r.SessionID})
		if err != nil {
			return err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, w.provider.URL+"/fixture/claude-connected", bytes.NewReader(raw))
		if err != nil {
			return err
		}
		request.Header.Set("Content-Type", "application/json")
		reply, err := w.provider.Client().Do(request)
		if err != nil {
			return err
		}
		defer func() { _ = reply.Body.Close() }()
		if reply.StatusCode != http.StatusNoContent {
			return task.ErrUnavailable
		}
	}
	return os.WriteFile(filepath.Join(w.directory(r.ID), "released"), nil, 0600)
}
func (w *localWorkspace) Initialized(ctx context.Context, r task.Record) error {
	return workspaceio.Bootstrap(ctx, w.directory(r.ID), "", r.Workflow.Repositories, r.Attempt > 1)
}

func (w *localWorkspace) CurrentCommit(ctx context.Context, r task.Record, alias string) (string, error) {
	if execution := w.dirtyAfterNativeStop.Load(); execution != nil && *execution == r.ID &&
		r.PauseStage == task.PauseVerifying && alias == "calculator" &&
		w.dirtyAfterNativeStop.CompareAndSwap(execution, nil) {
		name := filepath.Join(w.directory(r.ID), "repos", alias, "retained-change.txt")
		if err := os.WriteFile(name, []byte("unsaved work"), 0600); err != nil {
			return "", err
		}
	}
	head, err := workspaceio.CurrentCommit(ctx, w.directory(r.ID), alias, r.Workflow.Repositories)
	if errors.Is(err, task.ErrConflict) {
		select {
		case w.verificationConflicts <- r.ID:
		default:
		}
	}
	return head, err
}

type fixtureCatalog struct{ namespace, claudeEnvironment string }

func (c fixtureCatalog) Resolve(_ context.Context, namespace, name string) (task.Workflow, error) {
	if namespace != c.namespace {
		return task.Workflow{}, task.ErrNotFound
	}
	if spec, found := c.researchWorkflow(namespace, name); found {
		return spec, nil
	}
	if name != "repository-team" && name != "pooled-team" {
		return task.Workflow{}, task.ErrNotFound
	}
	coordinator, _ := c.ResolveProfile(context.Background(), namespace, "coordinator")
	worker := "worker"
	if name == "pooled-team" {
		worker = "pooled-worker"
	}
	return task.Workflow{
		Name: name, UID: "fixture-template", Generation: 1,
		Timeout: 10 * time.Minute, Binding: coordinator,
		Policy:      &task.Policy{RequireSavedPlan: true, RequireIndependentReview: true},
		OutputKinds: map[string]string{"brief": "text"},
		Roles: []task.Role{
			{Name: "worker", ProfileName: worker, OutputKinds: map[string]string{"finding": "text"}, CloseAfterResult: true},
			{Name: "tester", ProfileName: "worker", OutputKinds: map[string]string{"tests": "text"}, DependsOn: []string{"worker"}, CloseAfterResult: true},
			{Name: "reviewer", ProfileName: "reviewer", OutputKinds: map[string]string{"review": "text"}, DependsOn: []string{"worker", "tester"}, CloseAfterResult: true},
			{Name: "documentation", ProfileName: "worker", OutputKinds: map[string]string{"notes": "text"}, DependsOn: []string{"worker"}, CloseAfterResult: true},
		},
		RequiredWork: []task.WorkItem{{Key: "implementation", Role: "worker"}, {Key: "review", Role: "reviewer"}},
	}, nil
}
func (c fixtureCatalog) ResolveProfile(_ context.Context, namespace, name string) (task.Binding, error) {
	if namespace != c.namespace {
		return task.Binding{}, task.ErrNotFound
	}
	b := task.Binding{Mode: task.OrchestratorManaged, ProfileName: name, ProfileUID: "fixture-" + name, ProfileGeneration: 1}
	switch name {
	case "coordinator":
		b.Provider = "openai"
		b.Account = "primary"
		b.AgentID = "openai_coordinator"
	case "worker", "pooled-worker":
		b.Provider = "anthropic"
		b.Account = "claude"
		b.AgentID = "claude_worker"
		b.EnvironmentID = c.claudeEnvironment
	case "reviewer":
		b.Provider = "openai"
		b.Account = "review"
		b.AgentID = "openai_reviewer"
	case "hosted-openai":
		b.Mode, b.Provider, b.Account = task.ProviderHosted, "openai", "primary"
		b.AgentID, b.EnvironmentID = "openai_researcher", "template_researcher"
	case "hosted-claude":
		b.Mode, b.Provider, b.Account = task.ProviderHosted, "anthropic", "claude"
		b.AgentID, b.EnvironmentID = "claude_researcher", "fixture_cloud"
	case "external-openai":
		b.Mode, b.Provider, b.Account = task.CustomerManaged, "openai", "primary"
		b.AgentID, b.WorkingDirectory = "openai_researcher", "/fixture"
	default:
		return task.Binding{}, task.ErrNotFound
	}
	return b, nil
}

func (c fixtureCatalog) FreezeCompute(_ context.Context, namespace string, binding task.Binding) (task.Binding, error) {
	if namespace != c.namespace {
		return task.Binding{}, task.ErrNotFound
	}
	binding.TemplateName = "local-git-fixture"
	binding.TemplateUID = "fixture-template"
	binding.TemplateGeneration = 1
	binding.TemplateSpec = "{}"
	binding.ContainerName = "fixture"
	binding.WorkingDirectory = "/fixture"
	binding.CredentialRef = task.SecretReference{Name: "fixture-connector", Key: "key"}
	if binding.ProfileName == "pooled-worker" {
		spare := binding.PoolEntry()
		spare.ID += "_standby"
		spare.CredentialRef.Name = "fixture-standby"
		binding.Pool = &task.EnvironmentPool{Entries: []task.PoolEntry{binding.PoolEntry(), spare}}
	}
	return binding, nil
}

// Diagnostic wrappers preserve the production calls and expose only safe domain
// error classifications when a real integration boundary rejects a transition.
type tracedGraph struct {
	*workflow.Engine
	t *testing.T
}

func (g tracedGraph) CleanupMember(ctx context.Context, ns, id, member, execution string) error {
	err := g.Engine.CleanupMember(ctx, ns, id, member, execution)
	if err != nil {
		g.t.Logf("cleanup rejected: %v", err)
	}
	return err
}
func (g tracedGraph) ReplaceMember(ctx context.Context, ns, id, member, execution, continuation string) error {
	err := g.Engine.ReplaceMember(ctx, ns, id, member, execution, continuation)
	if err != nil {
		g.t.Logf("replacement rejected: %v", err)
	}
	return err
}
