package temporalstate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

// Config connects the domain adapters to the owning workflow and private namespace.
type Config struct {
	DataConverter converter.DataConverter
	Archive       *temporalpayload.Archive
	Namespace     string
	TaskQueue     string
	WorkflowName  string
	Input         func(*State) any
}

// Client addresses mutable task data in Temporal and reads immutable final archives.
type Client struct {
	client client.Client
	config Config
}

// NewClient connects domain adapters to the owning Temporal workflow.
func NewClient(c client.Client, config Config) *Client { return &Client{client: c, config: config} }

// Workflows returns the task graph adapter.
func (s *Client) Workflows() *GraphStore { return &GraphStore{s: s} }

// Durable returns the command and evidence adapter.
func (s *Client) Durable() *DurableStore { return &DurableStore{s: s} }

// GraphStore reads and updates task graphs owned by Temporal.
type GraphStore struct{ s *Client }

// DurableStore reads and updates durable commands owned by Temporal.
type DurableStore struct{ s *Client }

var _ graph.Store = (*GraphStore)(nil)
var _ task.Store = (*Client)(nil)
var _ durable.Store = (*DurableStore)(nil)
var _ task.HistoryPageStore = (*Client)(nil)

type taskContextKey struct{}
type taskIdentity struct{ Namespace, ID string }

// WithTask binds an activity's execution-store calls to their parent workflow.
func WithTask(ctx context.Context, namespace, id string) context.Context {
	return context.WithValue(ctx, taskContextKey{}, taskIdentity{namespace, id})
}
func (s *Client) parent(ctx context.Context) (taskIdentity, error) {
	v, ok := ctx.Value(taskContextKey{}).(taskIdentity)
	if !ok || v.ID == "" || v.Namespace != s.config.Namespace {
		return taskIdentity{}, task.ErrInvalid
	}
	return v, nil
}
func owner(ctx context.Context) string {
	if activity.IsActivity(ctx) {
		info := activity.GetInfo(ctx)
		return fmt.Sprintf("%s/%s/%s/%d", info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID, info.Attempt)
	}
	return ""
}
func identity(namespace, key string) string {
	sum := sha256.Sum256([]byte(namespace + "\x00" + key))
	return "team-" + hex.EncodeToString(sum[:])
}

// TaskID is stable across response loss and exact submission retries.
func TaskID(namespace, key string) string { return identity(namespace, key) }
func (s *Client) query(ctx context.Context, ns, id string, req Request) (Response, error) {
	if ns != s.config.Namespace {
		return Response{}, task.ErrNotFound
	}
	encoded, err := s.client.QueryWorkflow(ctx, durable.TemporalWorkflowID(ns, id), "", QueryName, req)
	if err != nil {
		return Response{}, classify(err)
	}
	var response Response
	if encoded.Get(&response) != nil {
		return Response{}, task.ErrUnavailable
	}
	if response.Error != "" {
		if response.Error == task.ErrNotFound.Error() {
			return Response{}, task.ErrNotFound
		}
		return Response{}, task.ErrInvalid
	}
	return response, nil
}

// readFinalOrLive uses final evidence for external reads. A Query on a closed
// pinned run can require a worker for its retired deployment version.
func (s *Client) readFinalOrLive(ctx context.Context, ns, id string, req Request) (Response, error) {
	if ns != s.config.Namespace || id == "" {
		return Response{}, task.ErrNotFound
	}
	if _, internal := ctx.Value(taskContextKey{}).(taskIdentity); !internal && !activity.IsActivity(ctx) {
		state, err := s.finalState(ctx, ns, id)
		if err == nil {
			return state.read(req)
		}
		if !errors.Is(err, task.ErrNotFound) {
			return Response{}, err
		}
	}
	return s.query(ctx, ns, id, req)
}

func (s *Client) update(ctx context.Context, ns, id string, req Request) (Response, error) {
	if ns != s.config.Namespace {
		return Response{}, task.ErrNotFound
	}
	req.Owner = owner(ctx)
	handle, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: durable.TemporalWorkflowID(ns, id), UpdateName: UpdateName, WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{req}})
	if err != nil {
		return Response{}, classify(err)
	}
	var response Response
	if err = handle.Get(ctx, &response); err != nil {
		return Response{}, classify(err)
	}
	return response, nil
}
func classify(err error) error {
	var missing *serviceerror.NotFound
	if errors.As(err, &missing) {
		return task.ErrNotFound
	}
	var application *temporal.ApplicationError
	if errors.As(err, &application) {
		switch application.Type() {
		case task.ErrInvalid.Error():
			return task.ErrInvalid
		case task.ErrConflict.Error():
			return task.ErrConflict
		case task.ErrNotFound.Error():
			return task.ErrNotFound
		case task.ErrUnknown.Error():
			return task.ErrUnknown
		}
	}
	return task.ErrUnavailable
}

// Replay resolves the original admission without consulting the current catalog.
func (s *GraphStore) Replay(ctx context.Context, ns, key, digest string) (graph.Record, bool, error) {
	state, err := s.s.initialState(ctx, ns, TaskID(ns, key))
	if errors.Is(err, task.ErrNotFound) {
		return graph.Record{}, false, nil
	}
	if err != nil {
		return graph.Record{}, false, err
	}
	if state.Digest != digest {
		return graph.Record{}, false, task.ErrConflict
	}
	return state.Receipt, true, nil
}
func (s *Client) initialState(ctx context.Context, ns, id string) (*State, error) {
	if ns != s.config.Namespace {
		return nil, task.ErrNotFound
	}
	if state, err := s.finalState(ctx, ns, id); !errors.Is(err, task.ErrNotFound) {
		return state, err
	}
	iter := s.client.GetWorkflowHistory(ctx, durable.TemporalWorkflowID(ns, id), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	if !iter.HasNext() {
		return nil, task.ErrNotFound
	}
	event, err := iter.Next()
	if err != nil {
		return nil, classify(err)
	}
	started := event.GetWorkflowExecutionStartedEventAttributes()
	if started == nil {
		return nil, task.ErrUnavailable
	}
	dc := s.config.DataConverter
	if dc == nil {
		dc = converter.GetDefaultDataConverter()
	}
	var input struct {
		State *State `json:"state"`
	}
	if dc.FromPayloads(started.Input, &input) != nil || input.State == nil {
		return nil, task.ErrUnavailable
	}
	return input.State, nil
}

// Create admits a stable identity and preserves exact retry semantics.
func (s *GraphStore) Create(ctx context.Context, record graph.Record, key, digest string) (graph.Record, bool, error) {
	if record.Namespace != s.s.config.Namespace || record.ID != TaskID(record.Namespace, key) {
		return graph.Record{}, false, task.ErrInvalid
	}
	state := New(record, digest)
	_, err := s.s.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: durable.TemporalWorkflowID(record.Namespace, record.ID), TaskQueue: s.s.config.TaskQueue, WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL}, s.s.config.WorkflowName, s.s.config.Input(state))
	if err != nil {
		var exists *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &exists) {
			original, _, err := s.Replay(ctx, record.Namespace, key, digest)
			return original, false, err
		}
		return graph.Record{}, false, classify(err)
	}
	return state.Receipt, true, nil
}

// Get reads the current workflow-owned record.
func (s *GraphStore) Get(ctx context.Context, ns, id string) (graph.Record, error) {
	r, e := s.s.readFinalOrLive(ctx, ns, id, Request{Kind: "graph"})
	if e != nil {
		return graph.Record{}, e
	}
	if r.Graph == nil {
		return graph.Record{}, task.ErrUnavailable
	}
	return *r.Graph, nil
}

// Save commits a revision-checked state transition through a Temporal Update.
func (s *GraphStore) Save(ctx context.Context, r graph.Record, rev int64) (graph.Record, error) {
	return s.Commit(ctx, r, rev, nil)
}

// Commit atomically saves the graph and its newly referenced immutable results.
func (s *GraphStore) Commit(ctx context.Context, r graph.Record, rev int64, results []graph.Result) (graph.Record, error) {
	v, e := s.s.update(ctx, r.Namespace, r.ID, Request{Kind: "graph", Graph: &r, Revision: rev, Results: results})
	if e != nil {
		return graph.Record{}, e
	}
	if v.Graph == nil {
		return graph.Record{}, task.ErrUnavailable
	}
	return *v.Graph, nil
}

// Result reads an original immutable result scoped to its task.
func (s *GraphStore) Result(ctx context.Context, ns, id, result string) (graph.Result, error) {
	r, e := s.s.readFinalOrLive(ctx, ns, id, Request{Kind: "result", ID: result})
	if e != nil {
		return graph.Result{}, e
	}
	if r.Result == nil {
		return graph.Result{}, task.ErrNotFound
	}
	return *r.Result, nil
}

// TryLock obtains a workflow-owned operation fence bounded by the activity context.
func (s *GraphStore) TryLock(ctx context.Context, id string) (func() error, bool, error) {
	return s.s.TryLock(ctx, id)
}

// Get reads the current workflow-owned record.
func (s *DurableStore) Get(ctx context.Context, ns, id string) (durable.Task, error) {
	r, e := s.s.readFinalOrLive(ctx, ns, id, Request{Kind: "durable"})
	if e != nil {
		return durable.Task{}, e
	}
	if r.Durable == nil {
		return durable.Task{}, task.ErrUnavailable
	}
	return *r.Durable, nil
}

// Save commits a revision-checked state transition through a Temporal Update.
func (s *DurableStore) Save(ctx context.Context, r durable.Task, rev int64) (durable.Task, error) {
	v, e := s.s.update(ctx, r.Namespace, r.ID, Request{Kind: "durable", Durable: &r, Revision: rev})
	if e != nil {
		return durable.Task{}, e
	}
	if v.Durable == nil {
		return durable.Task{}, task.ErrUnavailable
	}
	return *v.Durable, nil
}

// Create admits a stable identity and preserves exact retry semantics.
func (s *Client) Create(ctx context.Context, r task.Record) (task.Record, error) {
	if r.Claim.Secret != "" {
		return task.Record{}, task.ErrInvalid
	}
	v, e := s.update(ctx, r.Namespace, r.ParentID, Request{Kind: "create-execution", Execution: &r})
	if e != nil {
		return task.Record{}, e
	}
	if v.Execution == nil {
		return task.Record{}, task.ErrUnavailable
	}
	return v.privateExecution(), nil
}

// Get reads the current workflow-owned record.
func (s *Client) Get(ctx context.Context, ns, id string) (task.Record, error) {
	p, e := s.parent(ctx)
	if e != nil {
		return task.Record{}, e
	}
	v, e := s.query(ctx, ns, p.ID, Request{Kind: "execution", ID: id})
	if e != nil {
		return task.Record{}, e
	}
	if v.Execution == nil {
		return task.Record{}, task.ErrNotFound
	}
	// A close Update may have committed before its queue-release reply was lost.
	// Reconcile that release before a closed execution authorizes replacement.
	if v.Execution.State == task.Closed && !queueHeld(*v.Execution) && (!v.Execution.ResourcesRetained || v.Execution.PauseStage == task.PauseRetained) {
		if err := s.releaseQueue(ctx, *v.Execution); err != nil {
			return task.Record{}, err
		}
	}
	return v.privateExecution(), nil
}

// Save commits a revision-checked state transition through a Temporal Update.
func (s *Client) Save(ctx context.Context, r task.Record, rev int64) (task.Record, error) {
	secret := executionClaimSecret(r.Claim.Secret)
	if secret != "" && s.config.DataConverter == nil {
		return task.Record{}, task.ErrUnavailable
	}
	if r.Workflow.Binding.Provider == "anthropic" && task.IsSelfHosted(r.Workflow.Binding) && !r.StopRequested && r.State != task.Closed {
		old, err := s.Get(ctx, r.Namespace, r.ID)
		if err != nil {
			return task.Record{}, err
		}
		if old.Revision != rev || old.State == task.Closed || old.StopRequested {
			return task.Record{}, task.ErrConflict
		}
		needsSecret := r.State == task.Launching || r.State == task.Running || r.State == task.Completed ||
			r.State == task.Claiming && hasOriginalClaimSecretEvidence(r)
		if secret == "" && needsSecret {
			return task.Record{}, task.ErrUnknown
		}
		if (!old.CreateAttempted && r.CreateAttempted) || (!old.ClaimAttempted && r.ClaimAttempted) {
			if old.Workflow.Binding.Pool != nil && (old.RuntimeEnvironmentID == "" || !sameWorkflow(old.Workflow, r.Workflow)) {
				return task.Record{}, task.ErrConflict
			}
			if err := s.reserveQueue(ctx, r); err != nil {
				return task.Record{}, err
			}
		}
	}
	r.Claim.Secret = ""
	v, e := s.update(ctx, r.Namespace, r.ParentID, Request{
		Kind: "execution", Execution: &r, ClaimSecret: secret, Revision: rev,
	})
	if e != nil {
		return task.Record{}, e
	}
	if v.Execution == nil {
		return task.Record{}, task.ErrUnavailable
	}
	if v.Execution.State == task.Closed && !queueHeld(*v.Execution) && (!v.Execution.ResourcesRetained || v.Execution.PauseStage == task.PauseRetained) {
		if err := s.releaseQueue(ctx, *v.Execution); err != nil {
			return v.privateExecution(), err
		}
	}
	return v.privateExecution(), nil
}

// TryLock obtains a workflow-owned operation fence bounded by the activity context.
func (s *Client) TryLock(ctx context.Context, id string) (func() error, bool, error) {
	p, e := s.parent(ctx)
	if e != nil {
		return nil, false, e
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, false, task.ErrInvalid
	}
	// The lease cannot outlive the operation's bounded context by more than two
	// seconds. Every state mutation is fenced; persisted provider intents prevent
	// another attempt from blindly dispatching an ambiguous operation.
	until := deadline.Add(2 * time.Second)
	if ceiling := time.Now().Add(90 * time.Second); until.After(ceiling) {
		until = ceiling
	}
	v, e := s.update(ctx, p.Namespace, p.ID, Request{Kind: "lock", ID: id, Until: until})
	if e != nil || !v.Found {
		return nil, false, e
	}
	release := func() error {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := s.update(cleanup, p.Namespace, p.ID, Request{Kind: "unlock", ID: id})
		return err
	}
	return release, true, nil
}

// LoadHistoryPage reads an encrypted provider-history page through its owning workflow.
func (s *Client) LoadHistoryPage(ctx context.Context, ns, id, scan, cursor string) ([]byte, error) {
	r, e := s.query(ctx, ns, id, Request{Kind: "page", Key: scan + "/" + cursor})
	return r.Page, e
}

// SaveHistoryPage preserves an immutable provider-history page before continuing the scan.
func (s *Client) SaveHistoryPage(ctx context.Context, ns, id, scan, cursor string, page []byte) error {
	_, e := s.update(ctx, ns, id, Request{Kind: "page", Key: scan + "/" + cursor, Page: page})
	return e
}

// ClearHistoryScan clears intermediate pages after authoritative evidence is saved.
func (s *Client) ClearHistoryScan(ctx context.Context, ns, id, scan string) error {
	_, e := s.update(ctx, ns, id, Request{Kind: "clear-pages", Key: scan + "/"})
	return e
}

func archiveName(ns, id string) string {
	sum := sha256.Sum256([]byte(ns + "\x00" + id))
	return hex.EncodeToString(sum[:])
}

func (s *Client) finalState(ctx context.Context, ns, id string) (*State, error) {
	if ns != s.config.Namespace || id == "" || s.config.Archive == nil {
		return nil, task.ErrNotFound
	}
	data, err := s.config.Archive.Lookup(ctx, archiveName(ns, id))
	if errors.Is(err, temporalpayload.ErrNotFound) {
		return nil, task.ErrNotFound
	}
	if err != nil {
		return nil, task.ErrUnavailable
	}
	var state State
	if json.Unmarshal(data, &state) != nil || len(state.ExecutionClaimSecrets) != 0 || !state.isFinalArchive(ns, id) {
		return nil, task.ErrUnavailable
	}
	return &state, nil
}

func (s *State) isFinalArchive(ns, id string) bool {
	if s.Graph.Namespace != ns || s.Graph.ID != id || s.Graph.State != "closed" ||
		s.Graph.ExecutionBackend != durable.Backend || s.Durable.Backend != durable.Backend ||
		s.Durable.Namespace != ns || s.Durable.ID != id ||
		s.Receipt.Namespace != ns || s.Receipt.ID != id || s.Digest == "" {
		return false
	}
	switch s.Durable.State {
	case durable.Cancelled, durable.Expired, "completed", "failed", "incomplete":
	default:
		return false
	}
	if s.Graph.Workflow.InspectionRetention != s.Durable.InspectionRetention {
		return false
	}
	if s.Durable.RetainsInspection() {
		terminalDiscard := s.Durable.WorkspaceRetention && !s.Durable.InspectionRetention && (s.Durable.DesiredState == durable.Cancelled || s.Durable.DesiredState == durable.Expired)
		cleanupApplied := false
		for _, command := range s.Durable.Commands {
			if command.Input.Kind == "cleanup" && command.State == durable.Applied {
				cleanupApplied = true
				break
			}
		}
		if (!terminalDiscard && (!s.Durable.CleanupRequested || !cleanupApplied)) || s.verifyCleanup() != nil {
			return false
		}
	}
	for _, member := range s.Graph.Members {
		if member.State != task.Closed || member.ResourcesRetained {
			return false
		}
		for _, prior := range member.PriorExecutions {
			if prior.ResourcesRetained {
				return false
			}
		}
	}
	for executionID, execution := range s.Executions {
		if execution.ID != executionID || execution.Namespace != ns || execution.ParentID != id ||
			execution.State != task.Closed || execution.ResourcesRetained {
			return false
		}
	}
	for resultID, result := range s.Results {
		if result.ID != resultID || result.Namespace != ns || result.TaskID != id {
			return false
		}
	}
	return true
}

// ArchiveTask publishes immutable final evidence before the task workflow closes.
func (s *Client) ArchiveTask(ctx context.Context, ns, id string) error {
	if s.config.Archive == nil {
		return task.ErrUnavailable
	}
	response, err := s.query(ctx, ns, id, Request{Kind: "state"})
	if err != nil {
		return err
	}
	if response.State == nil || !response.State.isFinalArchive(ns, id) {
		return task.ErrConflict
	}
	state := response.State
	// Operational locks and cached read pages have no purpose in final evidence.
	state.Locks = nil
	state.Pages = nil
	state.ExecutionClaimSecrets = nil
	for _, execution := range state.Executions {
		if execution.State == task.Closed && !queueHeld(execution) && !execution.ResourcesRetained {
			if err := s.releaseQueue(ctx, execution); err != nil {
				return err
			}
		}
	}
	data, err := json.Marshal(state)
	if err != nil {
		return task.ErrInvalid
	}
	if err := s.config.Archive.Publish(ctx, archiveName(ns, id), data); err != nil {
		return task.ErrUnavailable
	}
	return nil
}
