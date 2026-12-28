// Package temporalstate holds application state inside its owning Temporal workflow.
// Activities access it through acknowledged Updates; no worker-local state is authoritative.
package temporalstate

import (
	"encoding/json"
	"reflect"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Protocol names distinguish workflow-owned state from the retired database contract.
const (
	QueryName         = "task-data-v4"
	UpdateName        = "task-mutate-v4"
	QueueWorkflowName = "orchestrator.provider-queue.v2"
)

// State is replayed with the task workflow and carried across Continue-As-New.
type State struct {
	Receipt               graph.Record                    `json:"receipt"`
	Digest                string                          `json:"digest"`
	Graph                 graph.Record                    `json:"graph"`
	Durable               durable.Task                    `json:"durable"`
	Executions            map[string]task.Record          `json:"executions"`
	ExecutionClaimSecrets map[string]executionClaimSecret `json:"execution_claim_secrets,omitempty"`
	Results               map[string]graph.Result         `json:"results"`
	Pages                 map[string][]byte               `json:"pages"`
	Locks                 map[string]Lock                 `json:"locks"`
}

// Lock fences one bounded activity operation by its execution identity and deadline.
type Lock struct {
	Owner string    `json:"owner"`
	Until time.Time `json:"until"`
}

// Request selects a typed read or validated state transition.
type Request struct {
	Kind        string               `json:"kind"`
	ID          string               `json:"id,omitempty"`
	Key         string               `json:"key,omitempty"`
	Owner       string               `json:"owner,omitempty"`
	Revision    int64                `json:"revision,omitempty"`
	Graph       *graph.Record        `json:"graph,omitempty"`
	Durable     *durable.Task        `json:"durable,omitempty"`
	Execution   *task.Record         `json:"execution,omitempty"`
	ClaimSecret executionClaimSecret `json:"execution_claim_secret,omitempty"`
	Results     []graph.Result       `json:"results,omitempty"`
	Page        []byte               `json:"page,omitempty"`
	Until       time.Time            `json:"until,omitzero"`

	// Set only by the owning workflow after its queue-read activity succeeds.
	verifiedRetirement bool
}

// Response contains the selected result without exposing unrelated records.
type Response struct {
	Error       string               `json:"error,omitempty"`
	Graph       *graph.Record        `json:"graph,omitempty"`
	Durable     *durable.Task        `json:"durable,omitempty"`
	Execution   *task.Record         `json:"execution,omitempty"`
	ClaimSecret executionClaimSecret `json:"execution_claim_secret,omitempty"`
	Result      *graph.Result        `json:"result,omitempty"`
	Page        []byte               `json:"page,omitempty"`
	Digest      string               `json:"digest,omitempty"`
	Found       bool                 `json:"found"`
	State       *State               `json:"state,omitempty"`
}

// New freezes admission and creates its command authority in one workflow input.
func New(record graph.Record, digest string) *State {
	record = clone(record)
	record.Revision = 1
	return &State{Receipt: clone(record), Digest: digest, Graph: record,
		Durable: durable.Task{InspectionRetention: record.Workflow.InspectionRetention,
			ID: record.ID, Namespace: record.Namespace, Backend: durable.Backend, Revision: 1, Started: true,
			DesiredState: durable.Running, State: "accepted", CreatedAt: record.CreatedAt, UpdatedAt: record.CreatedAt, Deadline: record.Deadline},
		Executions: make(map[string]task.Record), Results: make(map[string]graph.Result), Pages: make(map[string][]byte), Locks: make(map[string]Lock)}
}

// Register installs pure reads and fenced state transitions. Cross-task claim
// retirement also requires a read from the queue workflow before it can commit.
func Register(ctx workflow.Context, state *State) error {
	if err := workflow.SetQueryHandler(ctx, QueryName, func(req Request) (Response, error) {
		response, err := state.read(req)
		if err != nil {
			return Response{Error: err.Error()}, nil
		}
		return response, nil
	}); err != nil {
		return err
	}
	return workflow.SetUpdateHandler(ctx, UpdateName, func(updateCtx workflow.Context, req Request) (Response, error) {
		if req.Kind == poolUpdate {
			return state.selectEnvironment(updateCtx, req)
		}
		if lookup, ok := state.crossTaskRetirement(req, workflow.Now(updateCtx)); ok {
			check := workflow.WithLocalActivityOptions(updateCtx, workflow.LocalActivityOptions{
				StartToCloseTimeout: 5 * time.Second,
				RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
			})
			if err := workflow.ExecuteLocalActivity(check, RetirementCheckActivity, lookup).Get(check, &req.verifiedRetirement); err != nil {
				return Response{}, temporal.NewNonRetryableApplicationError(task.ErrUnavailable.Error(), task.ErrUnavailable.Error(), nil)
			}
		}
		response, err := state.apply(req, workflow.Now(updateCtx))
		if err != nil {
			return Response{}, temporal.NewNonRetryableApplicationError(err.Error(), err.Error(), nil)
		}
		return response, nil
	})
}

func clone[T any](value T) T {
	// These types contain only JSON-serializable values. Copying prevents query/update
	// responses and immutable admission snapshots from sharing mutable maps or slices.
	data, _ := json.Marshal(value)
	var out T
	_ = json.Unmarshal(data, &out)
	return out
}

func (s *State) read(req Request) (Response, error) {
	switch req.Kind {
	case "receipt":
		return Response{Graph: ptr(clone(s.Receipt)), Digest: s.Digest, Found: true}, nil
	case "graph":
		return Response{Graph: ptr(clone(s.Graph)), Found: true}, nil
	case "durable":
		return Response{Durable: ptr(clone(s.Durable)), Found: true}, nil
	case "execution":
		value, ok := s.Executions[req.ID]
		if !ok {
			return Response{}, task.ErrNotFound
		}
		return s.executionResponse(value), nil
	case "result":
		value, ok := s.Results[req.ID]
		if !ok {
			return Response{}, task.ErrNotFound
		}
		return Response{Result: ptr(clone(value)), Found: true}, nil
	case "page":
		value, ok := s.Pages[req.Key]
		return Response{Page: append([]byte(nil), value...), Found: ok}, nil
	case "state":
		safe := *s
		safe.ExecutionClaimSecrets = nil
		return Response{State: ptr(clone(safe)), Found: true}, nil
	default:
		return Response{}, task.ErrInvalid
	}
}
func ptr[T any](value T) *T { return &value }

func (s *State) apply(req Request, now time.Time) (Response, error) {
	switch req.Kind {
	case "lock":
		if req.ID == "" || req.Owner == "" || !req.Until.After(now) || req.Until.After(now.Add(2*time.Minute)) {
			return Response{}, task.ErrInvalid
		}
		lock := s.Locks[req.ID]
		if lock.Owner != "" && lock.Owner != req.Owner && now.Before(lock.Until) {
			return Response{}, nil
		}
		s.Locks[req.ID] = Lock{Owner: req.Owner, Until: req.Until}
		return Response{Found: true}, nil
	case "unlock":
		if s.Locks[req.ID].Owner == req.Owner {
			delete(s.Locks, req.ID)
		}
		return Response{Found: true}, nil
	case "graph":
		return s.saveGraph(req, now)
	case "durable":
		if req.Durable == nil || req.Durable.ID != s.Graph.ID || req.Durable.Namespace != s.Graph.Namespace {
			return Response{}, task.ErrInvalid
		}
		next := clone(*req.Durable)
		if s.Durable.Revision != req.Revision {
			return Response{}, task.ErrConflict
		}
		if s.Durable.WorkspaceRetention != next.WorkspaceRetention {
			return Response{}, task.ErrInvalid
		}
		if err := durable.ValidateUpdateAt(s.Durable, next, now); err != nil {
			return Response{}, err
		}
		if s.Graph.HasCurrentFinalResult() && (len(next.Reviews) != len(s.Durable.Reviews) ||
			len(next.Plans) != len(s.Durable.Plans) || len(next.Questions) != len(s.Durable.Questions)) {
			return Response{}, task.ErrConflict
		}
		for _, review := range next.Reviews[len(s.Durable.Reviews):] {
			result, found := s.Results[review.ResultID]
			if !found || result.MemberID != review.AuthorMemberID || result.Outcome != "success" || len(result.Repositories) == 0 {
				return Response{}, task.ErrInvalid
			}
			reviewer, found := memberForReview(s.Graph, review.MemberID)
			if !found || reviewer.Attempt != review.Attempt {
				return Response{}, task.ErrConflict
			}
			for alias := range result.Repositories {
				if _, selected := reviewer.Workflow.Repositories[alias]; !selected {
					return Response{}, task.ErrConflict
				}
			}
		}
		if next.CleanupRequested && next.AppliedSequence > s.Durable.AppliedSequence {
			command := next.Commands[next.AppliedSequence-1]
			if command.Input.Kind == "cleanup" && command.State == durable.Applied {
				if err := s.verifyCleanup(); err != nil {
					return Response{}, err
				}
			}
		}
		next.Revision = req.Revision + 1
		next.UpdatedAt = now
		next.Started = true
		s.Durable = next
		return Response{Durable: ptr(clone(next)), Found: true}, nil
	case "create-execution":
		return s.createExecution(req, now)
	case "execution":
		return s.saveExecution(req, now)
	case "page":
		if req.Key == "" {
			return Response{}, task.ErrInvalid
		}
		if old, ok := s.Pages[req.Key]; ok && !reflect.DeepEqual(old, req.Page) {
			return Response{}, task.ErrConflict
		}
		s.Pages[req.Key] = append([]byte(nil), req.Page...)
		return Response{Found: true}, nil
	case "clear-pages":
		for key := range s.Pages {
			if len(key) >= len(req.Key) && key[:len(req.Key)] == req.Key {
				delete(s.Pages, key)
			}
		}
		return Response{Found: true}, nil
	default:
		return Response{}, task.ErrInvalid
	}
}

func (s *State) fenced(id, owner string, now time.Time) bool {
	lock := s.Locks[id]
	return owner != "" && lock.Owner == owner && now.Before(lock.Until)
}

func sameWorkflow(a, b task.Workflow) bool { return reflect.DeepEqual(a, b) }

func (s *State) allowed(record task.Record, now time.Time) bool {
	if !s.Durable.AllowsNewWork(now) {
		return false
	}
	for _, item := range s.Durable.WorkItems {
		if item.ID != record.WorkItemID || item.ActiveAttempt != record.Attempt {
			continue
		}
		for _, attempt := range item.Attempts {
			if attempt.Generation == record.Attempt && attempt.ExecutionID == record.ID && !attempt.Revoked {
				return true
			}
		}
	}
	return false
}

func (s *State) createExecution(req Request, now time.Time) (Response, error) {
	if req.Execution == nil || req.ClaimSecret != "" {
		return Response{}, task.ErrInvalid
	}
	// The initial execution has no provider authority. In particular a
	// prefilled claim must never stand in for a saved cleanup lookup.
	initial := req.Execution
	if initial.CleanupVerified || initial.CreateAttempted || initial.ClaimAttempted ||
		initial.ClaimAcknowledged || initial.ComputeAttempted || initial.SessionID != "" ||
		initial.Claim != (task.Claim{}) || initial.ClaimObservation != nil || len(initial.ClaimPollHistory) != 0 ||
		initial.Worker != (task.WorkerReceipt{}) || initial.PoolProbe != 0 ||
		(initial.Workflow.Binding.Pool != nil && initial.RuntimeEnvironmentID != "") ||
		initial.PauseStage != "" || initial.PauseRevision != 0 || initial.CreateFailure != nil {
		return Response{}, task.ErrInvalid
	}
	r := clone(*req.Execution)
	if previous, exists := s.Executions[r.ID]; exists {
		if previous.ParentID != r.ParentID || previous.WorkItemID != r.WorkItemID || previous.Attempt != r.Attempt || !sameWorkflow(previous.Workflow, r.Workflow) || previous.Text != r.Text {
			return Response{}, task.ErrConflict
		}
		return s.executionResponse(previous), nil
	}
	if !s.fenced(s.Graph.ID, req.Owner, now) || r.ParentID != s.Graph.ID || r.Namespace != s.Graph.Namespace || r.State != task.Accepted || !s.allowed(r, now) {
		return Response{}, task.ErrConflict
	}
	valid := false
	for _, m := range s.Graph.Members {
		text := m.Text
		if m.Continuation != "" {
			text += "\n\n" + m.Continuation
		}
		if m.ID == r.WorkItemID && m.ExecutionID == r.ID && m.Attempt == r.Attempt && !m.StopRequested && m.State == task.Accepted && sameWorkflow(m.Workflow, r.Workflow) && text == r.Text && r.Deadline.Equal(s.Graph.Deadline) {
			valid = true
		}
	}
	if !valid {
		return Response{}, task.ErrConflict
	}
	r.Revision = 1
	s.Executions[r.ID] = r
	return s.executionResponse(r), nil
}

func (s *State) saveExecution(req Request, now time.Time) (Response, error) {
	if req.Execution == nil {
		return Response{}, task.ErrInvalid
	}
	r := clone(*req.Execution)
	r.Claim.Secret = string(req.ClaimSecret)
	old, ok := s.Executions[r.ID]
	if !ok {
		return Response{}, task.ErrNotFound
	}
	old.Claim.Secret = string(s.ExecutionClaimSecrets[r.ID])
	if old.ComputeAttempted && !r.ComputeAttempted || old.CreateAttempted && !r.CreateAttempted || !task.ValidWorkerTransition(old.Worker, r.Worker) || r.Worker.State != "" && (r.Workflow.Binding.Mode != task.CustomerManaged || !old.ComputeAttempted) ||
		r.Workflow.Binding.Mode == task.CustomerManaged && r.ComputeAttempted && r.State == task.Closed && r.Worker.State != "stopped" {
		return Response{}, task.ErrConflict
	}
	if r.PoolProbe != old.PoolProbe || old.Workflow.Binding.Pool != nil && (old.RuntimeEnvironmentID != r.RuntimeEnvironmentID || old.RuntimeEnvironmentID == "" && (r.CreateAttempted || r.ClaimAttempted || r.ComputeAttempted || r.SessionID != "")) {
		return Response{}, task.ErrConflict
	}
	if old.Claim.Secret == "" {
		hasSecret := r.Claim.Secret != ""
		if hasSecret != task.HasClaimSecretEvidence(r) {
			return Response{}, task.ErrInvalid
		}
		if hasSecret && (!old.ClaimAttempted || old.ClaimObservation != nil || old.Claim.ID != "") {
			return Response{}, task.ErrInvalid
		}
	}
	if !s.fenced(r.ID, req.Owner, now) && !s.fenced(s.Graph.ID, req.Owner, now) {
		return Response{}, task.ErrConflict
	}
	if old.Revision != req.Revision {
		return Response{}, task.ErrConflict
	}
	if r.Namespace != old.Namespace || r.ParentID != old.ParentID || r.WorkItemID != old.WorkItemID || r.Attempt != old.Attempt || r.Text != old.Text || !sameWorkflow(r.Workflow, old.Workflow) || !r.CreatedAt.Equal(old.CreatedAt) || !r.Deadline.Equal(old.Deadline) || r.ExecutionBackend != old.ExecutionBackend || old.StopRequested && !r.StopRequested || old.State == task.Closed && r.State != task.Closed || !preservesRetention(old, r) || !preservesPauseStage(old, r) || !preservesClaimEvidence(old, r) || !preservesEvidence(old, r) {
		return Response{}, task.ErrInvalid
	}
	if (!old.CreateAttempted && r.CreateAttempted || !old.ClaimAttempted && r.ClaimAttempted || !old.ComputeAttempted && r.ComputeAttempted) && !s.allowed(r, now) {
		return Response{}, task.ErrConflict
	}
	if r.PauseStage == task.PauseStopping && old.PauseStage == "" &&
		(r.PauseRevision != s.Durable.Revision || len(s.Graph.Repositories) == 0 || s.Graph.StopRequested ||
			s.Durable.CleanupRequested || s.Durable.DesiredState == durable.Cancelled || s.Durable.DesiredState == durable.Expired ||
			s.Durable.DeadlineReached(now)) {
		return Response{}, task.ErrConflict
	}
	terminalWorkspacePurge := s.Durable.WorkspaceRetention && !s.Durable.InspectionRetention &&
		(s.Durable.DesiredState == durable.Cancelled || s.Durable.DesiredState == durable.Expired)
	if r.PurgeRequested && !old.PurgeRequested && (!s.Durable.RetainsInspection() || !s.Durable.CleanupRequested && !terminalWorkspacePurge) {
		return Response{}, task.ErrConflict
	}
	if len(r.ClaimPollHistory) > len(old.ClaimPollHistory) {
		observation := r.ClaimPollHistory[len(r.ClaimPollHistory)-1]
		if observation.Disposition == task.CrossTaskRetiredDisposition {
			if !req.verifiedRetirement || !s.allowed(old, now) || old.ClaimObservation == nil {
				return Response{}, task.ErrConflict
			}
			if _, ok := retirementLookup(old, *old.ClaimObservation); !ok {
				return Response{}, task.ErrInvalid
			}
		}
		if observation.Disposition == "closed_predecessor" || observation.Disposition == "retained_predecessor" {
			if old.ClaimObservation == nil {
				return Response{}, task.ErrConflict
			}
			_, owned, err := s.predecessorClaim(old, *old.ClaimObservation, observation.Disposition)
			if err != nil {
				return Response{}, err
			}
			if !owned {
				return Response{}, task.ErrConflict
			}
		}
	}
	r.Revision = req.Revision + 1
	r.UpdatedAt = now
	s.setExecutionClaimSecret(r.ID, req.ClaimSecret)
	r.Claim.Secret = ""
	s.Executions[r.ID] = r
	if r.PauseStage == task.PauseRetained && !s.Durable.WorkspaceRetention {
		s.Durable.WorkspaceRetention = true
		s.Durable.Revision++
		s.Durable.UpdatedAt = now
	}
	return s.executionResponse(r), nil
}

func (s *State) saveGraph(req Request, now time.Time) (Response, error) {
	if req.Graph == nil {
		return Response{}, task.ErrInvalid
	}
	r := clone(*req.Graph)
	old := s.Graph
	if !s.fenced(old.ID, req.Owner, now) || old.Revision != req.Revision {
		return Response{}, task.ErrConflict
	}
	if r.ID != old.ID || r.Namespace != old.Namespace || !sameWorkflow(r.Workflow, old.Workflow) || r.Text != old.Text || !reflect.DeepEqual(r.Repositories, old.Repositories) || !reflect.DeepEqual(r.Checkout, old.Checkout) || !reflect.DeepEqual(r.WorkBoard, old.WorkBoard) || !reflect.DeepEqual(r.Acceptance, old.Acceptance) || !reflect.DeepEqual(r.FrozenBindings, old.FrozenBindings) || r.ExecutionBackend != old.ExecutionBackend || !r.CreatedAt.Equal(old.CreatedAt) || !r.Deadline.Equal(old.Deadline) || old.StopRequested && !r.StopRequested || old.State == "closed" && r.State != "closed" || !preservesWorkflowGraph(old, r) {
		return Response{}, task.ErrInvalid
	}
	if !newGraphWorkAllowed(old, r, now) || !s.Durable.AllowsNewWork(now) && !newGraphWorkAllowed(old, r, old.Deadline) {
		return Response{}, task.ErrConflict
	}
	for _, m := range r.Members {
		if m.Workflow.Binding.Pool != nil && (m.RuntimeEnvironmentID != "" || m.SessionID != "") {
			child, ok := s.Executions[m.ExecutionID]
			if !ok || child.RuntimeEnvironmentID == "" || child.RuntimeEnvironmentID != m.RuntimeEnvironmentID || child.Workflow.Binding.EnvironmentID != m.RuntimeEnvironmentID || (m.SessionID != "" && child.SessionID != m.SessionID) {
				return Response{}, task.ErrConflict
			}
		}
	}
	if err := s.validateArchivedExecutions(old, r); err != nil {
		return Response{}, err
	}
	if err := s.validateRetentionProjections(old, r); err != nil {
		return Response{}, err
	}
	if err := s.validateCreateFailureProjections(old, r); err != nil {
		return Response{}, err
	}
	if len(r.Members) > len(old.Members) && !s.Durable.AllowsNewWork(now) {
		return Response{}, task.ErrConflict
	}
	for i, action := range r.Actions {
		if i < len(old.Actions) && action.ReplyDispatches == old.Actions[i].ReplyDispatches {
			continue
		}
		for _, m := range r.Members {
			if m.ID == action.MemberID && !s.allowed(task.Record{ID: m.ExecutionID, WorkItemID: m.ID, Attempt: m.Attempt}, now) {
				return Response{}, task.ErrConflict
			}
		}
	}
	for i, delivery := range r.Deliveries {
		if !delivery.Attempted || i < len(old.Deliveries) && old.Deliveries[i].Attempted && delivery.Dispatches == old.Deliveries[i].Dispatches {
			continue
		}
		recipientAllowed := false
		for _, member := range r.Members {
			if member.ID == delivery.RecipientID {
				recipientAllowed = (delivery.Dispatches == 0 || delivery.RecipientExecutionID == member.ExecutionID) &&
					s.allowed(task.Record{ID: member.ExecutionID, WorkItemID: member.ID, Attempt: member.Attempt}, now)
				break
			}
		}
		if !recipientAllowed {
			return Response{}, task.ErrConflict
		}
	}
	if old.HasCurrentFinalResult() && (len(r.Results) != len(old.Results) || len(r.Members) != len(old.Members)) {
		return Response{}, task.ErrConflict
	}
	if len(r.Results)-len(old.Results) != len(req.Results) {
		return Response{}, task.ErrInvalid
	}
	for i, result := range req.Results {
		ref := r.Results[len(old.Results)+i]
		if result.ID != ref.ID || result.TaskID != r.ID || result.Namespace != r.Namespace || result.MemberID != ref.MemberID || result.Role != ref.Role || result.Outcome != ref.Outcome || result.WorkKey != ref.WorkKey {
			return Response{}, task.ErrInvalid
		}
		if result.CompleteTask != (r.LatestResultID == result.ID) || result.CompleteTask && result.Role != "coordinator" {
			return Response{}, task.ErrInvalid
		}
		for alias, repository := range result.Repositories {
			if _, attached := r.Repositories[alias]; !attached || !task.IsGitCommit(repository.Commit) || repository.Ref == "" {
				return Response{}, task.ErrInvalid
			}
		}
		if _, exists := s.Results[result.ID]; exists {
			return Response{}, task.ErrConflict
		}
		found := false
		for _, m := range r.Members {
			if m.ID == result.MemberID {
				found = s.allowed(task.Record{ID: m.ExecutionID, WorkItemID: m.ID, Attempt: m.Attempt}, now)
			}
		}
		if !found {
			return Response{}, task.ErrConflict
		}
	}
	for _, result := range req.Results {
		s.Results[result.ID] = clone(result)
	}
	r.Revision = req.Revision + 1
	r.UpdatedAt = now
	s.Graph = r
	return Response{Graph: ptr(clone(r)), Found: true}, nil
}

// memberForReview returns the current logical assignment for a review action.
func memberForReview(g graph.Record, id string) (graph.Member, bool) {
	for _, m := range g.Members {
		if m.ID == id {
			return m, true
		}
	}
	return graph.Member{}, false
}
