// Package provider routes frozen workflow bindings to configured provider accounts.
package provider

import (
	"context"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Account connects a provider account alias to an initialized client.
type Account struct {
	Provider string
	Name     string
	Runtime  task.TeamRuntime
}

type accountKey struct {
	provider string
	name     string
}

// Registry dispatches account-scoped operations without falling back to another client.
type Registry struct {
	accounts map[accountKey]task.TeamRuntime
}

var _ task.TeamRuntime = (*Registry)(nil)
var _ task.QueueRuntime = (*Registry)(nil)
var _ task.CapabilityProvider = (*Registry)(nil)
var _ task.InspectionRuntime = (*Registry)(nil)
var _ task.ClaimInspector = (*Registry)(nil)
var _ task.RetiredClaimPolicy = (*Registry)(nil)
var _ task.RetiredClaimInspector = (*Registry)(nil)

// New creates an immutable registry of configured provider accounts.
func New(accounts []Account) (*Registry, error) {
	if len(accounts) == 0 {
		return nil, task.ErrInvalid
	}
	registry := &Registry{accounts: make(map[accountKey]task.TeamRuntime, len(accounts))}
	for _, account := range accounts {
		key := accountKey{provider: account.Provider, name: account.Name}
		if key.provider == "" || key.name == "" || account.Runtime == nil || registry.accounts[key] != nil {
			return nil, task.ErrInvalid
		}
		registry.accounts[key] = account.Runtime
	}
	return registry, nil
}

func (r *Registry) lookup(binding task.Binding, frozen bool) (task.TeamRuntime, error) {
	runtime := r.accounts[accountKey{provider: binding.Provider, name: binding.Account}]
	if runtime == nil || (frozen && binding.RuntimeScope == "") {
		return nil, task.ErrInvalid
	}
	if frozen {
		if err := runtime.ValidateBinding(binding); err != nil {
			return nil, err
		}
	}
	return runtime, nil
}

// ValidateBinding verifies the frozen provider account and runtime scope.
func (r *Registry) ValidateBinding(binding task.Binding) error {
	_, err := r.lookup(binding, true)
	return err
}

// Capabilities reports only operations supported by the frozen account.
func (r *Registry) Capabilities(binding task.Binding) task.Capabilities {
	runtime, err := r.lookup(binding, true)
	if err != nil {
		return task.Capabilities{}
	}
	return capabilities(runtime, binding)
}

func capabilities(runtime task.TeamRuntime, binding task.Binding) task.Capabilities {
	provider, ok := runtime.(task.CapabilityProvider)
	if !ok {
		return task.Capabilities{}
	}
	supported := provider.Capabilities(binding)
	if _, ok := runtime.(task.QueueRuntime); !ok {
		supported.Queue = false
	}
	return supported
}

func (r *Registry) lookupQueue(binding task.Binding) (task.TeamRuntime, task.QueueRuntime, error) {
	runtime, err := r.lookup(binding, true)
	if err != nil {
		return nil, nil, err
	}
	queue, ok := runtime.(task.QueueRuntime)
	if !ok || !capabilities(runtime, binding).Queue {
		return nil, nil, task.ErrUnknown
	}
	return runtime, queue, nil
}

// Do not open a session unless this account can reconcile and stop it.
func canStart(runtime task.TeamRuntime, b task.Binding) bool {
	c := capabilities(runtime, b)
	if !c.Cancellation || !c.Recovery || c.Queue != (b.QueueScope != "") {
		return false
	}
	switch b.Mode {
	case task.CustomerManaged:
		return c.CustomerManaged && !c.Queue
	case task.ProviderHosted:
		return !c.Queue
	case task.OrchestratorManaged:
		return true
	default:
		return false
	}
}

// Verify resolves and freezes the configured runtime scope.
func (r *Registry) Verify(ctx context.Context, binding task.Binding) (task.Binding, error) {
	runtime, err := r.lookup(binding, false)
	if err != nil {
		return task.Binding{}, err
	}
	verified, err := runtime.Verify(ctx, binding)
	if err != nil {
		return task.Binding{}, err
	}
	if verified.Provider != binding.Provider || verified.Account != binding.Account || verified.RuntimeScope == "" {
		return task.Binding{}, task.ErrInvalid
	}
	if err := runtime.ValidateBinding(verified); err != nil {
		return task.Binding{}, err
	}
	if !canStart(runtime, verified) {
		return task.Binding{}, task.ErrInvalid
	}
	return verified, nil
}

// Create creates the assigned provider session.
func (r *Registry) Create(ctx context.Context, req task.CreateRequest) (task.Session, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return task.Session{}, err
	}
	if !canStart(runtime, req.Workflow.Binding) {
		return task.Session{}, task.ErrInvalid
	}
	return runtime.Create(ctx, req)
}

// Find recovers a verified provider session identity.
func (r *Registry) Find(ctx context.Context, req task.CreateRequest) (task.Session, bool, error) {
	binding := req.Workflow.Binding
	runtime, err := r.lookup(binding, true)
	if err != nil {
		return task.Session{}, false, err
	}
	if !capabilities(runtime, binding).Recovery {
		return task.Session{}, false, task.ErrUnavailable
	}
	return runtime.Find(ctx, req)
}

// ObserveClaim forwards the poll and its evidence from the accepted account.
func (r *Registry) ObserveClaim(ctx context.Context, binding task.Binding) (task.Claim, bool, task.PollObservation, error) {
	_, queue, err := r.lookupQueue(binding)
	if err != nil {
		return task.Claim{}, false, task.PollObservation{}, err
	}
	return queue.ObserveClaim(ctx, binding)
}

// KnownRetiredClaim checks only the frozen account's explicit retirement policy.
func (r *Registry) KnownRetiredClaim(binding task.Binding, observation task.PollObservation) bool {
	runtime, _, err := r.lookupQueue(binding)
	if err != nil {
		return false
	}
	policy, ok := runtime.(task.RetiredClaimPolicy)
	return ok && policy.KnownRetiredClaim(binding, observation)
}

// VerifyRetiredClaim forwards read-only terminal verification within frozen scope.
func (r *Registry) VerifyRetiredClaim(ctx context.Context, binding task.Binding, claim task.Claim) (bool, error) {
	runtime, _, err := r.lookupQueue(binding)
	if err != nil {
		return false, err
	}
	inspector, ok := runtime.(task.RetiredClaimInspector)
	if !ok {
		return false, task.ErrUnknown
	}
	return inspector.VerifyRetiredClaim(ctx, binding, claim)
}

// FindClaim performs optional read-only work inspection in the frozen account.
// It grants cleanup identity only and never falls back to a mutating poll.
func (r *Registry) FindClaim(ctx context.Context, binding task.Binding, sessionID string) (task.Claim, bool, error) {
	runtime, _, err := r.lookupQueue(binding)
	if err != nil {
		return task.Claim{}, false, err
	}
	inspector, ok := runtime.(task.ClaimInspector)
	if !ok {
		return task.Claim{}, false, task.ErrUnknown
	}
	return inspector.FindClaim(ctx, binding, sessionID)
}

// Acknowledge acknowledges previously persisted work.
func (r *Registry) Acknowledge(ctx context.Context, binding task.Binding, claim task.Claim) error {
	_, queue, err := r.lookupQueue(binding)
	if err != nil {
		return err
	}
	return queue.Acknowledge(ctx, binding, claim)
}

// StopWork stops verified claimed work.
func (r *Registry) StopWork(ctx context.Context, binding task.Binding, claim task.Claim) error {
	_, queue, err := r.lookupQueue(binding)
	if err != nil {
		return err
	}
	return queue.StopWork(ctx, binding, claim)
}

// Observe reads verified provider session evidence.
func (r *Registry) Observe(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) (task.Observation, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return task.Observation{}, err
	}
	return runtime.Observe(ctx, req, id, claim)
}

// Close closes the assigned provider session.
func (r *Registry) Close(ctx context.Context, req task.CreateRequest, id string) error {
	binding := req.Workflow.Binding
	runtime, err := r.lookup(binding, true)
	if err != nil {
		return err
	}
	if !capabilities(runtime, binding).Cancellation {
		return task.ErrUnavailable
	}
	return runtime.Close(ctx, req, id)
}

// Quiesce dispatches the retention operation only to the frozen provider account.
func (r *Registry) Quiesce(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) error {
	binding := req.Workflow.Binding
	runtime, err := r.lookup(binding, true)
	if err != nil {
		return err
	}
	inspector, ok := runtime.(task.InspectionRuntime)
	if !ok || !capabilities(runtime, binding).Cancellation {
		return task.ErrUnavailable
	}
	return inspector.Quiesce(ctx, req, id, claim)
}

// VerifyQuiesced independently reads retained execution state from its frozen account.
func (r *Registry) VerifyQuiesced(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) (bool, error) {
	binding := req.Workflow.Binding
	runtime, err := r.lookup(binding, true)
	if err != nil {
		return false, err
	}
	inspector, ok := runtime.(task.InspectionRuntime)
	if !ok || !capabilities(runtime, binding).Cancellation {
		return false, task.ErrUnavailable
	}
	return inspector.VerifyQuiesced(ctx, req, id, claim)
}

// ListCalls reads provider-verified tool calls.
func (r *Registry) ListCalls(ctx context.Context, req task.CreateRequest, id string) ([]task.ToolCall, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return nil, err
	}
	return runtime.ListCalls(ctx, req, id)
}

// SubmitReply submits a durable tool reply.
func (r *Registry) SubmitReply(ctx context.Context, req task.CreateRequest, id string, reply task.ToolReply) error {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return err
	}
	return runtime.SubmitReply(ctx, req, id, reply)
}

// HasReply reads provider evidence for a reply.
func (r *Registry) HasReply(ctx context.Context, req task.CreateRequest, id string, reply task.ToolReply) (bool, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return false, err
	}
	return runtime.HasReply(ctx, req, id, reply)
}

// SendMessage delivers a persisted message to an assigned session.
func (r *Registry) SendMessage(ctx context.Context, req task.CreateRequest, id string, msg task.Message) error {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return err
	}
	return runtime.SendMessage(ctx, req, id, msg)
}

// HasMessage reads provider evidence for a message.
func (r *Registry) HasMessage(ctx context.Context, req task.CreateRequest, id string, msg task.Message) (bool, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return false, err
	}
	return runtime.HasMessage(ctx, req, id, msg)
}

var _ task.InterruptedToolRuntime = (*Registry)(nil)

// PreparePodRecovery snapshots only the frozen account's failed-worker calls.
func (r *Registry) PreparePodRecovery(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) (task.PodRecoverySnapshot, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return task.PodRecoverySnapshot{}, err
	}
	recovery, ok := runtime.(task.InterruptedToolRuntime)
	if !ok {
		return task.PodRecoverySnapshot{}, nil
	}
	return recovery.PreparePodRecovery(ctx, req, id, claim)
}

// InterruptedToolSettled checks native evidence before permitting replacement.
func (r *Registry) InterruptedToolSettled(ctx context.Context, req task.CreateRequest, id string, claim task.Claim, call task.InterruptedTool) (bool, error) {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return false, err
	}
	recovery, ok := runtime.(task.InterruptedToolRuntime)
	if !ok {
		return false, task.ErrInvalid
	}
	return recovery.InterruptedToolSettled(ctx, req, id, claim, call)
}

// ReportInterruptedTool dispatches one previously persisted interruption result.
func (r *Registry) ReportInterruptedTool(ctx context.Context, req task.CreateRequest, id string, claim task.Claim, call task.InterruptedTool) error {
	runtime, err := r.lookup(req.Workflow.Binding, true)
	if err != nil {
		return err
	}
	recovery, ok := runtime.(task.InterruptedToolRuntime)
	if !ok {
		return task.ErrInvalid
	}
	return recovery.ReportInterruptedTool(ctx, req, id, claim, call)
}
