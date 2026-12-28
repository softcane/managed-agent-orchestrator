package task

import "context"

// Fallback is the single approved destination. The service fills Binding once,
// before admission. MaxAttempts counts the initial execution.
type Fallback struct {
	ResultNames []string `json:"result_names,omitempty"`
	ProfileName string   `json:"profile_name"`
	Binding     Binding  `json:"binding"`
	MaxAttempts int64    `json:"max_attempts"`
	Allow       []string `json:"allow"`
}

// Capabilities describe operations available for one account and execution mode.
type Capabilities struct {
	Queue, CustomerManaged, Cancellation, Recovery bool
}

// CapabilityProvider declares the operations supported by a session adapter.
type CapabilityProvider interface {
	Capabilities(Binding) Capabilities
}

// QueueRuntime is optional. Only a binding with Queue capability can poll.
type QueueRuntime interface {
	ObserveClaim(context.Context, Binding) (Claim, bool, PollObservation, error)
	Acknowledge(context.Context, Binding, Claim) error
	StopWork(context.Context, Binding, Claim) error
}

// WorkerReceipt is a verified acknowledgement of one external execution.
type WorkerReceipt struct {
	WorkerID string `json:"worker_id"`
	Sequence int64  `json:"sequence"`
	State    string `json:"state"`
}

// ExternalWorker owns its compute and fences stopped attempts permanently.
type ExternalWorker interface {
	Scope() string
	Ensure(context.Context, Record) (WorkerReceipt, error)
	Stop(context.Context, Record) (WorkerReceipt, error)
}

// NeedsExecutor includes both Kubernetes and customer-supplied executors.
func NeedsExecutor(b Binding) bool { return UsesSandbox(b) || b.Mode == CustomerManaged }

// SetExternalWorker wires the deployment's trusted executor before processing tasks.
func (e *Engine) SetExternalWorker(w ExternalWorker) { e.external = w }

func (e *Engine) queue(b Binding) (QueueRuntime, bool) {
	c, ok := e.runtime.(CapabilityProvider)
	q, implements := e.runtime.(QueueRuntime)
	return q, ok && implements && c.Capabilities(b).Queue && UsesSandbox(b)
}

func (e *Engine) workerMatches(b Binding) bool {
	return e.external != nil && b.WorkerScope != "" && b.WorkerScope == e.external.Scope()
}

// ValidWorkerTransition enforces the same monotonic worker identity in the
// activity and in Temporal's write path, including a stop before first ack.
func ValidWorkerTransition(old, next WorkerReceipt) bool {
	if old == next {
		return true
	}
	return next.WorkerID != "" && (old.WorkerID == "" || old.WorkerID == next.WorkerID) &&
		next.Sequence > old.Sequence && old.State != "stopped" && (next.State == "running" || next.State == "stopped")
}

func (e *Engine) observeWorker(ctx context.Context, r *Record) error {
	if !e.workerMatches(r.Workflow.Binding) {
		return e.hold(ctx, r, "worker_scope_changed")
	}
	receipt, err := e.external.Ensure(ctx, *r)
	if err == ErrUnavailable {
		return e.pending(ctx, r, "worker_unavailable")
	}
	if err != nil || !ValidWorkerTransition(r.Worker, receipt) || receipt.State == "" {
		return e.hold(ctx, r, "worker_identity_unconfirmed")
	}
	if r.Worker == receipt && r.State == Running && r.Reason == "" {
		return nil
	}
	r.Worker = receipt
	r.State = Running
	r.Reason = ""
	if receipt.State == "stopped" {
		r.RuntimeTerminal = true
		r.Reason = "worker_stopped"
	}
	return e.save(ctx, r)
}

func (e *Engine) stopWorker(ctx context.Context, r *Record, status *cleanupStatus) {
	if !r.ComputeAttempted || r.Worker.State == "stopped" {
		return
	}
	if !e.workerMatches(r.Workflow.Binding) {
		status.note("worker_scope_changed", ErrUnknown)
		return
	}
	receipt, err := e.external.Stop(ctx, *r)
	if err == ErrUnavailable {
		status.note("worker_stop_pending", err)
		return
	}
	if err != nil || receipt.State != "stopped" || !ValidWorkerTransition(r.Worker, receipt) {
		status.note("worker_stop_unconfirmed", ErrUnknown)
		return
	}
	r.Worker = receipt
}
