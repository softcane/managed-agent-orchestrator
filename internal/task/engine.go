package task

import (
	"context"
	"errors"
	"time"
)

// Engine advances saved executions for Temporal. Each transition owns one task
// lock and persists mutation intent before external requests.
type Engine struct {
	store    Store
	runtime  Runtime
	compute  Compute
	external ExternalWorker
	// Now can be set before execution for deterministic deadline tests.
	Now func() time.Time
}

// NewEngine creates a worker without starting background goroutines.
func NewEngine(store Store, runtime Runtime, compute Compute) (*Engine, error) {
	if store == nil || runtime == nil {
		return nil, ErrInvalid
	}
	return &Engine{store: store, runtime: runtime, compute: compute, Now: time.Now}, nil
}

// AdvanceTemporal advances one bounded session transition for the Temporal owner.
func (e *Engine) AdvanceTemporal(ctx context.Context, namespace, id string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	release, locked, err := e.store.TryLock(ctx, id)
	if err != nil {
		return err
	}
	if !locked {
		return ErrUnavailable
	}
	defer func() { err = errors.Join(err, release()) }()
	record, err := e.store.Get(ctx, namespace, id)
	if err != nil || record.State == Closed {
		return err
	}
	if record.ExecutionBackend != "temporal" {
		return ErrConflict
	}
	deadline := record.Deadline

	if !record.StopRequested && !e.Now().Before(deadline) {
		record.StopRequested = true
		record.State = Stopping
		record.Reason = "deadline_reached"
		if err := e.save(ctx, &record); err != nil {
			return err
		}
	}
	if record.StopRequested {
		if record.PauseStage != "" {
			return ErrConflict
		}
		return e.stop(ctx, &record)
	}
	if record.confirmedNoSession() {
		return e.hold(ctx, &record, "session_create_rejected")
	}

	// A slow verification or intent commit must not permit a later mutation
	// beyond the original task deadline. Cleanup uses the independent context
	// above so it remains possible after the execution window closes. The
	// create receipt can also be saved after that window closes.
	transitionCtx := ctx
	var stopExecution context.CancelFunc
	ctx, stopExecution = context.WithDeadline(ctx, record.Deadline)
	defer stopExecution()

	if record.Workflow.Binding.Pool != nil && record.RuntimeEnvironmentID == "" {
		selector, ok := e.store.(interface {
			SelectEnvironment(context.Context, Record) error
		})
		if !ok || record.State != Accepted {
			return ErrConflict
		}
		return selector.SelectEnvironment(ctx, record)
	}
	if err := e.runtime.ValidateBinding(record.Workflow.Binding); err != nil {
		return e.hold(ctx, &record, "runtime_account_changed")
	}
	b := record.Workflow.Binding
	if UsesSandbox(b) && e.compute == nil {
		return e.hold(ctx, &record, "sandbox_disabled")
	}
	if b.Mode == CustomerManaged && !e.workerMatches(b) {
		return e.hold(ctx, &record, "worker_scope_changed")
	}
	switch record.State {
	case Accepted, Creating:
		return e.create(ctx, transitionCtx, &record)
	case Claiming:
		return e.claim(ctx, &record)
	case Launching:
		return e.launch(ctx, &record)
	case Running, Completed:
		return e.observe(ctx, &record)
	case Held:
		if record.Reason == "sandbox_tool_recovery_outcome_unknown" {
			return e.observe(ctx, &record)
		}
		if retired, err := e.retireObservedClaim(ctx, &record); err != nil || retired {
			return err
		}
		// Preserve the hold without attempting a provider mutation.
		return e.save(ctx, &record)
	default:
		return e.hold(ctx, &record, "invalid_saved_state")
	}
}

func (e *Engine) save(ctx context.Context, record *Record) error {
	record.UpdatedAt = e.Now().UTC()
	saved, err := e.store.Save(ctx, *record, record.Revision)
	if err != nil {
		return err
	}
	*record = saved
	return nil
}

func (e *Engine) hold(ctx context.Context, record *Record, reason string) error {
	record.State = Held
	record.Reason = reason
	return e.save(ctx, record)
}

func createRequest(record Record) CreateRequest {
	return CreateRequest{TaskID: record.ID, Namespace: record.Namespace,
		ParentTaskID: record.ParentID, Workflow: record.Workflow, Text: record.Text}
}

func (e *Engine) create(ctx, transitionCtx context.Context, record *Record) error {
	var session Session
	if record.CreateAttempted {
		var found bool
		var err error
		session, found, err = e.runtime.Find(ctx, createRequest(*record))
		if err != nil {
			return e.pending(ctx, record, "session_observation_unavailable")
		}
		if !found || session.ID == "" {
			return e.hold(ctx, record, "session_create_outcome_unknown")
		}
	} else {

		record.CreateAttempted = true
		record.State = Creating
		if err := e.save(ctx, record); err != nil {
			return err
		}
		var err error
		session, err = e.runtime.Create(ctx, createRequest(*record))
		if err != nil || session.ID == "" {
			if record.Workflow.Binding.Provider == "openai" && session.ID == "" {
				record.CreateFailure = createFailure(err)
				if record.confirmedNoSession() {
					return e.hold(transitionCtx, record, "session_create_rejected")
				}
				if record.CreateFailure != nil {
					return e.pending(transitionCtx, record, "session_create_unconfirmed")
				}
			}
			return e.pending(ctx, record, "session_create_unconfirmed")
		}
	}
	record.SessionID = session.ID
	record.RuntimeEnvironmentID = session.EnvironmentID
	record.RuntimeRemoteURL = session.RemoteURL
	switch {
	case !NeedsExecutor(record.Workflow.Binding):
		record.State = Running
	default:
		record.State = Launching
		if _, ok := e.queue(record.Workflow.Binding); ok {
			record.State = Claiming
		}
	}
	record.Reason = ""
	return e.save(ctx, record)
}

func (e *Engine) claim(ctx context.Context, record *Record) error {
	if record.Claim.Secret != "" && HasClaimSecretEvidence(*record) {
		// The accepted response and secret committed before a process stopped
		// between evidence publication and its phase projection. No new poll.
		record.State = Launching
		record.Reason = ""
		return e.save(ctx, record)
	}
	if record.ClaimAttempted || record.ClaimObservation != nil {
		if retired, err := e.retireObservedClaim(ctx, record); err != nil || retired {
			return err
		}
		return e.hold(ctx, record, "work_claim_outcome_unknown")
	}

	queue, ok := e.queue(record.Workflow.Binding)
	if !ok {
		return e.hold(ctx, record, "queue_capability_unavailable")
	}
	record.ClaimAttempted = true
	if err := e.save(ctx, record); err != nil {
		return err
	}
	claim, found, observation, err := queue.ObserveClaim(ctx, record.Workflow.Binding)
	if err == nil && !found && claim == (Claim{}) && observation.ConfirmsEmptyQueue() {
		// The receipt and reset commit together. An earlier empty response can
		// never clear a later poll whose response was lost.
		record.ClaimPollHistory = append(record.ClaimPollHistory, observation)
		record.ClaimAttempted = false
		return e.pending(ctx, record, "waiting_for_queued_session")
	}
	if observation.Failure == "empty" {
		observation.Failure = "invalid_response"
		err = ErrUnknown
	}
	if observation != (PollObservation{}) {
		record.ClaimObservation = &observation
		// Preserve an accepted owned result with its observation. Invalid or
		// foreign candidates stay diagnostic evidence only, without secrets.
		if err == nil && found && claim.ID != "" && claim.SessionID == record.SessionID {
			record.Claim = claim
			if claim.Secret != "" && !HasClaimSecretEvidence(*record) {
				record.Claim = Claim{}
				err = ErrUnknown
			}
		}
		if saveErr := e.save(ctx, record); saveErr != nil {
			return saveErr
		}
		if retired, retireErr := e.retireObservedClaim(ctx, record); retireErr != nil || retired {
			return retireErr
		}
	}
	if err != nil || !found || record.ClaimObservation == nil {
		return e.hold(ctx, record, "work_claim_outcome_unknown")
	}
	// Only an accepted matching claim grants execution/cleanup authority.
	// Rejected or foreign candidate identities remain in ClaimObservation.
	if claim.SessionID != record.SessionID || claim.ID == "" {
		return e.hold(ctx, record, "unexpected_queued_session")
	}
	if record.Claim.Secret == "" {
		return e.hold(ctx, record, "work_secret_unavailable")
	}
	record.State = Launching
	record.Reason = ""
	return e.save(ctx, record)
}

func (e *Engine) launch(ctx context.Context, record *Record) error {
	queue, requiresClaim := e.queue(record.Workflow.Binding)
	if requiresClaim && record.Claim.Secret == "" {
		// A persisted launch without its original secret must not trigger a
		// fresh poll or assignment replacement.
		return e.hold(ctx, record, "sandbox_claim_secret_missing")
	}
	if requiresClaim && !record.ClaimAcknowledged {
		if !HasClaimSecretEvidence(*record) {
			return e.hold(ctx, record, "work_claim_outcome_unknown")
		}
		if err := queue.Acknowledge(ctx, record.Workflow.Binding, record.Claim); err != nil {
			if errors.Is(err, ErrUnknown) {
				return e.hold(ctx, record, "work_acknowledgement_unknown")
			}
			return e.pending(ctx, record, "work_acknowledgement_pending")
		}
		record.ClaimAcknowledged = true
		return e.save(ctx, record)
	}
	if !record.ComputeAttempted {
		record.ComputeAttempted = true
		return e.save(ctx, record)
	}
	if record.Workflow.Binding.Mode == CustomerManaged {
		return e.observeWorker(ctx, record)
	}
	observation, err := e.compute.Ensure(ctx, *record)
	computeReason := observation.Issue.reason()
	if err != nil {
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrUnknown) {
			if computeReason == "" {
				computeReason = "sandbox_identity_unconfirmed"
			}
			return e.hold(ctx, record, computeReason)
		}
		return e.pending(ctx, record, "sandbox_start_pending")
	}
	if observation.NetworkPolicyUID != "" {
		record.NetworkPolicyUID = observation.NetworkPolicyUID
	}
	if observation.SecretUID != "" {
		record.WorkSecretName = observation.SecretName
		record.WorkSecretUID = observation.SecretUID
	}
	if observation.UID != "" {
		record.SandboxName = observation.Name
		record.SandboxUID = observation.UID
	}
	if observation.Ready {
		record.State = Running
		record.Reason = "waiting_for_provider_connection"
	} else if computeReason != "" {
		record.Reason = computeReason
	}
	if err := e.save(ctx, record); err != nil {
		return err
	}
	if record.SandboxUID != "" {
		// A short-lived worker can finish before compute Ready is observed.
		return e.observe(ctx, record)
	}
	return nil
}

func (e *Engine) observe(ctx context.Context, record *Record) error {
	if record.Workflow.Binding.Mode == CustomerManaged && !record.RuntimeTerminal {
		if err := e.observeWorker(ctx, record); err != nil || record.State != Running || record.Reason != "" {
			return err
		}
	}
	wasConnected, wasTerminal, previousReason := record.RuntimeConnected, record.RuntimeTerminal, record.Reason
	computeReason := ""
	var failedPod *FailedPod
	if UsesSandbox(record.Workflow.Binding) && record.SandboxUID != "" && !record.RuntimeTerminal {
		sandbox, err := e.compute.Ensure(ctx, *record)
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrUnknown) {
			record.RuntimeTerminal = true
			record.Reason = "sandbox_lost"
			return e.save(ctx, record)
		}
		if err != nil {
			return e.pending(ctx, record, "sandbox_observation_unavailable")
		}
		if sandbox.Pod != nil {
			if record.WorkspacePod == nil {
				pod := *sandbox.Pod
				record.WorkspacePod = &pod
				return e.save(ctx, record)
			}
			if record.WorkspacePod.UID != sandbox.Pod.UID {
				if record.WorkspacePod.WorkspaceUID == "" {
					record.RuntimeTerminal = true
					return e.pending(ctx, record, "sandbox_container_terminated")
				}
				if record.WorkspacePod.WorkspaceUID != sandbox.Pod.WorkspaceUID {
					return e.hold(ctx, record, "sandbox_replacement_storage_unconfirmed")
				}
				return e.recoverPod(ctx, record, *record.WorkspacePod, sandbox.Pod)
			}
			if *record.WorkspacePod != *sandbox.Pod {
				return e.hold(ctx, record, "sandbox_restart_identity_unconfirmed")
			}
		} else if record.WorkspacePod != nil && sandbox.FailedPod == nil {
			return e.pending(ctx, record, "sandbox_replacement_pending")
		}
		failedPod = sandbox.FailedPod
		if record.State == Launching {
			computeReason = sandbox.Issue.reason()
		}
	}
	observation, err := e.runtime.Observe(ctx, createRequest(*record), record.SessionID, record.Claim)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			return e.hold(ctx, record, "invalid_provider_result")
		}
		if errors.Is(err, ErrUnknown) || errors.Is(err, ErrConflict) {
			return e.hold(ctx, record, "provider_identity_unconfirmed")
		}
		if failedPod != nil {
			return e.recoverPod(ctx, record, *failedPod, nil)
		}
		if computeReason != "" {
			return e.pending(ctx, record, computeReason)
		}
		return e.pending(ctx, record, "provider_observation_unavailable")
	}
	if observation.Connected {
		record.RuntimeConnected = true
		if record.Reason == "waiting_for_provider_connection" {
			record.Reason = ""
		}
	}

	if observation.Failed {
		record.RuntimeTerminal = true
		record.Reason = "provider_session_terminal"
	}
	if failedPod != nil && !record.RuntimeTerminal {
		return e.recoverPod(ctx, record, *failedPod, nil)
	}
	if wasConnected == record.RuntimeConnected && wasTerminal == record.RuntimeTerminal && previousReason == record.Reason {
		return nil
	}
	return e.save(ctx, record)
}

func (e *Engine) pending(ctx context.Context, record *Record, reason string) error {
	record.Reason = reason
	return e.save(ctx, record)
}

type cleanupStatus struct {
	pending string
	held    string
}

func (s *cleanupStatus) note(reason string, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, ErrUnknown) || errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) {
		if s.held == "" {
			s.held = reason
		}
	} else if s.pending == "" {
		s.pending = reason
	}
}

func (e *Engine) stop(ctx context.Context, record *Record) error {
	if record.Workflow.InspectionRetention && !record.PurgeRequested {
		return e.retain(ctx, record)
	}
	return e.deleteResources(ctx, record)
}

// PurgeRetained persists explicit deletion intent for a retained or still
// active inspection execution. A closed execution stays closed during purge.
func (e *Engine) PurgeRetained(ctx context.Context, namespace, id string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	release, locked, err := e.store.TryLock(ctx, id)
	if err != nil {
		return err
	}
	if !locked {
		return ErrUnavailable
	}
	defer func() { err = errors.Join(err, release()) }()
	record, err := e.store.Get(ctx, namespace, id)
	if err != nil {
		return err
	}
	if (!record.Workflow.InspectionRetention && record.PauseStage != PauseRetained) || record.ExecutionBackend != "temporal" {
		return ErrConflict
	}
	if record.State == Closed && !record.ResourcesRetained {
		return nil
	}
	if !record.PurgeRequested {
		record.PurgeRequested = true
		record.StopRequested = true
		if err := e.save(ctx, &record); err != nil {
			return err
		}
	}
	return e.deleteResources(ctx, &record)
}

func (e *Engine) retain(ctx context.Context, record *Record) error {
	var status cleanupStatus
	if record.needsProviderCleanup() {
		if err := e.runtime.ValidateBinding(record.Workflow.Binding); err != nil {
			return e.hold(ctx, record, "runtime_account_changed")
		}
		if err := e.resolveCleanupIdentities(ctx, record, &status); err != nil {
			return err
		}
		if record.SessionID != "" {
			runtime, ok := e.runtime.(InspectionRuntime)
			if !ok {
				return e.hold(ctx, record, "inspection_quiescence_unavailable")
			}
			claim := record.Claim
			if claim.SessionID != record.SessionID {
				claim = Claim{}
			}
			quiesceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := runtime.Quiesce(quiesceCtx, createRequest(*record), record.SessionID, claim)
			if err == nil {
				var verified bool
				verified, err = runtime.VerifyQuiesced(quiesceCtx, createRequest(*record), record.SessionID, claim)
				if err == nil && !verified {
					err = ErrUnavailable
				}
			}
			cancel()
			status.note("inspection_quiescence_pending", err)
		}
	}
	if record.ClaimAttempted && (!ReceivedOwnedClaim(*record) || record.Claim.ID == "" || record.Claim.SessionID != record.SessionID) {
		status.note("cleanup_work_identity_unknown", ErrUnknown)
	}
	if status.held != "" {
		return e.hold(ctx, record, status.held)
	}
	if status.pending != "" {
		record.State = Stopping
		return e.pending(ctx, record, status.pending)
	}
	record.State = Closed
	record.ResourcesRetained = record.SessionID != "" || record.ComputeAttempted || record.SandboxName != "" || record.SandboxUID != ""
	record.Reason = ""
	return e.save(ctx, record)
}

func (e *Engine) deleteResources(ctx context.Context, record *Record) error {
	// Independent cleanup gets separate budgets so a provider outage cannot
	// indefinitely leave task-owned compute running.
	var status cleanupStatus
	if record.PauseStage != PauseVerifying && record.PauseStage != PauseDeleting && record.PauseStage != PauseRetained && record.needsProviderCleanup() {
		if err := e.runtime.ValidateBinding(record.Workflow.Binding); err != nil {
			status.held = "runtime_account_changed"
		} else if err := e.stopProvider(ctx, record, &status); err != nil {
			return err
		}
	}
	if record.Workflow.Binding.Mode == CustomerManaged {
		e.stopWorker(ctx, record, &status)
	} else if UsesSandbox(record.Workflow.Binding) && e.compute == nil {
		status.note("sandbox_disabled", ErrUnknown)
	} else if UsesSandbox(record.Workflow.Binding) {
		deleteCtx, cancel := context.WithTimeout(ctx, 7*time.Second)
		deleted, err := e.compute.Delete(deleteCtx, *record)
		cancel()
		if errors.Is(err, ErrUnknown) || errors.Is(err, ErrConflict) {
			status.note("sandbox_identity_unconfirmed", err)
		} else if err != nil || !deleted {
			status.note("sandbox_cleanup_pending", ErrUnavailable)
		}
	}
	if record.ClaimAttempted && (record.Claim.ID == "" || record.Claim.SessionID != record.SessionID) {
		status.note("cleanup_work_identity_unknown", ErrUnknown)
	}
	// StopWork also accepts an absent item. A cleanup-only retirement needs
	// stronger evidence: exact stopped work and an independently absent session.
	unpolled := !record.ClaimAttempted && record.Claim.ID != "" &&
		record.Workflow.Binding.Provider == "anthropic" && UsesSandbox(record.Workflow.Binding)
	if unpolled && status.held == "" && status.pending == "" {
		status.note("cleanup_retirement_unverified", e.verifyCleanupClaim(ctx, *record))
	}
	if record.PurgeRequested && record.State == Closed && (status.held != "" || status.pending != "") {
		record.Reason = status.held
		if record.Reason == "" {
			record.Reason = status.pending
		}
		return e.save(ctx, record)
	}
	if status.held != "" {
		return e.hold(ctx, record, status.held)
	}
	if status.pending != "" {
		record.State = Stopping
		return e.pending(ctx, record, status.pending)
	}
	record.State = Closed
	record.ResourcesRetained = false
	record.CleanupVerified = unpolled
	record.Claim.Secret = ""
	record.Reason = ""
	if record.PauseStage == PauseDeleting {
		record.Reason = PauseWorkspaceClosedReason
	}
	return e.save(ctx, record)
}

func (e *Engine) verifyCleanupClaim(ctx context.Context, record Record) error {
	inspector, ok := e.runtime.(RetiredClaimInspector)
	if !ok || !HasUnpolledCleanupClaim(record) {
		return ErrUnknown
	}
	verifyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	verified, err := inspector.VerifyRetiredClaim(verifyCtx, record.Workflow.Binding, record.Claim)
	if err != nil {
		return err
	}
	if !verified {
		return ErrUnknown
	}
	return nil
}

func (e *Engine) stopProvider(ctx context.Context, record *Record, status *cleanupStatus) error {
	if err := e.resolveCleanupIdentities(ctx, record, status); err != nil {
		return err
	}
	if record.SessionID != "" {
		closeCtx, cancel := context.WithTimeout(ctx, 7*time.Second)
		err := e.runtime.Close(closeCtx, createRequest(*record), record.SessionID)
		cancel()
		status.note("session_cleanup_pending", err)
	}
	if record.Claim.ID != "" && record.Claim.SessionID == record.SessionID {
		queue, ok := e.queue(record.Workflow.Binding)
		if !ok {
			status.note("queue_capability_unavailable", ErrUnknown)
			return nil
		}
		workCtx, cancel := context.WithTimeout(ctx, 7*time.Second)
		err := queue.StopWork(workCtx, record.Workflow.Binding, record.Claim)
		cancel()
		status.note("work_cleanup_pending", err)
	}
	return nil
}

func (e *Engine) resolveCleanupIdentities(ctx context.Context, record *Record, status *cleanupStatus) error {
	if record.CreateAttempted && record.SessionID == "" && !record.confirmedNoSession() {
		lookupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		session, found, err := e.runtime.Find(lookupCtx, createRequest(*record))
		cancel()
		if err != nil || !found || session.ID == "" {
			status.note("cleanup_session_identity_unknown", ErrUnknown)
		} else {
			record.SessionID = session.ID
			if err := e.save(ctx, record); err != nil {
				return err
			}
		}
	}
	// Managed Anthropic sessions can enqueue work before the first poll.
	// Recover only cleanup identity, without recording a poll that never ran.
	binding := record.Workflow.Binding
	queuedSession := record.SessionID != "" && binding.Provider == "anthropic" && UsesSandbox(binding)
	if (record.ClaimAttempted || queuedSession) && record.Claim.ID == "" {
		if err := e.inspectCleanupClaim(ctx, record, status); err != nil {
			return err
		}
		// Unknown work remains held, but cancellation must still stop the
		// already-verified owned session and independent owned compute.
	}
	return nil
}

func (e *Engine) inspectCleanupClaim(ctx context.Context, record *Record, status *cleanupStatus) error {
	inspector, ok := e.runtime.(ClaimInspector)
	if !ok || record.SessionID == "" || (record.Claim.SessionID != "" && record.Claim.SessionID != record.SessionID) {
		status.note("cleanup_work_identity_unknown", ErrUnknown)
		return nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	claim, found, err := inspector.FindClaim(WithHistoryRequest(lookupCtx, createRequest(*record)), record.Workflow.Binding, record.SessionID)
	cancel()
	if err != nil || !found || claim.ID == "" || claim.SessionID != record.SessionID {
		status.note("cleanup_work_identity_unknown", ErrUnknown)
		return nil
	}
	if observed := record.ClaimObservation; observed != nil && observed.Received &&
		observed.WorkID != "" && observed.SessionID == record.SessionID &&
		observed.EnvironmentID == record.Workflow.Binding.EnvironmentID && observed.WorkID != claim.ID {
		// Inspection must not substitute a later work item for the original
		// observed poll response merely because it belongs to the same session.
		status.note("cleanup_work_identity_unknown", ErrUnknown)
		return nil
	}
	// Inspection grants cleanup identity only. Never use returned secret bytes
	// to acknowledge or launch a claim whose original poll outcome was lost.
	record.Claim = Claim{ID: claim.ID, SessionID: claim.SessionID}
	return e.save(ctx, record)
}

func (e *Engine) retireObservedClaim(ctx context.Context, record *Record) (bool, error) {
	if record.StopRequested || !record.ClaimAttempted || record.ClaimObservation == nil || record.Claim != (Claim{}) {
		return false, nil
	}
	original := *record.ClaimObservation
	if original.Disposition != "" || original.EnvironmentID != record.Workflow.Binding.EnvironmentID || original.SessionID == record.SessionID {
		return false, nil
	}
	classified := original
	classified.Disposition = "closed_predecessor"
	if !classified.ConfirmsRetiredWork() || AlreadyRetiredPoll(record.ClaimPollHistory, original) {
		return false, nil
	}
	if record.Workflow.InspectionRetention {
		owner, ok := e.store.(RetainedClaimOwner)
		runtime, supported := e.runtime.(InspectionRuntime)
		if ok && supported {
			prior, found, err := owner.RetainedClaimOwner(ctx, *record, original)
			if err != nil {
				return false, err
			}
			if found {
				verifyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				verified, err := runtime.VerifyQuiesced(verifyCtx, createRequest(prior), prior.SessionID, prior.Claim)
				cancel()
				if err != nil || !verified {
					return false, nil
				}
				classified.Disposition = "retained_predecessor"
			}
		}
	}
	if classified.Disposition != "retained_predecessor" {
		authorized := false
		if owner, ok := e.store.(RetiredClaimOwner); ok {
			found, err := owner.RetiredClaimOwner(ctx, *record, original)
			authorized = err == nil && found
		}
		if !authorized {
			if owner, ok := e.store.(CrossTaskRetiredClaimOwner); ok {
				found, err := owner.CrossTaskRetiredClaimOwner(ctx, *record, original)
				if err == nil && found {
					authorized = true
					classified.Disposition = CrossTaskRetiredDisposition
				}
			}
		}
		if !authorized {
			policy, ok := e.runtime.(RetiredClaimPolicy)
			if !ok || !policy.KnownRetiredClaim(record.Workflow.Binding, original) {
				return false, nil
			}
			classified.Disposition = "operator_verified_retired"
		}
		inspector, ok := e.runtime.(RetiredClaimInspector)
		if !ok {
			return false, nil
		}
		verifyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		verified, err := inspector.VerifyRetiredClaim(verifyCtx, record.Workflow.Binding, Claim{ID: original.WorkID, SessionID: original.SessionID})
		cancel()
		if err != nil || !verified {
			return false, nil
		}
	}
	// Retire this fully received response, not an ambiguous dispatch. The next
	// Step persists a distinct new poll intent; no provider mutation occurs here.
	record.ClaimPollHistory = append(record.ClaimPollHistory, classified)
	record.ClaimObservation = nil
	record.ClaimAttempted = false
	record.State = Claiming
	record.Reason = ""
	if err := e.save(ctx, record); err != nil {
		return false, err
	}
	return true, nil
}
