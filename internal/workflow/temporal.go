package workflow

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// AttemptAuthority rejects revoked or stale attempts before new mutations.
type AttemptAuthority interface {
	AttemptAllowed(context.Context, string, string, string, int64) error
}

// DomainTools validates permissions and persists idempotent native tool effects.
type DomainTools interface {
	Validate(context.Context, Record, Member, task.ToolCall) error
	HandleTool(context.Context, string, string, string, int64, string, task.ToolCall) (string, error)
}

type resultVerifier interface {
	VerifyResult(context.Context, Record, Member, map[string]task.RepositoryCommit, []string, bool) error
}

// ExecutionPreparer restores and releases a self-hosted connector's startup gate.
// Preparation must be idempotent for the saved execution identity.
type ExecutionPreparer interface {
	PrepareExecution(context.Context, string, string, string, string) error
}

func executionID(memberID string, attempt int64) string {
	return "execution-" + hash([]string{memberID, strconv.FormatInt(attempt, 10)})[:32]
}

func memberText(m Member) string {
	if m.Continuation == "" {
		return m.Text
	}
	return m.Text + "\n\n" + m.Continuation
}

// Snapshot reads the saved graph. It does not perform scheduling or provider I/O.
func (e *Engine) Snapshot(ctx context.Context, namespace, id string) (Record, error) {
	r, err := e.store.Get(ctx, namespace, id)
	if err == nil && r.ExecutionBackend != "temporal" {
		return Record{}, task.ErrConflict
	}
	return r, err
}

// HoldRecovery annotates a closed attempt whose replacement exceeded admission
// limits. It preserves its identity and evidence without publishing an agent result.
func (e *Engine) HoldRecovery(ctx context.Context, namespace, id, memberID, expectedExecutionID string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		m := &r.Members[index]
		if m.State != task.Closed {
			return task.ErrConflict
		}
		if m.Reason == "replacement_capacity_exhausted" {
			return nil
		}
		m.Reason = "replacement_capacity_exhausted"
		return e.save(ctx, r)
	})
}

func (e *Engine) temporalMutation(ctx context.Context, namespace, id string, mutate func(context.Context, *Record) error) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	release, locked, err := e.store.TryLock(ctx, id)
	if err != nil {
		return err
	}
	if !locked {
		return task.ErrUnavailable
	}
	defer func() { err = errors.Join(err, release()) }()
	r, err := e.Snapshot(ctx, namespace, id)
	if err != nil {
		return err
	}
	return mutate(ctx, &r)
}

func currentMember(r Record, memberID, expectedExecutionID string) (int, error) {
	index := memberIndex(r, memberID)
	if index < 0 {
		return -1, task.ErrNotFound
	}
	if expectedExecutionID == "" || r.Members[index].Attempt < 1 || r.Members[index].ExecutionID != expectedExecutionID {
		return -1, task.ErrConflict
	}
	return index, nil
}

// AdvanceMember performs one bounded execution transition for the current attempt.
// It never creates or advances another member's session.
func (e *Engine) AdvanceMember(ctx context.Context, namespace, id, memberID, expectedExecutionID string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		m := &r.Members[index]
		previous := assignmentStatus(*m)
		if e.Authority == nil {
			return task.ErrUnavailable
		}
		if err := e.Authority.AttemptAllowed(ctx, namespace, id, m.ID, m.Attempt); err != nil {
			return err
		}
		if r.StopRequested || e.taskTimedOut(*r) {
			return task.ErrConflict
		}
		if m.StopRequested || m.State == task.Closed {
			return nil
		}
		if m.UnstartedSuspended {

			m.UnstartedSuspended = false
			if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
				return err
			}
			m = &r.Members[index]
		}
		child, err := e.executions.Get(ctx, namespace, m.ExecutionID)
		if errors.Is(err, task.ErrNotFound) {
			if m.Materialized || m.SessionID != "" {
				m.ProtocolHeld = true
				m.State = task.Held
				m.Reason = "execution_record_missing"
				return e.saveAssignment(ctx, r, index, &previous)
			}

			now := e.Now().UTC()
			deadline := r.Deadline
			child = task.Record{ID: m.ExecutionID, ParentID: r.ID, WorkItemID: m.ID, Attempt: m.Attempt, ExecutionBackend: "temporal", Namespace: namespace, State: task.Accepted, Workflow: m.Workflow, Text: memberText(*m), CreatedAt: now, UpdatedAt: now, Deadline: deadline}
			child, err = e.executions.Create(ctx, child)
			if err != nil {
				return err
			}
			m.Materialized = true
			syncMember(m, child)
			return e.saveAssignment(ctx, r, index, &previous)
		}
		if err != nil {
			return err
		}
		if child.WorkItemID != m.ID || child.Attempt != m.Attempt || child.ExecutionBackend != "temporal" {
			return task.ErrConflict
		}
		if child.PauseStage != "" {
			m.Materialized = true
			syncMember(m, child)
			retireClosedResultReplies(r, *m)
			return e.saveAssignment(ctx, r, index, &previous)
		}
		if !m.Materialized {
			// Child admission can commit before its graph projection. Repair
			// concurrency and publication accounting before any provider mutation.
			m.Materialized = true
			syncMember(m, child)
			if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
				return err
			}
			m = &r.Members[index]
		}

		if m.Role != "coordinator" && m.Workflow.CloseAfterResult && m.ResultID != "" && temporalResultSettled(*r, m.ID) && memberRepliesConfirmed(*r, m.ID) && !unconfirmedInbound(*r, m.ID) {
			if _, err := e.executor.RequestStop(ctx, namespace, m.ExecutionID); err != nil {
				return err
			}
		}
		if child.State == task.Held && (child.Reason == "work_claim_outcome_unknown" || child.Reason == "work_secret_unavailable") && m.RecoveryCause == "" {
			// Preserve the original classification before deadline cleanup can
			// clear the execution's transient reason.
			syncMember(m, child)
			if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
				return err
			}
			m = &r.Members[index]
		}
		mutationCtx, cancel, err := e.mutationContext(ctx, *r)
		if err != nil {
			return err
		}
		defer cancel()
		wasConnected := child.RuntimeConnected
		if err := e.executor.AdvanceTemporal(mutationCtx, namespace, m.ExecutionID); err != nil {
			return err
		}
		child, err = e.executions.Get(ctx, namespace, m.ExecutionID)
		if err != nil {
			return err
		}
		syncMember(m, child)
		if err := e.prepareExecution(mutationCtx, *r, *m, child); err != nil {
			m.Reason = task.WorkspaceFailureReason(err)
			if saveErr := e.saveAssignment(ctx, r, index, &previous); saveErr != nil {
				return saveErr
			}
			return err
		}
		retireClosedResultReplies(r, *m)
		if child.State == task.Held && (child.Reason == "work_claim_outcome_unknown" || child.Reason == "work_secret_unavailable") && receivedOwnedClaim(child) {
			m.RecoveryRequested = true
			m.StopRequested = true
		} else if (child.State == task.Closed || child.RuntimeTerminal) && !claimReplacementSafe(child) {
			// Cleanup does not settle a transport-unknown environment-scoped
			// poll: it might still claim work created by a later attempt.
			m.RecoveryRequested = false
			m.Reason = "claim_recovery_unverified"
			r.State = "held"
			r.Reason = "claim_recovery_unverified"
		} else if child.State == task.Closed && memberNeedsContinuation(*r, *m) {

			m.RecoveryRequested = true
			m.Reason = "attempt_ended_before_completion"
		} else if child.RuntimeTerminal && !child.RuntimeConnected && memberNeedsContinuation(*r, *m) {
			m.StopRequested = true
			m.RecoveryRequested = true
			m.Reason = "attempt_ended_before_connection"
		}
		if r.State == "accepted" {
			r.State = "running"
		}
		if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
			return err
		}
		if !wasConnected && child.RuntimeConnected {
			saved := r.Members[index]
			e.logAssignment(ctx, *r, saved.ID, saved.ExecutionID, "provider_connection_observed",
				assignmentProvider(saved.Workflow.Binding.Provider))
		}
		return nil
	})
}

// ProcessTools observes verified native calls from only the current attempt.
func (e *Engine) ProcessTools(ctx context.Context, namespace, id, memberID, expectedExecutionID string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		if e.Authority == nil {
			return task.ErrUnavailable
		}
		if err := e.Authority.AttemptAllowed(ctx, namespace, id, memberID, r.Members[index].Attempt); err != nil {
			return err
		}
		workCtx, cancel, err := e.mutationContext(ctx, *r)
		if err != nil {
			return err
		}
		defer cancel()
		return e.callsFor(workCtx, r, memberID)
	})
}

// Reply reconciles saved tool acknowledgements without scheduling sessions.
func (e *Engine) Reply(ctx context.Context, namespace, id string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error { return e.replyActions(ctx, r) })
}

// Deliver reconciles saved peer/caller messages without scheduling sessions.
func (e *Engine) Deliver(ctx context.Context, namespace, id string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error { return e.deliver(ctx, r) })
}

// CleanupMember closes one attempt, retaining its logical work and evidence.
func (e *Engine) CleanupMember(ctx context.Context, namespace, id, memberID, expectedExecutionID string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		m := &r.Members[index]
		previous := assignmentStatus(*m)
		if m.State == task.Closed {
			return nil
		}
		m.StopRequested = true
		m.UnstartedSuspended = false
		if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
			return err
		}
		// Save replaces the record, so reacquire the member pointer.
		m = &r.Members[index]
		child, err := e.executions.Get(ctx, namespace, m.ExecutionID)
		if errors.Is(err, task.ErrNotFound) && !m.Materialized && m.SessionID == "" {
			m.State = task.Closed
			return e.saveAssignment(ctx, r, index, &previous)
		}
		if err != nil {
			return err
		}
		if syncClaimEvidence(m, child) {
			if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
				return err
			}
			m = &r.Members[index]
		}
		if _, err := e.executor.RequestStop(ctx, namespace, m.ExecutionID); err != nil {
			return err
		}
		if err := e.executor.AdvanceCleanup(ctx, namespace, m.ExecutionID); err != nil {
			return err
		}
		child, err = e.executions.Get(ctx, namespace, m.ExecutionID)
		if err != nil {
			return err
		}
		syncMember(m, child)
		retireClosedResultReplies(r, *m)

		return e.saveAssignment(ctx, r, index, &previous)
	})
}

// PurgeRetainedMember reconciles explicit deletion of the current attempt or
// a saved prior attempt. Active attempts use ordinary destructive stop.
func (e *Engine) PurgeRetainedMember(ctx context.Context, namespace, id, memberID, executionID string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index := memberIndex(*r, memberID)
		if index < 0 || !r.StopRequested || executionID == "" {
			return task.ErrConflict
		}
		m := &r.Members[index]
		previous := assignmentStatus(*m)
		current := m.ExecutionID == executionID
		attempt := m.Attempt
		var prior *ExecutionRef
		if current {
			if m.State == task.Closed && !m.ResourcesRetained {
				return nil
			}
		} else {
			for i := range m.PriorExecutions {
				if m.PriorExecutions[i].ID == executionID {
					prior = &m.PriorExecutions[i]
					break
				}
			}
			if prior == nil {
				return task.ErrConflict
			}
			if !prior.ResourcesRetained {
				return nil
			}
			attempt = prior.Attempt
		}
		child, err := e.executions.Get(ctx, namespace, executionID)
		if errors.Is(err, task.ErrNotFound) && current && !m.Materialized && m.SessionID == "" && m.SandboxName == "" {
			m.StopRequested = true
			m.UnstartedSuspended = false
			m.State = task.Closed
			return e.saveAssignment(ctx, r, index, &previous)
		}
		if err != nil {
			return err
		}
		if child.ParentID != r.ID || child.WorkItemID != m.ID || child.Attempt != attempt || !current && child.State != task.Closed {
			return task.ErrConflict
		}
		if !r.Workflow.InspectionRetention && child.PauseStage != task.PauseRetained {
			return task.ErrConflict
		}
		if err := e.executor.PurgeRetained(ctx, namespace, executionID); err != nil {
			return err
		}
		child, err = e.executions.Get(ctx, namespace, executionID)
		if err != nil {
			return err
		}
		if current {
			m.Materialized = true
			m.UnstartedSuspended = false
			syncMember(m, child)
			retireClosedResultReplies(r, *m)
			return e.saveAssignment(ctx, r, index, &previous)
		}
		if child.State != task.Closed || !child.PurgeRequested {
			return task.ErrConflict
		}
		if child.ResourcesRetained {
			return nil
		}
		prior.ResourcesRetained = false
		if err := e.save(ctx, r); err != nil {
			return err
		}
		e.logAssignment(ctx, *r, memberID, executionID, "assignment_retained_resources_removed")
		return nil
	})
}

// ReplaceMember creates a new attempt identity only after authoritative cleanup.
// Continuation is saved evidence, not a claim to restore hidden model state.
func (e *Engine) ReplaceMember(ctx context.Context, namespace, id, memberID, expectedExecutionID, continuation string) error {
	if !validText(continuation) {
		return task.ErrInvalid
	}
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		m := &r.Members[index]
		if r.StopRequested || e.taskTimedOut(*r) || m.State != task.Closed || !m.StopRequested {
			return task.ErrConflict
		}
		child, err := e.executions.Get(ctx, namespace, m.ExecutionID)
		if err != nil && (!errors.Is(err, task.ErrNotFound) || m.Materialized || m.SessionID != "") {
			return err
		}
		if err == nil && child.State != task.Closed {
			return task.ErrConflict
		}
		if err == nil && !claimReplacementSafe(child) {
			return task.ErrUnknown
		}

		before := *m
		if m.PortableRecovery() || m.Workflow.Fallback != nil && m.Attempt >= m.Workflow.Fallback.MaxAttempts {
			reason := RecoveryBlock(*r, *m)
			if block := ShutdownBlock(*r, *m, child); block != "" {
				reason = block
			}
			if reason != "" {
				if m.Reason != reason || r.State != "held" {
					m.Reason = reason
					r.State = "held"
					r.Reason = reason
					if err := e.save(ctx, r); err != nil {
						return err
					}
				}
				return task.ErrUnknown
			}
			*m = PortableReplacement(*r, *m)
			continuation = m.Continuation
		}

		// A closed native session cannot consume pending transport replies.
		// Preserve uncertainty and explicitly retire transport; never claim acknowledgement.
		for i := range r.Actions {
			a := &r.Actions[i]
			if a.MemberID == m.ID && a.ExecutionID == m.ExecutionID && !a.ReplyConfirmed {
				a.Retired = true
			}
		}
		origins := make(map[string]Delivery, len(r.Deliveries))
		for _, d := range r.Deliveries {
			if d.OriginDeliveryID == "" {
				origins[d.ID] = d
			}
		}

		var replacements []Delivery
		for i := range r.Deliveries {
			d := &r.Deliveries[i]
			if d.RecipientID != m.ID || d.SupersededBy != "" || (DeliveryReceived(*r, *d) && (!d.RequiresResponse || d.Responded)) {
				continue
			}
			replacementID := "recovery-" + hash([]string{d.ID, m.ExecutionID})[:32]
			var originalText string
			originID := d.OriginDeliveryID

			if originID == "" {
				originID = d.ID
			}
			original, ok := origins[originID]
			if !ok || original.RecipientID != d.RecipientID || original.SenderID != d.SenderID || original.RequiresResponse != d.RequiresResponse {
				return task.ErrConflict
			}
			originalText = strings.TrimPrefix(original.Message.Text, applicationMessageText(original.ID, "", original.RequiresResponse))

			text := "Carried forward after the previous execution closed. Original message follows; use the new Application message ID above for your response.\n\n" + originalText
			message := task.Message{ID: replacementID, Text: applicationMessageText(replacementID, text, d.RequiresResponse)}
			replacements = append(replacements, Delivery{ID: replacementID, OriginDeliveryID: originID, SenderID: d.SenderID, RecipientID: d.RecipientID, RequiresResponse: d.RequiresResponse, Message: message})
			d.SupersededBy = replacementID
		}

		r.Deliveries = append(r.Deliveries, replacements...)
		m.PriorExecutions = append(m.PriorExecutions, ExecutionRef{
			Provider: before.Workflow.Binding.Provider, ProfileName: before.Workflow.Binding.ProfileName, RuntimeEnvironmentID: before.RuntimeEnvironmentID, Checkpoint: before.Checkpoint,
			ResourcesRetained: m.ResourcesRetained, ID: m.ExecutionID, Attempt: m.Attempt,
			SessionID: m.SessionID, SandboxName: m.SandboxName, RecoveryCause: m.RecoveryCause,
			CreateFailure: m.CreateFailure, ClaimObservation: m.ClaimObservation, ClaimPollHistory: slices.Clone(m.ClaimPollHistory),
		})
		m.Attempt++
		m.ExecutionID = executionID(m.ID, m.Attempt)
		m.Continuation = continuation
		m.Materialized = false
		m.ResourcesRetained = false
		m.StopRequested = false
		m.ProtocolHeld = false
		m.RecoveryRequested = false
		m.RecoveryCause = ""
		m.CreateFailure = nil
		m.ClaimObservation = nil
		m.ClaimPollHistory = nil
		m.WaitingForAnswer = false
		m.UnstartedSuspended = false
		m.State = task.Accepted
		m.SessionID = ""
		m.SandboxName = ""
		m.RuntimeEnvironmentID = ""
		m.Reason = ""
		r.State = "running"
		r.Reason = ""
		return e.save(ctx, r)
	})
}

func claimReplacementSafe(child task.Record) bool {
	if child.Workflow.Binding.Provider != "anthropic" || !task.UsesSandbox(child.Workflow.Binding) || !child.ClaimAttempted {
		return true
	}
	return receivedOwnedClaim(child)
}

// receivedOwnedClaim proves that this poll returned a definite owned work item.
// It does not grant execution authority or imply that cleanup has completed.
func receivedOwnedClaim(child task.Record) bool {
	return child.ExecutionBackend == "temporal" && child.Workflow.Binding.Provider == "anthropic" && task.UsesSandbox(child.Workflow.Binding) && child.ClaimAttempted && task.ReceivedOwnedClaim(child)
}

// RequestExpiry records task expiry independently of cleanup completion.
func (e *Engine) RequestExpiry(ctx context.Context, namespace, id string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		if r.Reason == "deadline_reached" {
			return nil
		}
		if !e.taskTimedOut(*r) || r.StopRequested || r.State == "closed" {
			return task.ErrConflict
		}
		r.StopRequested = true
		r.State = "stopping"
		r.Reason = "deadline_reached"
		return e.save(ctx, r)
	})
}

// mutationContext cancels a pending non-cleanup operation at the persisted deadline.
func (e *Engine) mutationContext(ctx context.Context, r Record) (context.Context, context.CancelFunc, error) {

	remaining := r.Deadline.Sub(e.Now())
	if remaining <= 0 || r.StopRequested {
		return nil, nil, task.ErrConflict
	}
	workCtx, cancel := context.WithTimeout(ctx, remaining)
	return workCtx, cancel, nil
}

func (e *Engine) taskTimedOut(r Record) bool {
	return !e.Now().Before(r.Deadline)
}

// RequestStop revokes graph admission before cancellation cleanup is scheduled.
func (e *Engine) RequestStop(ctx context.Context, namespace, id string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		if r.StopRequested {
			return nil
		}
		r.StopRequested = true
		if r.State != "closed" {
			r.State = "stopping"
		}
		return e.save(ctx, r)
	})
}

// Finalize closes a completed or cancelled graph only after every attempt closed.
func (e *Engine) Finalize(ctx context.Context, namespace, id string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		if r.State == "closed" {
			return nil
		}
		if !r.StopRequested && (r.CompletedRevision != r.WorkRevision || r.LatestResultID == "") {
			return task.ErrConflict
		}
		for _, m := range r.Members {
			if m.State != task.Closed {
				return task.ErrConflict
			}
		}
		r.State = "closed"
		return e.save(ctx, r)
	})
}

// Answer saves one correlated application message for a correlated human answer.
// Exact retries retain the original message and cannot deliver a second answer.
func (e *Engine) Answer(ctx context.Context, namespace, id, memberID, questionID, text, commandID string) error {
	if !validText(text) || !validKey(questionID) || !validKey(commandID) {
		return task.ErrInvalid
	}
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		deliveryID := "answer-" + hash([]string{r.ID, questionID, commandID})[:32]
		message := task.Message{ID: deliveryID, Text: applicationMessageText(deliveryID, "Answer to saved question "+questionID+":\n"+text, false)}
		for _, d := range r.Deliveries {
			if d.ID == deliveryID {
				if d.RecipientID != memberID || d.Message != message {
					return task.ErrConflict
				}
				return nil
			}
		}
		recipient, ok := member(*r, memberID)
		if !ok || !recipient.Allows("Messages") || r.StopRequested || e.taskTimedOut(*r) {
			return task.ErrConflict
		}

		r.Deliveries = append(r.Deliveries, Delivery{ID: deliveryID, SenderID: "caller", RecipientID: memberID, Message: message})
		r.WorkRevision++
		r.State = "running"
		return e.save(ctx, r)
	})
}

func memberNeedsContinuation(r Record, m Member) bool {
	return m.ResultID == "" || m.AwaitingResponse || (m.Role == "coordinator" && r.CompletedRevision != r.WorkRevision)
}

// WaitMember retains why an attempt was closed so a correlated human answer can
// renew exactly that logical work, without renewing completed historical work.
func (e *Engine) WaitMember(ctx context.Context, namespace, id, memberID, expectedExecutionID string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		if r.Members[index].WaitingForAnswer {
			return nil
		}
		r.Members[index].WaitingForAnswer = true
		return e.save(ctx, r)
	})
}

// A confirmed closed execution can no longer consume native replies. Saved
// result evidence survives independently; retirement never asserts delivery.
func retireClosedResultReplies(r *Record, m Member) {
	if m.State != task.Closed || m.ResultID == "" {
		return
	}
	for i := range r.Actions {
		a := &r.Actions[i]
		if a.MemberID == m.ID && a.ExecutionID == m.ExecutionID && !a.ReplyConfirmed {
			a.Retired = true
		}
	}
}

func (e *Engine) prepareExecution(ctx context.Context, r Record, m Member, child task.Record) error {
	if child.SandboxUID == "" || !task.UsesSandbox(child.Workflow.Binding) || child.StopRequested || child.RuntimeTerminal ||
		(child.State != task.Running && child.State != task.Completed) {
		return nil
	}
	preparer, ok := e.Tools.(ExecutionPreparer)
	if !ok {
		return nil
	}
	preparationCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return preparer.PrepareExecution(preparationCtx, r.Namespace, r.ID, m.ID, m.ExecutionID)
}

// SuspendUnstarted parks work with no dispatched native effect while retaining
// its attempt identity. The graph lock serializes this check with AdvanceMember.
func (e *Engine) SuspendUnstarted(ctx context.Context, namespace, id, memberID, expectedExecutionID string) (bool, error) {
	suspended := false
	err := e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		m := &r.Members[index]
		if r.StopRequested || m.StopRequested || m.State != task.Accepted || m.SessionID != "" {
			return nil
		}
		child, err := e.executions.Get(ctx, namespace, m.ExecutionID)
		if errors.Is(err, task.ErrNotFound) {
			if m.Materialized {
				return nil
			}
		} else if err != nil {
			return err
		} else {
			if child.ExecutionBackend != "temporal" || child.WorkItemID != m.ID || child.Attempt != m.Attempt {
				return task.ErrConflict
			}
			if child.State != task.Accepted || child.StopRequested || child.CreateAttempted || child.ClaimAttempted || child.ComputeAttempted || child.SessionID != "" || child.Claim.ID != "" || child.SandboxUID != "" || child.WorkSecretUID != "" {
				return nil
			}
			m.Materialized = true
		}
		m.UnstartedSuspended = true
		if err := e.save(ctx, r); err != nil {
			return err
		}
		suspended = true
		return nil
	})
	return suspended, err
}

// ClearUnstartedSuspensions removes old quiescence acknowledgements before a
// resume command grants execution permission, preventing reuse by a newer pause.
func (e *Engine) ClearUnstartedSuspensions(ctx context.Context, namespace, id string) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		changed := false
		for i := range r.Members {
			if r.Members[i].UnstartedSuspended {
				r.Members[i].UnstartedSuspended = false
				changed = true
			}
		}
		if !changed {
			return nil
		}
		return e.save(ctx, r)
	})
}

// A one-shot replacement need not repeat an immutable result whose native reply
// became impossible on a confirmed closed prior execution. This permits automatic
// cleanup only; resultReplied and explicit workflow_release keep their contracts.
func temporalResultSettled(r Record, memberID string) bool {
	if resultReplied(r, memberID) {
		return true
	}
	m, found := member(r, memberID)
	if !found || m.ResultID == "" {
		return false
	}
	for _, action := range r.Actions {
		if action.MemberID != m.ID || !action.Retired || action.ExecutionID == "" || action.ExecutionID == m.ExecutionID ||
			action.Reply.IsError || action.Reply.Call.Name != "workflow_result" || action.Reply.Call.ID == "" {
			continue
		}
		prior := false
		for _, execution := range m.PriorExecutions {
			if execution.ID == action.ExecutionID && execution.Attempt > 0 && execution.Attempt < m.Attempt {
				prior = true
				break
			}
		}
		if !prior {
			continue
		}
		var receipt struct {
			ResultID   string `json:"result_id"`
			Acceptance string `json:"acceptance"`
		}
		if decode(action.Reply.Content, &receipt) == nil && receipt.ResultID == m.ResultID && receipt.Acceptance == "committed" {
			return true
		}
	}
	return false
}
