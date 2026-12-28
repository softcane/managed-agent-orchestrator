package workflow

import (
	"context"
	"errors"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func (e *Engine) replyActions(ctx context.Context, r *Record) error {
	dirty := false
	for i := range r.Actions {
		if r.StopRequested {
			return nil
		}
		a := r.Actions[i]
		if a.ReplyConfirmed || a.Retired {
			continue
		}
		m, ok := member(*r, a.MemberID)
		if !ok || m.ExecutionID == "" || m.Attempt < 1 {
			return task.ErrConflict
		}
		if a.ExecutionID != m.ExecutionID {
			dirty = holdAction(&r.Actions[i], "attempt_replaced") || dirty
			continue
		}
		if m.SessionID == "" {
			continue
		}
		if m.State == task.Closed {
			dirty = holdAction(&r.Actions[i], "session_closed_before_reply") || dirty
			continue
		}
		confirmed, err := e.runtime.HasReply(ctx, requestFor(*r, m), m.SessionID, a.Reply)
		if err != nil {
			if definitive(err) {
				dirty = holdAction(&r.Actions[i], "reply_evidence_conflict") || dirty
			}
			continue
		}
		if confirmed {
			r.Actions[i].ReplyConfirmed = true
			r.Actions[i].Held = false
			r.Actions[i].Reason = ""
			dirty = true
			continue
		}

		retrySafe := a.ReplyDispatches > 0 && a.ReplyDispatches == a.ReplyNotDispatched
		if a.ReplyAttempted && !retrySafe {
			dirty = holdAction(&r.Actions[i], "reply_outcome_unknown") || dirty
			continue
		}
		if a.Held || m.StopRequested || m.ProtocolHeld || m.State == task.Held || m.State == task.Stopping {
			continue
		}

		if e.taskTimedOut(*r) {
			return task.ErrConflict
		}
		if e.Authority == nil {
			return task.ErrUnavailable
		}
		if err := e.Authority.AttemptAllowed(ctx, r.Namespace, r.ID, m.ID, m.Attempt); err != nil {
			if errors.Is(err, task.ErrConflict) {
				continue
			}
			return err
		}

		r.Actions[i].ReplyAttempted = true

		r.Actions[i].ReplyDispatches++

		if err := e.save(ctx, r); err != nil {
			return err
		}
		dirty = false
		mutationCtx, cancel, err := e.mutationContext(ctx, *r)
		if err != nil {
			return err
		}
		err = e.runtime.SubmitReply(mutationCtx, requestFor(*r, m), m.SessionID, a.Reply)
		cancel()
		if err == nil {
			if err := e.confirmActionAccepted(ctx, r, a); err != nil {
				return err
			}
		} else if errors.Is(err, task.ErrNotDispatched) {
			// Only an affirmative adapter proof can make another dispatch safe.
			// If this save fails, the durable intent remains ambiguous.
			r.Actions[i].ReplyNotDispatched++
			if err := e.save(ctx, r); err != nil {
				return err
			}
		} else if definitive(err) {
			dirty = holdAction(&r.Actions[i], "reply_submission_unconfirmed") || dirty
		}
	}
	if dirty {
		return e.save(ctx, r)
	}
	return nil
}

func (e *Engine) deliver(ctx context.Context, r *Record) error {
	dirty := false
	for i := range r.Deliveries {
		if r.StopRequested {
			return nil
		}
		d := r.Deliveries[i]
		if DeliveryReceived(*r, d) || d.SupersededBy != "" {
			continue
		}
		m, ok := member(*r, d.RecipientID)
		if !ok || m.ExecutionID == "" || m.Attempt < 1 {
			return task.ErrConflict
		}
		if !m.permitsDelivery(d) {
			dirty = holdDelivery(&r.Deliveries[i], "recovery_data_denied") || dirty
			continue
		}
		if d.RecipientExecutionID != "" && d.RecipientExecutionID != m.ExecutionID {
			dirty = holdDelivery(&r.Deliveries[i], "recipient_attempt_replaced") || dirty
			continue
		}
		if m.SessionID == "" {
			continue
		}
		if m.State == task.Closed {
			// A caller answer can be saved while an attempt is paused. Native
			// delivery waits for replacement; no send has happened to hold.
			if !d.Attempted {
				continue
			}
			dirty = holdDelivery(&r.Deliveries[i], "recipient_closed") || dirty
			continue
		}
		confirmed, err := e.runtime.HasMessage(ctx, requestFor(*r, m), m.SessionID, d.Message)
		if err != nil {
			if definitive(err) {
				dirty = holdDelivery(&r.Deliveries[i], "message_evidence_conflict") || dirty
			}
			continue
		}
		if confirmed {
			r.Deliveries[i].Confirmed = true
			r.Deliveries[i].Held = false
			r.Deliveries[i].Reason = ""
			dirty = true
			continue
		}
		retrySafe := d.Dispatches > 0 && d.Dispatches == d.NotDispatched
		if d.Attempted && !retrySafe {
			dirty = holdDelivery(&r.Deliveries[i], "message_outcome_unknown") || dirty
			continue
		}
		if d.Held || m.StopRequested || m.State == task.Stopping || m.State == task.Held {
			continue
		}
		child, err := e.executions.Get(ctx, r.Namespace, m.ExecutionID)
		if err != nil {
			return err
		}
		if !child.RuntimeConnected || child.StopRequested {
			continue
		}

		if e.taskTimedOut(*r) {
			return task.ErrConflict
		}
		if e.Authority == nil {
			return task.ErrUnavailable
		}
		if err := e.Authority.AttemptAllowed(ctx, r.Namespace, r.ID, m.ID, m.Attempt); err != nil {
			if errors.Is(err, task.ErrConflict) {
				continue
			}
			return err
		}

		r.Deliveries[i].Attempted = true
		r.Deliveries[i].RecipientExecutionID = m.ExecutionID
		r.Deliveries[i].Dispatches++
		if err := e.save(ctx, r); err != nil {
			return err
		}
		dirty = false
		mutationCtx, cancel, err := e.mutationContext(ctx, *r)
		if err != nil {
			return err
		}
		namespace, taskID := r.Namespace, r.ID
		mutationCtx = task.WithMessageDispatchCheck(mutationCtx, func(ctx context.Context) error {
			return e.Authority.AttemptAllowed(ctx, namespace, taskID, m.ID, m.Attempt)
		})
		err = e.runtime.SendMessage(mutationCtx, requestFor(*r, m), m.SessionID, d.Message)
		cancel()
		if err == nil {
			d.RecipientExecutionID = m.ExecutionID
			if err := e.confirmDeliveryAccepted(ctx, r, d); err != nil {
				return err
			}
		} else if errors.Is(err, task.ErrNotDispatched) {
			// A failed proof save leaves the already committed intent ambiguous.
			r.Deliveries[i].NotDispatched++
			if err := e.save(ctx, r); err != nil {
				return err
			}
		} else if definitive(err) {
			dirty = holdDelivery(&r.Deliveries[i], "message_submission_unconfirmed") || dirty
		}
	}
	if dirty {
		return e.save(ctx, r)
	}
	return nil
}

func definitive(err error) bool {
	return errors.Is(err, task.ErrUnknown) || errors.Is(err, task.ErrConflict) || errors.Is(err, task.ErrInvalid)
}
func holdAction(a *Action, reason string) bool {
	changed := !a.Held || a.Reason != reason
	a.Held = true
	a.Reason = reason
	return changed
}
func holdDelivery(d *Delivery, reason string) bool {
	changed := !d.Held || d.Reason != reason
	d.Held = true
	d.Reason = reason
	return changed
}

func member(r Record, id string) (Member, bool) {
	for _, m := range r.Members {
		if m.ID == id {
			return m, true
		}
	}
	return Member{}, false
}
func memberIndex(r Record, id string) int {
	for i, m := range r.Members {
		if m.ID == id {
			return i
		}
	}
	return -1
}
func resultReference(r Record, id string) (ResultRef, bool) {
	for _, result := range r.Results {
		if result.ID == id {
			return result, true
		}
	}
	return ResultRef{}, false
}

func refreshState(r *Record) {
	if r.StopRequested || r.State == "closed" {
		return
	}
	if r.AdmissionHeld {
		r.State = "held"
		r.Reason = "workflow_state_limit_reached"
		return
	}
	for _, m := range r.Members {
		if m.State == task.Closed && m.PortableRecovery() && m.Reason != "" {
			r.State = "held"
			r.Reason = m.Reason
			return
		}
		if m.Reason == "execution_attempts_exhausted" || (m.Role == "coordinator" && m.State == task.Closed && m.Outcome == "failed") {
			r.State = "held"
			r.Reason = "execution_attempts_exhausted"
			return
		}
		if m.State == task.Held {
			r.State = "held"
			r.Reason = "member_recovery_hold"
			return
		}
	}
	for _, a := range r.Actions {
		if a.Held && !a.Retired {
			r.State = "held"
			r.Reason = a.Reason
			return
		}
	}
	for _, d := range r.Deliveries {
		if d.Held && d.SupersededBy == "" && !DeliveryReceived(*r, d) {
			r.State = "held"
			r.Reason = d.Reason
			return
		}
	}
	if r.State == "held" {
		r.State = "running"
		r.Reason = ""
	}
	if r.CompletedRevision != r.WorkRevision {
		r.State = "running"
		r.Reason = ""
		return
	}
	for _, member := range r.Members {
		if member.Role != "coordinator" && (member.Outcome == "" || member.AwaitingResponse) {
			r.State = "running"
			return
		}
	}
	for _, delivery := range r.Deliveries {
		if !DeliveryReceived(*r, delivery) && delivery.SupersededBy == "" {
			r.State = "running"
			return
		}
	}
	if len(r.Members) > 0 && !r.Members[0].AwaitingResponse && r.LatestResultID != "" {
		if latest, ok := resultReference(*r, r.LatestResultID); ok {
			r.State = "incomplete"
			if latest.Outcome == "success" {
				r.State = "completed"
			}
		}
	}
}
