package durable

import (
	"reflect"
	"slices"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// ValidateUpdateAt validates with the caller's logical clock, including workflow replay.
func ValidateUpdateAt(previous, next Task, now time.Time) error {
	if previous.ID != next.ID || previous.Namespace != next.Namespace || previous.Backend != Backend || next.Backend != Backend || !previous.CreatedAt.Equal(next.CreatedAt) || previous.Started && !next.Started || previous.DesiredState == Cancelled && next.DesiredState != Cancelled || terminalState(previous.State) && next.State != previous.State {
		return task.ErrInvalid
	}
	if previous.ContractVersion != next.ContractVersion || previous.InspectionRetention != next.InspectionRetention || previous.WorkspaceRetention && !next.WorkspaceRetention || !previous.Deadline.Equal(next.Deadline) {
		return task.ErrInvalid
	}
	if err := validateCleanupUpdate(previous, next); err != nil {
		return err
	}

	if err := validateDeadlineUpdate(previous, next, now); err != nil {
		return err
	}

	if next.DesiredState != Running && next.DesiredState != Paused && next.DesiredState != Cancelled && next.DesiredState != Expired {
		return task.ErrInvalid
	}
	if next.State != Expired && next.State != Running && next.State != Paused && next.State != Cancelled && next.State != "accepted" && next.State != "completed" && next.State != "failed" && next.State != "incomplete" && next.State != "blocked" {
		return task.ErrInvalid
	}
	if next.AppliedSequence < previous.AppliedSequence || next.AppliedSequence > int64(len(next.Commands)) {
		return task.ErrInvalid
	}
	if !preservesPrefix(previous.Restorations, next.Restorations) || !preservesPrefix(previous.Reviews, next.Reviews) || !preservesPrefix(previous.Plans, next.Plans) || !preservesPrefix(previous.Audit, next.Audit) || len(next.Commands) < len(previous.Commands) || len(next.Questions) < len(previous.Questions) || len(next.WorkItems) < len(previous.WorkItems) {
		return task.ErrInvalid
	}
	commands := make(map[string]Command, len(next.Commands))
	keys := make(map[string]struct{}, len(next.Commands))
	for i, c := range next.Commands {
		if c.Sequence != int64(i+1) || c.Receipt.ID == "" || c.Receipt.Namespace != next.Namespace || c.Receipt.TaskID != next.ID || c.Receipt.State != Saved || !validCommand(c.Input) || c.Receipt.Kind != c.Input.Kind || c.Digest == "" {
			return task.ErrInvalid
		}
		if _, ok := commands[c.Receipt.ID]; ok {
			return task.ErrInvalid
		}
		commands[c.Receipt.ID] = c
		if _, ok := keys[c.Receipt.RequestID]; ok {
			return task.ErrInvalid
		}
		keys[c.Receipt.RequestID] = struct{}{}
		if c.State != Saved && c.State != Delivered && c.State != Applied && c.State != Rejected {
			return task.ErrInvalid
		}
		terminal := c.State == Applied || c.State == Rejected
		if terminal != (c.Sequence <= next.AppliedSequence) || terminal && c.AppliedAt == nil || c.State != Saved && c.DeliveredAt == nil {
			return task.ErrInvalid
		}
		if i < len(previous.Commands) {
			p := previous.Commands[i]
			if !reflect.DeepEqual(p.Receipt, c.Receipt) || p.Input != c.Input || p.Digest != c.Digest || p.Sequence != c.Sequence || p.State != Saved && c.State == Saved || p.DeliveredAt != nil && !reflect.DeepEqual(p.DeliveredAt, c.DeliveredAt) || (p.State == Applied || p.State == Rejected) && !reflect.DeepEqual(p, c) {
				return task.ErrInvalid
			}
		}
	}
	qIDs := make(map[string]struct{}, len(next.Questions))
	for i, q := range next.Questions {
		if q.ID == "" || !validText(q.Text) {
			return task.ErrInvalid
		}
		if _, duplicate := qIDs[q.ID]; duplicate {
			return task.ErrInvalid
		}
		qIDs[q.ID] = struct{}{}
		if i < len(previous.Questions) {
			p := previous.Questions[i]
			after := q
			after.Answer = p.Answer
			after.AnsweredBy = p.AnsweredBy
			after.CommandID = p.CommandID
			if !reflect.DeepEqual(p, after) || p.CommandID != "" && !reflect.DeepEqual(p, q) {
				return task.ErrInvalid
			}
		}
		if q.CommandID != "" {
			c, found := commands[q.CommandID]
			if !found || c.State != Applied || c.Input.Kind != "answer" || c.Input.QuestionID != q.ID || c.Input.Text != q.Answer || c.Receipt.Actor != q.AnsweredBy {
				return task.ErrInvalid
			}
		} else if q.Answer != "" || q.AnsweredBy != "" {
			return task.ErrInvalid
		}
	}
	wIDs := make(map[string]struct{}, len(next.WorkItems))
	for i, w := range next.WorkItems {
		if w.ID == "" || w.Role == "" || w.ActiveAttempt != int64(len(w.Attempts)) || len(w.Attempts) == 0 {
			return task.ErrInvalid
		}
		if _, duplicate := wIDs[w.ID]; duplicate {
			return task.ErrInvalid
		}
		wIDs[w.ID] = struct{}{}
		for j, a := range w.Attempts {
			if a.Generation != int64(j+1) || a.ExecutionID == "" || j < len(w.Attempts)-1 && !a.Revoked {
				return task.ErrInvalid
			}
		}
		if i < len(previous.WorkItems) {
			p := previous.WorkItems[i]
			if p.ID != w.ID || p.Role != w.Role || len(w.Attempts) < len(p.Attempts) {
				return task.ErrInvalid
			}
			for j, a := range p.Attempts {
				n := w.Attempts[j]
				if a.Generation != n.Generation || a.ExecutionID != n.ExecutionID || !a.CreatedAt.Equal(n.CreatedAt) || a.Revoked && !n.Revoked {
					return task.ErrInvalid
				}
			}
		}
	}
	pIDs := make(map[string]struct{}, len(next.Plans))
	for i, p := range next.Plans {
		if p.ID == "" || p.Revision != int64(i+1) || !validText(p.Text) {
			return task.ErrInvalid
		}
		if _, duplicate := pIDs[p.ID]; duplicate {
			return task.ErrInvalid
		}
		pIDs[p.ID] = struct{}{}
	}
	reviewIDs := make(map[string]struct{}, len(next.Reviews))
	for i, review := range next.Reviews {
		if !validID(review.ID) || !validID(review.ResultID) || !validID(review.RequestDigest) || review.MemberID == review.AuthorMemberID || review.Attempt < 1 ||
			i >= len(previous.Reviews) && !activeAttemptAt(next, review.MemberID, review.Attempt, now) {
			return task.ErrInvalid
		}
		if _, duplicate := reviewIDs[review.ID]; duplicate {
			return task.ErrInvalid
		}
		reviewIDs[review.ID] = struct{}{}
	}

	restorationIDs := make(map[string]struct{}, len(next.Restorations))
	for i, restoration := range next.Restorations {
		if !validID(restoration.ID) || !validID(restoration.WorkspaceID) ||
			restoration.StorageID != "" && !validID(restoration.StorageID) ||
			i >= len(previous.Restorations) && !activeAttemptAt(next, restoration.MemberID, restoration.Attempt, now) {
			return task.ErrInvalid
		}
		if _, duplicate := restorationIDs[restoration.ID]; duplicate {
			return task.ErrInvalid
		}
		restorationIDs[restoration.ID] = struct{}{}
	}
	return nil
}

// The Temporal state owner evaluates this guard before committing an update. After expiry,
// cleanup may revoke attempts, record delivery acknowledgements and expire the task.
func validateDeadlineUpdate(previous, next Task, now time.Time) error {
	expiring := next.State == Expired && next.DesiredState == Expired
	if (next.State == Expired || next.DesiredState == Expired) && !expiring {
		return task.ErrInvalid
	}
	if !previous.DeadlineReached(now) {
		if expiring {
			return task.ErrConflict
		}
		return nil
	}
	if len(next.Commands) < len(previous.Commands) ||
		!expiring && !admitsCleanup(previous, next) && !appliesCleanup(previous, next) && (next.DesiredState != previous.DesiredState ||
			next.State != previous.State && !allowsCleanupState(previous, next.State)) ||
		len(next.Commands) != len(previous.Commands) && !admitsCleanup(previous, next) || len(next.WorkItems) != len(previous.WorkItems) ||
		len(next.Plans) != len(previous.Plans) || len(next.Reviews) != len(previous.Reviews) ||
		len(next.Restorations) != len(previous.Restorations) || !slices.EqualFunc(previous.Questions, next.Questions, func(a, b Question) bool { return reflect.DeepEqual(a, b) }) {
		return task.ErrConflict
	}
	for i, command := range next.Commands[:len(previous.Commands)] {
		if command.Input.Kind == "cleanup" && (expiring || appliesCleanup(previous, next)) {
			continue
		}
		if command.State == Applied && previous.Commands[i].State != Applied &&
			(previous.DesiredState != Cancelled || command.Input.Kind != "cancel" && command.Input.Kind != "pause") {
			return task.ErrConflict
		}
		if expiring && command.State != Applied && command.State != Rejected {
			return task.ErrInvalid
		}
	}
	for i, work := range next.WorkItems {
		if len(work.Attempts) != len(previous.WorkItems[i].Attempts) {
			return task.ErrConflict
		}
	}
	return nil
}

func validateCleanupUpdate(previous, next Task) error {
	if !next.CleanupRequested {
		if previous.CleanupRequested || slices.ContainsFunc(next.Commands, func(c Command) bool { return c.Input.Kind == "cleanup" }) {
			return task.ErrInvalid
		}
		return nil
	}
	if !next.RetainsInspection() || len(next.Commands) == 0 {
		return task.ErrInvalid
	}
	cleanup := next.Commands[len(next.Commands)-1]
	if cleanup.Input.Kind != "cleanup" || cleanup.State == Rejected {
		return task.ErrInvalid
	}
	if !previous.CleanupRequested {
		wantDesired := previous.DesiredState
		if !terminalState(previous.State) {
			wantDesired = Cancelled
		}
		if !admitsCleanup(previous, next) || next.State != previous.State || next.DesiredState != wantDesired {
			return task.ErrInvalid
		}
	} else if len(next.Commands) != len(previous.Commands) {
		return task.ErrConflict
	}
	if len(next.WorkItems) != len(previous.WorkItems) || len(next.Plans) != len(previous.Plans) ||
		len(next.Reviews) != len(previous.Reviews) || len(next.Restorations) != len(previous.Restorations) ||
		!slices.EqualFunc(previous.Questions, next.Questions, func(a, b Question) bool { return reflect.DeepEqual(a, b) }) {
		return task.ErrConflict
	}
	for i, work := range next.WorkItems {
		if len(work.Attempts) != len(previous.WorkItems[i].Attempts) {
			return task.ErrConflict
		}
	}
	for _, command := range next.Commands[:len(next.Commands)-1] {
		if command.State != Applied && command.State != Rejected {
			return task.ErrInvalid
		}
	}
	if appliesCleanup(previous, next) {
		wantState, wantDesired := previous.State, previous.DesiredState
		if !terminalState(wantState) {
			wantState, wantDesired = Cancelled, Cancelled
		}
		if next.State != wantState || next.DesiredState != wantDesired {
			return task.ErrConflict
		}
	} else if previous.CleanupRequested && previous.DesiredState != next.DesiredState && next.DesiredState != Expired {
		return task.ErrConflict
	}
	return nil
}

func admitsCleanup(previous, next Task) bool {
	return !previous.CleanupRequested && next.CleanupRequested &&
		len(next.Commands) == len(previous.Commands)+1 &&
		next.Commands[len(next.Commands)-1].Input.Kind == "cleanup" &&
		next.Commands[len(next.Commands)-1].State == Saved
}

func appliesCleanup(previous, next Task) bool {
	if !previous.CleanupRequested || len(previous.Commands) == 0 || len(next.Commands) != len(previous.Commands) {
		return false
	}
	last := len(next.Commands) - 1
	return next.Commands[last].Input.Kind == "cleanup" && next.Commands[last].State == Applied &&
		previous.Commands[last].State != Applied
}

// A pre-expiry completion or cancellation can finish cleanup after the
// deadline. The caller may acknowledge the observed outcome without admitting work.
func allowsCleanupState(previous Task, state string) bool {
	if previous.DesiredState == Cancelled {
		return state == Paused || state == "blocked" || state == Cancelled
	}
	return state == "completed" || state == "failed" || state == "incomplete"
}

func preservesPrefix[T any](before, after []T) bool {
	return len(after) >= len(before) && slices.EqualFunc(before, after[:len(before)], func(a, b T) bool { return reflect.DeepEqual(a, b) })
}
