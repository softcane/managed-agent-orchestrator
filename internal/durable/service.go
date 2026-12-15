package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Service validates intent and evidence; it does not schedule execution.
type Service struct{ store Store }

// NewService binds the durable domain to persistent storage.
func NewService(store Store) (*Service, error) {
	if store == nil {
		return nil, task.ErrInvalid
	}
	return &Service{store: store}, nil
}

// Get returns the current task projection, including unapplied commands.
func (s *Service) Get(ctx context.Context, namespace, id string) (Task, error) {
	return s.store.Get(ctx, namespace, id)
}

// Command saves validated intent and returns the original immutable receipt.
func (s *Service) Command(ctx context.Context, namespace, id, actor, requestID string, input CommandInput) (Receipt, bool, error) {
	if strings.HasPrefix(requestID, "system/") {
		return Receipt{}, false, task.ErrInvalid
	}
	if !validActor(actor) || !validID(requestID) || !validCommand(input) {
		return Receipt{}, false, task.ErrInvalid
	}
	digest := hash(struct {
		Actor string
		Input CommandInput
	}{actor, input})
	var receipt Receipt
	created := false
	err := s.change(ctx, namespace, id, func(t *Task) error {
		created = false
		for _, c := range t.Commands {
			if c.Receipt.RequestID == requestID {
				if c.Digest != digest {
					return task.ErrConflict
				}
				receipt = c.Receipt
				return errUnchanged
			}
		}
		if input.Kind == "cleanup" {
			if !t.RetainsInspection() || t.CleanupRequested {
				return task.ErrConflict
			}
		} else if t.CleanupRequested || t.DesiredState == Cancelled || terminalState(t.State) || t.DeadlineReached(time.Now()) {
			return task.ErrConflict
		}

		if input.Kind == "answer" {
			found := false
			for _, q := range t.Questions {
				if q.ID == input.QuestionID && q.CommandID == "" {
					found = true
				}
			}
			if !found {
				return task.ErrConflict
			}
		}
		now := time.Now().UTC()
		receipt = Receipt{ID: "command-" + hash([]string{namespace, id, requestID})[:32], TaskID: id, Namespace: namespace, RequestID: requestID, Kind: input.Kind, Actor: actor, State: Saved, CreatedAt: now}
		c := Command{Receipt: receipt, Input: input, Digest: digest, Sequence: int64(len(t.Commands) + 1), State: Saved}
		if input.Kind == "cleanup" {
			t.CleanupRequested = true
			if !terminalState(t.State) {
				t.DesiredState = Cancelled
			}
			rejectPendingCommands(t, now, "cleanup_requested")
		}
		t.Commands = append(t.Commands, c)
		t.Audit = append(t.Audit, Audit{ID: c.Receipt.ID + "/saved", Actor: actor, Kind: input.Kind + "/saved", At: now})
		if input.Kind == "pause" {
			t.DesiredState = Paused
		}
		if input.Kind == "cancel" {
			t.DesiredState = Cancelled
		}
		created = true
		return nil
	})
	return receipt, created, err
}

// ApplyCommand commits a correlated effect once, in admission order. Pause/cancel
// may be applied only after their cleanup projection has been observed.
func (s *Service) ApplyCommand(ctx context.Context, namespace, id, commandID string) error {
	return s.change(ctx, namespace, id, func(t *Task) error {
		for i := range t.Commands {
			c := &t.Commands[i]
			if c.Receipt.ID != commandID {
				continue
			}
			if c.State == Applied || c.State == Rejected {
				return errUnchanged
			}
			if c.Input.Kind != "cleanup" && (t.CleanupRequested || t.DeadlineReached(time.Now()) && t.DesiredState != Cancelled) {
				return task.ErrConflict
			}
			if c.Sequence != t.AppliedSequence+1 {
				return task.ErrConflict
			}
			rejected := false
			switch c.Input.Kind {
			case "cleanup":
				if !t.RetainsInspection() || !t.CleanupRequested {
					return task.ErrConflict
				}
				if !terminalState(t.State) {
					t.State = Cancelled
					t.DesiredState = Cancelled
				}
			case "pause":
				if t.State != Paused && t.State != Cancelled {
					return task.ErrConflict
				}
				if t.DesiredState != Cancelled {
					t.DesiredState = Paused
				}
			case "cancel":
				if t.State != Cancelled {
					return task.ErrConflict
				}
			case "resume":
				if t.DesiredState == Cancelled {
					rejected = true
				} else if !pendingRevocation(t.Commands[i+1:]) {
					t.DesiredState = Running
				}
			case "answer":
				if t.DesiredState == Cancelled {
					rejected = true
					break
				}
				found := false
				for j := range t.Questions {
					q := &t.Questions[j]
					if q.ID != c.Input.QuestionID {
						continue
					}
					found = true
					if q.CommandID != "" {
						rejected = true
					} else {
						q.Answer = c.Input.Text
						q.AnsweredBy = c.Receipt.Actor
						q.CommandID = c.Receipt.ID
					}
				}
				if !found {
					rejected = true
				}
			default:
				return task.ErrInvalid
			}
			now := time.Now().UTC()
			c.AppliedAt = &now
			c.State = Applied
			if c.DeliveredAt == nil {
				c.DeliveredAt = &now
			}
			if rejected {
				c.State = Rejected
				c.Reason = "command_superseded"
			}
			t.AppliedSequence = c.Sequence
			t.Audit = append(t.Audit, Audit{ID: c.Receipt.ID + "/" + c.State, Actor: c.Receipt.Actor, Kind: c.Input.Kind + "/" + c.State, At: now})
			return nil
		}
		return task.ErrNotFound
	})
}

// SetState records observed execution state; it never grants permission to mutate.
func (s *Service) SetState(ctx context.Context, namespace, id, state string) error {
	if state != Running && state != Paused && state != Cancelled && state != "completed" && state != "failed" && state != "incomplete" && state != "blocked" {
		return task.ErrInvalid
	}
	return s.change(ctx, namespace, id, func(t *Task) error {
		if t.State == state {
			return errUnchanged
		}
		if terminalState(t.State) {
			return task.ErrConflict
		}
		if t.CleanupRequested && !terminalState(state) ||
			t.DeadlineReached(time.Now()) && !allowsCleanupState(*t, state) ||
			state == Running && t.DesiredState != Running {
			return task.ErrConflict
		}
		if state != Cancelled && terminalState(state) && t.DesiredState == Cancelled {
			return task.ErrConflict
		}
		if state != Cancelled && terminalState(state) {
			now := time.Now().UTC()
			for i := range t.Commands {
				command := &t.Commands[i]
				if command.State == Applied || command.State == Rejected || command.Input.Kind == "cleanup" {
					continue
				}
				if command.Input.Kind == "cancel" {
					return task.ErrConflict
				}
				command.State = Rejected
				command.Reason = "task_terminal"
				command.AppliedAt = &now
				if command.DeliveredAt == nil {
					command.DeliveredAt = &now
				}
				t.AppliedSequence = command.Sequence
				t.Audit = append(t.Audit, Audit{ID: command.Receipt.ID + "/rejected", Actor: command.Receipt.Actor, Kind: command.Input.Kind + "/rejected", At: now})
			}
		}
		t.State = state
		return nil
	})
}

// RegisterWork saves logical identity and a monotonically fenced execution attempt.
// Replacing an active attempt requires RevokeWork before registration.
func (s *Service) RegisterWork(ctx context.Context, namespace, id, memberID, role, executionID string, generation int64) error {
	if !validID(memberID) || !validID(role) || !validID(executionID) || generation < 1 {
		return task.ErrInvalid
	}
	return s.change(ctx, namespace, id, func(t *Task) error {
		if !t.AllowsNewWork(time.Now()) {
			return task.ErrConflict
		}
		for i := range t.WorkItems {
			w := &t.WorkItems[i]
			if w.ID != memberID {
				continue
			}
			if w.Role != role {
				return task.ErrConflict
			}
			for _, a := range w.Attempts {
				if a.Generation == generation {
					if a.ExecutionID != executionID || a.Revoked {
						return task.ErrConflict
					}
					return errUnchanged
				}
			}
			if generation != w.ActiveAttempt+1 || len(w.Attempts) == 0 || !w.Attempts[len(w.Attempts)-1].Revoked {
				return task.ErrConflict
			}
			w.ActiveAttempt = generation
			w.Attempts = append(w.Attempts, Attempt{Generation: generation, ExecutionID: executionID, CreatedAt: time.Now().UTC()})
			return nil
		}
		if generation != 1 {
			return task.ErrConflict
		}
		t.WorkItems = append(t.WorkItems, WorkItem{ID: memberID, Role: role, ActiveAttempt: generation, Attempts: []Attempt{{Generation: generation, ExecutionID: executionID, CreatedAt: time.Now().UTC()}}})
		return nil
	})
}

// RevokeWork permanently removes publication permission from one attempt.
func (s *Service) RevokeWork(ctx context.Context, namespace, id, memberID string, generation int64) error {
	return s.change(ctx, namespace, id, func(t *Task) error {
		for i := range t.WorkItems {
			w := &t.WorkItems[i]
			if w.ID != memberID {
				continue
			}
			for j := range w.Attempts {
				a := &w.Attempts[j]
				if a.Generation == generation {
					if a.Revoked {
						return errUnchanged
					}
					a.Revoked = true
					return nil
				}
			}
		}
		return task.ErrNotFound
	})
}

// AttemptAllowed checks the current attempt and immediate task revocation guard.
func (s *Service) AttemptAllowed(ctx context.Context, namespace, id, memberID string, generation int64) error {
	t, err := s.store.Get(ctx, namespace, id)
	if err != nil {
		return err
	}
	return attemptAllowed(t, memberID, generation)
}

// SavePlan appends a coordinator-authored revision without erasing prior objections.
func (s *Service) SavePlan(ctx context.Context, namespace, id, memberID string, generation int64, plan Plan) (Plan, error) {
	if !validID(plan.ID) || !validText(plan.Text) {
		return Plan{}, task.ErrInvalid
	}
	var saved Plan
	err := s.change(ctx, namespace, id, func(t *Task) error {
		if err := attemptAllowed(*t, memberID, generation); err != nil {
			return err
		}
		coordinator := false
		for _, w := range t.WorkItems {
			if w.ID == memberID && w.Role == "coordinator" {
				coordinator = true
			}
		}
		if !coordinator {
			return task.ErrInvalid
		}
		for _, p := range t.Plans {
			if p.ID == plan.ID {
				if p.Text != plan.Text || hash(p.WorkItemIDs) != hash(plan.WorkItemIDs) || hash(p.Objections) != hash(plan.Objections) || hash(p.Abandoned) != hash(plan.Abandoned) {
					return task.ErrConflict
				}
				saved = p
				return errUnchanged
			}
		}
		plan.Revision = int64(len(t.Plans) + 1)
		plan.MemberID = memberID
		plan.Attempt = generation
		plan.CreatedAt = time.Now().UTC()
		t.Plans = append(t.Plans, plan)
		saved = plan
		return nil
	})
	return saved, err
}

// Ask saves one immutable question under the active attempt's authority.
func (s *Service) Ask(ctx context.Context, namespace, id, memberID string, generation int64, q Question) (Question, error) {
	if !validID(q.ID) || !validText(q.Text) || q.Answer != "" || q.CommandID != "" || q.AnsweredBy != "" {
		return Question{}, task.ErrInvalid
	}
	var saved Question
	err := s.change(ctx, namespace, id, func(t *Task) error {
		if err := attemptAllowed(*t, memberID, generation); err != nil {
			return err
		}
		for _, previous := range t.Questions {
			if previous.ID == q.ID {
				if previous.Text != q.Text || previous.MemberID != memberID || hash(previous.WorkItemIDs) != hash(q.WorkItemIDs) {
					return task.ErrConflict
				}
				saved = previous
				return errUnchanged
			}
		}
		for _, workID := range q.WorkItemIDs {
			found := false
			for _, w := range t.WorkItems {
				if w.ID == workID {
					found = true
				}
			}
			if !found {
				return task.ErrInvalid
			}
		}
		q.MemberID = memberID
		q.Attempt = generation
		q.CreatedAt = time.Now().UTC()
		t.Questions = append(t.Questions, q)
		saved = q
		return nil
	})
	return saved, err
}

func attemptAllowed(t Task, memberID string, generation int64) error {
	if activeAttemptAt(t, memberID, generation, time.Now()) {
		return nil
	}
	return task.ErrConflict
}

func activeAttemptAt(t Task, memberID string, generation int64, now time.Time) bool {
	if !t.AllowsNewWork(now) {
		return false
	}
	for _, w := range t.WorkItems {
		if w.ID == memberID && w.ActiveAttempt == generation {
			return slices.ContainsFunc(w.Attempts, func(a Attempt) bool {
				return a.Generation == generation && !a.Revoked
			})
		}
	}
	return false
}

var errUnchanged = errors.New("unchanged")

func (s *Service) change(ctx context.Context, namespace, id string, fn func(*Task) error) error {
	for range 16 {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := s.store.Get(ctx, namespace, id)
		if err != nil {
			return err
		}
		err = fn(&current)
		if errors.Is(err, errUnchanged) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err = s.store.Save(ctx, current, current.Revision); !errors.Is(err, task.ErrConflict) {
			return err
		}
	}
	return task.ErrUnavailable
}

func validCommand(input CommandInput) bool {
	switch input.Kind {
	case "pause", "resume", "cancel", "cleanup":
		return input.QuestionID == "" && input.Text == ""
	case "answer":
		return validID(input.QuestionID) && validText(input.Text)
	default:
		return false
	}
}
func validID(value string) bool {
	if len(value) < 1 || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if r < 33 || r > 126 {
			return false
		}
	}
	return true
}
func validText(value string) bool {
	return strings.TrimSpace(value) != "" && len(value) <= task.MaxTextBytes && utf8.ValidString(value)
}
func hash(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// SaveReview records a separately assigned review of an exact candidate. The
// caller must verify checkout and Git evidence for the saved result.
func (s *Service) SaveReview(ctx context.Context, namespace, id, memberID string, generation int64, review Review) (Review, error) {
	if !validID(review.ID) || !validID(review.ResultID) || !validID(review.RequestDigest) {
		return Review{}, task.ErrInvalid
	}
	var saved Review
	err := s.change(ctx, namespace, id, func(t *Task) error {
		if err := attemptAllowed(*t, memberID, generation); err != nil {
			return err
		}
		if review.AuthorMemberID == memberID || !slices.ContainsFunc(t.WorkItems, func(w WorkItem) bool {
			return w.ID == review.AuthorMemberID
		}) {
			return task.ErrConflict
		}
		for _, prior := range t.Reviews {
			if prior.ID == review.ID {
				if prior.MemberID != memberID || prior.ResultID != review.ResultID || prior.AuthorMemberID != review.AuthorMemberID || prior.Attempt != generation || prior.RequestDigest != review.RequestDigest {
					return task.ErrConflict
				}
				saved = prior
				return errUnchanged
			}
		}
		review.TestReportSource = ""
		if review.TestReport != "" {
			review.TestReportSource = "agent_reported"
		}
		review.MemberID = memberID
		review.Attempt = generation
		review.CreatedAt = time.Now().UTC()
		t.Reviews = append(t.Reviews, review)
		saved = review
		return nil
	})
	return saved, err
}

// A resume acknowledgement must not open a mutation window past a newer saved pause.
func pendingRevocation(commands []Command) bool {
	for _, command := range commands {
		if (command.Input.Kind == "pause" || command.Input.Kind == "cancel") && command.State != Applied && command.State != Rejected {
			return true
		}
	}
	return false
}

func terminalState(state string) bool {
	return state == Expired || state == Cancelled || state == "completed" || state == "failed" || state == "incomplete"
}

func validActor(actor string) bool { return len(actor) <= 256 && validText(actor) }

// SaveRestoration binds initialized compute to its owned Pod and storage before
// releasing the connector. Storage is empty for an ephemeral workspace.
func (s *Service) SaveRestoration(ctx context.Context, namespace, id, memberID string, generation int64, workspaceID, storageID string) (Restoration, error) {
	if !validID(workspaceID) || (storageID != "" && !validID(storageID)) {
		return Restoration{}, task.ErrInvalid
	}
	identity := "restore-" + hash([]any{namespace, id, memberID, generation, workspaceID})[:32]
	var saved Restoration
	err := s.change(ctx, namespace, id, func(t *Task) error {
		if err := attemptAllowed(*t, memberID, generation); err != nil {
			return err
		}
		for _, prior := range t.Restorations {
			if prior.ID == identity {
				if prior.StorageID != storageID {
					return task.ErrConflict
				}
				saved = prior
				return errUnchanged
			}
		}
		saved = Restoration{ID: identity, MemberID: memberID, Attempt: generation, WorkspaceID: workspaceID, StorageID: storageID, CreatedAt: time.Now().UTC()}
		t.Restorations = append(t.Restorations, saved)
		return nil
	})
	return saved, err
}

// SystemExpire fences execution and rejects outstanding commands. Cleanup owns
// separate execution records and can continue after the task expires.
func (s *Service) SystemExpire(ctx context.Context, namespace, id string) error {
	return s.change(ctx, namespace, id, func(t *Task) error {
		if terminalState(t.State) || t.DesiredState == Cancelled {
			return errUnchanged
		}
		now := time.Now().UTC()
		if !t.DeadlineReached(now) {
			return task.ErrConflict
		}
		t.State = Expired
		t.DesiredState = Expired
		rejectPendingCommands(t, now, "deadline_reached")
		t.Audit = append(t.Audit, Audit{ID: t.ID + "/expired", Actor: "system/deadline", Kind: "task/expired", At: now})
		return nil
	})
}

func rejectPendingCommands(t *Task, now time.Time, reason string) {
	for i := range t.Commands {
		command := &t.Commands[i]
		if command.State == Applied || command.State == Rejected || command.Input.Kind == "cleanup" {
			continue
		}
		command.State = Rejected
		command.Reason = reason
		command.AppliedAt = &now
		if command.DeliveredAt == nil {
			command.DeliveredAt = &now
		}
		t.AppliedSequence = command.Sequence
		t.Audit = append(t.Audit, Audit{ID: command.Receipt.ID + "/rejected", Actor: command.Receipt.Actor, Kind: command.Input.Kind + "/rejected", At: now})
	}
}

// RejectCommand records a permanent safe rejection in the same ordered inbox,
// allowing subsequent cancellation or resume commands to continue.
func (s *Service) RejectCommand(ctx context.Context, namespace, id, commandID, reason string) error {
	if reason != "message_capacity_exceeded" && reason != "pause_superseded" {
		return task.ErrInvalid
	}
	return s.change(ctx, namespace, id, func(t *Task) error {
		for i := range t.Commands {
			c := &t.Commands[i]
			if c.Receipt.ID != commandID {
				continue
			}
			if c.State == Applied || c.State == Rejected {
				return errUnchanged
			}
			if c.Sequence != t.AppliedSequence+1 {
				return task.ErrConflict
			}
			switch reason {
			case "message_capacity_exceeded":
				if c.Input.Kind != "answer" {
					return task.ErrInvalid
				}
			case "pause_superseded":
				if c.Input.Kind != "pause" || !slices.ContainsFunc(t.Commands[i+1:], func(newer Command) bool {
					return newer.State != Rejected && (newer.Input.Kind == "resume" || newer.Input.Kind == "cancel")
				}) {
					return task.ErrConflict
				}
			}
			now := time.Now().UTC()
			c.State = Rejected
			c.Reason = reason
			c.AppliedAt = &now
			if c.DeliveredAt == nil {
				c.DeliveredAt = &now
			}
			t.AppliedSequence = c.Sequence
			t.Audit = append(t.Audit, Audit{ID: c.Receipt.ID + "/rejected", Actor: c.Receipt.Actor, Kind: c.Input.Kind + "/rejected", At: now})
			return nil
		}
		return task.ErrNotFound
	})
}
