package workflow

import (
	"context"
	"errors"
	"reflect"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// A positive provider acknowledgement is evidence even when its history indexes
// lag. Merge only that acknowledgement if a caller changed the graph during I/O.
func (e *Engine) confirmActionAccepted(ctx context.Context, r *Record, accepted Action) error {
	for range 8 {
		index := -1
		for i, a := range r.Actions {
			if a.ID == accepted.ID {
				index = i
				break
			}
		}
		if index < 0 || r.Actions[index].MemberID != accepted.MemberID || !reflect.DeepEqual(r.Actions[index].Reply, accepted.Reply) {
			return task.ErrConflict
		}
		r.Actions[index].ReplyConfirmed = true
		r.Actions[index].Held = false
		r.Actions[index].Reason = ""
		if err := e.save(ctx, r); err == nil {
			return nil
		} else if !errors.Is(err, task.ErrConflict) {
			return err
		}
		current, err := e.store.Get(ctx, r.Namespace, r.ID)
		if err != nil {
			return err
		}
		*r = current
	}
	return task.ErrUnavailable
}

func (e *Engine) confirmDeliveryAccepted(ctx context.Context, r *Record, accepted Delivery) error {
	for range 8 {
		index := -1
		for i, d := range r.Deliveries {
			if d.ID == accepted.ID {
				index = i
				break
			}
		}
		recipient, found := member(*r, accepted.RecipientID)
		if index < 0 || !found || recipient.ExecutionID != accepted.RecipientExecutionID {
			return task.ErrConflict
		}
		delivery := r.Deliveries[index]
		if delivery.SupersededBy != "" || delivery.SenderID != accepted.SenderID || delivery.RecipientID != accepted.RecipientID ||
			delivery.RecipientExecutionID != accepted.RecipientExecutionID || delivery.Message != accepted.Message {
			return task.ErrConflict
		}
		r.Deliveries[index].Confirmed = true
		r.Deliveries[index].Held = false
		r.Deliveries[index].Reason = ""
		if err := e.save(ctx, r); err == nil {
			return nil
		} else if !errors.Is(err, task.ErrConflict) {
			return err
		}
		current, err := e.store.Get(ctx, r.Namespace, r.ID)
		if err != nil {
			return err
		}
		*r = current
	}
	return task.ErrUnavailable
}
