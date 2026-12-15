package task

import (
	"context"
	"errors"
	"fmt"
)

// ErrNotDispatched proves an adapter failed before calling the provider's
// mutation endpoint. Network or response errors after dispatch never carry it.
var ErrNotDispatched = errors.New("provider mutation not dispatched")

// ReplyNotDispatched wraps a preparation failure for a deadline-contract reply.
func ReplyNotDispatched(err error) error {
	return MutationNotDispatched(err)
}

// MutationNotDispatched marks a failure that occurred before the mutation endpoint was called.
func MutationNotDispatched(err error) error {
	if err == nil {
		return err
	}
	return fmt.Errorf("%w: %w", ErrNotDispatched, err)
}

type messageDispatchCheckKey struct{}

// WithMessageDispatchCheck installs the current attempt's authorization check.
func WithMessageDispatchCheck(ctx context.Context, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, messageDispatchCheckKey{}, check)
}

// CheckMessageDispatch checks cancellation and authority immediately before a message POST.
func CheckMessageDispatch(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if check, ok := ctx.Value(messageDispatchCheckKey{}).(func(context.Context) error); ok {
		if err := check(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// RetiredExternalTool identifies historical orchestration tools unavailable to deadline-contract tasks.
func RetiredExternalTool(name string) bool {
	return name == "workflow_action" || name == "workflow_actions"
}
