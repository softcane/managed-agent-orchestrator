package temporalexec

import (
	"context"
	"errors"
	"log/slog"

	"github.com/softcane/managed-agent-orchestrator/internal/telemetry"
	"go.temporal.io/sdk/temporal"
)

func (a *Activities) logEvent(ctx context.Context, input TaskInput, level slog.Level, event string, fields ...slog.Attr) {
	if a.Logger == nil {
		return
	}
	attrs := telemetry.TaskAttrs(input.Namespace, input.TaskID)
	attrs = append(attrs, telemetry.ActivityRunAttrs(ctx)...)
	a.Logger.LogAttrs(ctx, level, event, append(attrs, fields...)...)
}

func (a *Activities) logFailure(ctx context.Context, input TaskInput, operation string, err error, fields ...slog.Attr) {
	if a.Logger == nil || err == nil || errors.Is(err, context.Canceled) {
		return
	}
	reason := "unavailable"
	var applicationError *temporal.ApplicationError
	if errors.As(err, &applicationError) {
		switch applicationError.Type() {
		case "invalid", "unresolved":
			reason = applicationError.Type()
		}
	}
	fields = append(fields, slog.String("operation", operation), slog.String("reason", reason))
	a.logEvent(ctx, input, slog.LevelWarn, "activity_failed", fields...)
}

func observeTaskResult[T any](a *Activities, operation string, fn func(context.Context, TaskInput) (T, error)) func(context.Context, TaskInput) (T, error) {
	if a.Logger == nil {
		return fn
	}
	return func(ctx context.Context, input TaskInput) (T, error) {
		result, err := fn(ctx, input)
		a.logFailure(ctx, input, operation, err)
		return result, err
	}
}

func (a *Activities) observeTask(operation string, fn func(context.Context, TaskInput) error) func(context.Context, TaskInput) error {
	if a.Logger == nil {
		return fn
	}
	return func(ctx context.Context, input TaskInput) error {
		err := fn(ctx, input)
		a.logFailure(ctx, input, operation, err)
		return err
	}
}

func (a *Activities) observeMember(operation string, fn func(context.Context, MemberInput) error) func(context.Context, MemberInput) error {
	if a.Logger == nil {
		return fn
	}
	return func(ctx context.Context, input MemberInput) error {
		err := fn(ctx, input)
		if err != nil {
			a.logFailure(ctx, input.Task, operation, err, telemetry.AssignmentAttrs(input.MemberID, input.ExecutionID)...)
		}
		return err
	}
}
