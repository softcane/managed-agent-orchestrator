package telemetry

import (
	"context"
	"log/slog"

	"go.temporal.io/sdk/log"
)

// TemporalLogger bridges selected SDK diagnostics to JSON logging. SDK
// messages and attribute values may contain errors, URLs, or task payloads.
func TemporalLogger(logger *slog.Logger, temporalNamespace, controlQueue, activityQueue string) log.Logger {
	return temporalLogger{
		logger: logger, namespace: temporalNamespace,
		controlQueue: controlQueue, activityQueue: activityQueue,
	}
}

type temporalLogger struct {
	logger        *slog.Logger
	namespace     string
	controlQueue  string
	activityQueue string
}

func (l temporalLogger) With(keyvals ...any) log.Logger {
	attrs := l.fields(keyvals)
	args := make([]any, len(attrs))
	for i, attr := range attrs {
		args[i] = attr
	}
	l.logger = l.logger.With(args...)
	return l
}

func (l temporalLogger) Debug(string, ...any) {}

func (l temporalLogger) Info(msg string, keyvals ...any) {
	l.write(slog.LevelInfo, msg, keyvals)
}

func (l temporalLogger) Warn(msg string, keyvals ...any) {
	l.write(slog.LevelWarn, msg, keyvals)
}

func (l temporalLogger) Error(msg string, keyvals ...any) {
	l.write(slog.LevelError, msg, keyvals)
}

func (l temporalLogger) write(level slog.Level, msg string, keyvals []any) {
	var event string
	switch msg {
	case "Started Worker":
		event = "temporal_worker_started"
	case "Stopped Worker":
		event = "temporal_worker_stopped"
	case "Worker received non-retriable error. Shutting down.":
		event = "temporal_worker_fatal"
	case "Failed to poll for task.":
		event = "temporal_poll_failed"
	case "Workflow panic":
		event = "temporal_workflow_panic"
	case "Activity panic.":
		event = "temporal_activity_panic"
	case "Task processing failed with client side error", "Task processing failed with error":
		event = "temporal_task_processing_failed"
	case "Activity complete after timeout.":
		event = "temporal_activity_timeout"
	case "Worker graceful stop timed out.":
		event = "temporal_worker_stop_timeout"
	case "ShutdownWorker rpc errored during worker shutdown.":
		event = "temporal_worker_stop_rpc_failed"
	default:
		if level < slog.LevelWarn {
			return
		}
		event = "temporal_sdk_diagnostic"
	}
	l.logger.LogAttrs(context.Background(), level, event, l.fields(keyvals)...)
}

func (l temporalLogger) fields(keyvals []any) []slog.Attr {
	var attrs []slog.Attr
	for i := 0; i+1 < len(keyvals); i += 2 {
		key, ok := keyvals[i].(string)
		if !ok {
			continue
		}
		value, _ := keyvals[i+1].(string)
		switch key {
		case "Namespace":
			if value != "" && value == l.namespace {
				attrs = append(attrs, slog.String("temporal_namespace", value))
			}
		case "TaskQueue":
			if value != "" && (value == l.controlQueue || value == l.activityQueue) {
				attrs = append(attrs, slog.String("temporal_task_queue", value))
			}
		case "WorkflowID":
			attrs = append(attrs, RunAttrs(value, "", "", 0)...)
		case "RunID":
			attrs = append(attrs, RunAttrs("", value, "", 0)...)
		case "ActivityID":
			attrs = append(attrs, RunAttrs("", "", value, 0)...)
		case "Attempt":
			if attempt, ok := keyvals[i+1].(int32); ok {
				attrs = append(attrs, RunAttrs("", "", "", attempt)...)
			}
		}
	}
	return attrs
}
