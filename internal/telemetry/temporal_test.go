package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"go.temporal.io/sdk/log"
)

func TestTemporalLoggerEmitsSafeDiagnostics(t *testing.T) {
	t.Parallel()
	const (
		credential = "sk-test-FIXTURE_SECRET"
		prompt     = "sensitive task instructions"
		url        = "https://provider.example/secret-work-id"
		runID      = "5a6abf82-fec7-417a-9f4a-0d3e6928bb51"
	)
	workflowID := "mao-" + strings.Repeat("b", 64)
	var output bytes.Buffer
	logger := TemporalLogger(slog.New(slog.NewJSONHandler(&output, nil)), "default", "mao-research", "mao-research-activities")
	logger = log.With(logger, "Namespace", "default", "TaskQueue", "mao-research-activities",
		"WorkflowID", workflowID, "Credential", credential)
	logger.Error("Activity panic.", "RunID", runID, "ActivityID", "12", "Attempt", int32(2),
		"Error", errors.New(credential), "StackTrace", prompt, "LinkURL", url)
	logger.Warn("unexpected error: "+url, "RunID", credential, "TaskQueue", prompt, "ActivityID", url)
	logger.Info(prompt, "Error", credential)
	logger.Debug(url, "Error", credential)

	var events []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(output.String()), "\n") {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	if len(events) != 2 {
		t.Fatalf("got %d diagnostics, want 2", len(events))
	}
	if events[0]["msg"] != "temporal_activity_panic" || events[0]["temporal_run_id"] != runID ||
		events[0]["temporal_execution_id"] != workflowID || events[0]["temporal_task_queue"] != "mao-research-activities" ||
		events[0]["temporal_activity_id"] != "12" || events[0]["attempt"] != float64(2) ||
		events[1]["msg"] != "temporal_sdk_diagnostic" {
		t.Fatalf("missing safe Temporal correlation: %v", events)
	}
	for _, secret := range []string{credential, prompt, url} {
		if strings.Contains(output.String(), secret) {
			t.Fatal("SDK diagnostics exposed a synthetic secret")
		}
	}
}
