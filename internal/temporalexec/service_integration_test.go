//go:build integration

package temporalexec

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestTemporalService kills the actual worker process after a completed episode,
// restarts it, follows Continue-As-New, and replays every recorded server history.
// Provider operations are simulators; Temporal is a real disposable service.
func TestTemporalService(t *testing.T) {
	endpoint := os.Getenv("TEMPORAL_ADDRESS")
	if endpoint == "" {
		t.Skip("TEMPORAL_ADDRESS not configured")
	}
	if os.Getenv("MAO_TEMPORAL_TEST_HELPER") == "1" {
		runServiceHelper(t, endpoint)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: endpoint})
	if err != nil {
		t.Fatal("connect disposable Temporal:", err)
	}
	defer c.Close()
	queue := fmt.Sprintf("mao-test-%d", time.Now().UnixNano())
	start := func(build string) *exec.Cmd {
		command := exec.Command(os.Args[0], "-test.run=^TestTemporalService$", "-test.timeout=80s")
		command.Env = append(os.Environ(), "MAO_TEMPORAL_TEST_HELPER=1", "MAO_TEMPORAL_TEST_QUEUE="+queue, "MAO_TEMPORAL_TEST_BUILD="+build)
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		return command
	}
	first := start("v1")
	firstAlive := true
	t.Cleanup(func() {
		if firstAlive {
			_ = first.Process.Kill()
			_ = first.Wait()
		}
	})
	if err := EnsureCurrentDeployment(ctx, c, Options{Deployment: queue, BuildID: "v1"}); err != nil {
		t.Fatal("initial pinned deployment:", err)
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, TaskWorkflowName, TaskInput{Namespace: "simulator", TaskID: queue, PollInterval: time.Second, RolloverAfter: 2})
	if err != nil {
		t.Fatal(err)
	}
	initialRunID := run.GetRunID()
	defer func() { _ = c.TerminateWorkflow(context.Background(), queue, "", "test teardown") }()
	for {
		value, err := c.QueryWorkflow(ctx, queue, "", StateQuery)
		var state State
		if err == nil && value.Get(&state) == nil && state.Episode >= 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("worker never completed first episode")
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	firstAlive = false
	upgraded := start("v2")
	t.Cleanup(func() { _ = upgraded.Process.Kill(); _ = upgraded.Wait() })
	handle := c.WorkerDeploymentClient().GetHandle(queue)
	for {
		description, err := handle.Describe(ctx, client.WorkerDeploymentDescribeOptions{})
		if err == nil {
			_, err = handle.SetCurrentVersion(ctx, client.WorkerDeploymentSetCurrentVersionOptions{BuildID: "v2", ConflictToken: description.ConflictToken, Identity: "upgrade-test"})
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("upgrade version never registered")
		case <-time.After(100 * time.Millisecond):
		}
	}
	// Current version changes affect new work; outstanding pinned executions
	// must continue through their original version, including Continue-As-New.
	second := start("v1")
	t.Cleanup(func() { _ = second.Process.Kill(); _ = second.Wait() })
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal("restart/rollover completion:", err)
	}
	if err := second.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = second.Wait()
	runID := initialRunID
	evidenceDir := os.Getenv("TEMPORAL_EVIDENCE_DIR")
	if evidenceDir == "" {
		evidenceDir = t.TempDir()
	}
	if err := os.MkdirAll(evidenceDir, 0o700); err != nil {
		t.Fatal(err)
	}
	count := 0
	for runID != "" {
		history := &historypb.History{}
		iterator := c.GetWorkflowHistory(ctx, queue, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		next := ""
		for iterator.HasNext() {
			event, err := iterator.Next()
			if err != nil {
				t.Fatal(err)
			}
			history.Events = append(history.Events, event)
			if completed := event.GetWorkflowTaskCompletedEventAttributes(); completed != nil {
				version := completed.GetDeploymentVersion()
				if version == nil || version.GetBuildId() != "v1" {
					t.Fatalf("outstanding execution escaped pinned v1: %v", version)
				}
			}
			if continued := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); continued != nil {
				next = continued.NewExecutionRunId
			}
		}
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(TaskWorkflow, workflow.RegisterOptions{Name: TaskWorkflowName})
		replayer.RegisterWorkflowWithOptions(WorkItemWorkflow, workflow.RegisterOptions{Name: WorkWorkflowName})
		if err := replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: queue, RunID: runID}}); err != nil {
			t.Fatal("recorded history replay:", err)
		}
		raw, err := protojson.Marshal(history)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(evidenceDir, fmt.Sprintf("task-history-%d.json", count)), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		count++
		runID = next
	}
	if count < 2 {
		t.Fatalf("rollover not observed: %d runs", count)
	}
	report, _ := json.MarshalIndent(map[string]any{"scope": "real Temporal, simulated operations", "worker_process_killed": true, "replacement_completed": true, "replayed_runs": count, "current_version": "v2", "outstanding_runs_pinned_to": "v1"}, "", "  ")
	if err := os.WriteFile(filepath.Join(evidenceDir, "temporal-recovery.json"), report, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("killed worker, resumed through %d histories; evidence %s", count, evidenceDir)
}

func runServiceHelper(t *testing.T, endpoint string) {
	c, err := client.Dial(client.Options{HostPort: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	queue := os.Getenv("MAO_TEMPORAL_TEST_QUEUE")
	w := worker.New(c, queue, worker.Options{DeploymentOptions: worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: queue, BuildID: os.Getenv("MAO_TEMPORAL_TEST_BUILD")}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}})
	w.RegisterWorkflowWithOptions(TaskWorkflow, workflow.RegisterOptions{Name: TaskWorkflowName, VersioningBehavior: workflow.VersioningBehaviorPinned})
	w.RegisterWorkflowWithOptions(WorkItemWorkflow, workflow.RegisterOptions{Name: WorkWorkflowName, VersioningBehavior: workflow.VersioningBehaviorPinned})
	w.RegisterActivityWithOptions(func(context.Context, TaskInput) (Control, error) { return Control{}, nil }, activity.RegisterOptions{Name: activityControl})
	w.RegisterActivityWithOptions(func(_ context.Context, input TaskInput) (Snapshot, error) {
		return Snapshot{Members: []MemberRef{{ID: "worker", ExecutionID: "attempt-1"}}, Completed: input.Episode >= 3, Closed: input.Episode >= 4}, nil
	}, activity.RegisterOptions{Name: activitySnapshot})
	for _, name := range []string{activityAdvance, activityTools, activityCleanup} {
		w.RegisterActivityWithOptions(func(context.Context, MemberInput) error { return nil }, activity.RegisterOptions{Name: name})
	}
	for _, name := range []string{activityReply, activityDeliver, activityFinalize, activityExpire} {
		w.RegisterActivityWithOptions(func(context.Context, TaskInput) error { return nil }, activity.RegisterOptions{Name: name})
	}
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	<-t.Context().Done()
}
