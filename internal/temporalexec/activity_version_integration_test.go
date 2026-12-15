//go:build integration

package temporalexec

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const pinnedActivityName = "audit-worker-build"
const pinnedWorkflowName = "audit-activity-version"

func activityVersionWorkflow(ctx workflow.Context, queue string) ([]string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: queue, StartToCloseTimeout: 10 * time.Second})
	var first, second string
	if err := workflow.ExecuteActivity(ctx, pinnedActivityName).Get(ctx, &first); err != nil {
		return nil, err
	}
	if err := workflow.SetQueryHandler(ctx, "first-build", func() (string, error) { return first, nil }); err != nil {
		return nil, err
	}
	workflow.GetSignalChannel(ctx, "continue").Receive(ctx, nil)
	if err := workflow.ExecuteActivity(ctx, pinnedActivityName).Get(ctx, &second); err != nil {
		return nil, err
	}
	return []string{first, second}, nil
}

func TestActivitiesStayPinnedAcrossWorkerUpgrade(t *testing.T) {
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("run the disposable Temporal infrastructure wrapper")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: address})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	queue := fmt.Sprintf("activity-pin-%d", time.Now().UnixNano())
	opts := Options{TaskQueue: queue, ActivityQueue: queue + "-io", Deployment: queue, BuildID: "v1"}
	start := func(options Options) *Workers {
		t.Helper()
		a, _, _ := newActivitiesFixture(t)
		workers, err := NewWorkers(c, a, options)
		if err != nil {
			t.Fatal(err)
		}
		workers.control.RegisterWorkflowWithOptions(activityVersionWorkflow, workflow.RegisterOptions{Name: pinnedWorkflowName, VersioningBehavior: workflow.VersioningBehaviorPinned})
		workers.activities.RegisterActivityWithOptions(func(context.Context) (string, error) { return options.BuildID, nil }, activity.RegisterOptions{Name: pinnedActivityName})
		if err := workers.Start(); err != nil {
			t.Fatal(err)
		}
		return workers
	}
	first := start(opts)
	firstActivityStopped := false
	defer first.control.Stop()
	defer func() {
		if !firstActivityStopped {
			first.activities.Stop()
		}
	}()
	if err := EnsureCurrentDeployment(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, pinnedWorkflowName, opts.ActivityQueue)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.TerminateWorkflow(context.Background(), queue, "", "test complete") }()
	for {
		value, err := c.QueryWorkflow(ctx, queue, "", "first-build")
		var build string
		if err == nil && value.Get(&build) == nil && build == "v1" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("v1 activity never completed")
		case <-time.After(25 * time.Millisecond):
		}
	}
	first.activities.Stop()
	firstActivityStopped = true
	upgradedOpts := opts
	upgradedOpts.BuildID = "v2"
	upgraded := start(upgradedOpts)
	defer upgraded.Stop()
	if err := EnsureCurrentDeployment(ctx, c, upgradedOpts); err != nil {
		t.Fatal(err)
	}
	if err := c.SignalWorkflow(ctx, queue, "", "continue", nil); err != nil {
		t.Fatal(err)
	}
	waiting, stopWait := context.WithTimeout(ctx, time.Second)
	var builds []string
	err = run.Get(waiting, &builds)
	stopWait()
	if err == nil {
		t.Fatalf("v2 worker executed a v1 activity: %v", builds)
	}
	restored := start(opts)
	defer restored.Stop()
	if err := run.Get(ctx, &builds); err != nil {
		t.Fatal(err)
	}
	if len(builds) != 2 || builds[0] != "v1" || builds[1] != "v1" {
		t.Fatalf("activity builds=%v", builds)
	}
}
