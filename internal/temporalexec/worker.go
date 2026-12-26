package temporalexec

import (
	"context"
	"sync"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Options pins workflow and activity workers to the same build.
type Options struct {
	TaskQueue     string
	ActivityQueue string
	Deployment    string
	BuildID       string
}

// Workers owns separate control and I/O pollers and their shutdown lifecycle.
type Workers struct {
	control    worker.Worker
	activities worker.Worker
	failed     chan struct{}
	failOnce   sync.Once
}

// NewWorkers configures separate pinned control and bounded I/O workers.
func NewWorkers(c client.Client, a *Activities, opts Options) (*Workers, error) {
	if c == nil || a == nil || a.Graph == nil || a.Commands == nil || opts.TaskQueue == "" || opts.ActivityQueue == "" || opts.TaskQueue == opts.ActivityQueue || opts.BuildID == "" || opts.Deployment == "" {
		return nil, task.ErrInvalid
	}
	deployment := worker.DeploymentOptions{UseVersioning: true, Version: worker.WorkerDeploymentVersion{DeploymentName: opts.Deployment, BuildID: opts.BuildID}, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned}
	w := &Workers{failed: make(chan struct{})}
	w.control = worker.New(c, opts.TaskQueue, worker.Options{
		DeploymentOptions: deployment, LocalActivityWorkerOnly: true,
		OnFatalError: w.onFatalError,
	})
	w.activities = worker.New(c, opts.ActivityQueue, worker.Options{
		DeploymentOptions: deployment, DisableWorkflowWorker: true,
		MaxConcurrentActivityExecutionSize: 16, OnFatalError: w.onFatalError,
	})
	Register(w.control, a, true, false)
	Register(w.activities, a, false, true)
	return w, nil
}

// Start starts both workers, unwinding the first if the second fails.
func (w *Workers) Start() error {
	if err := w.activities.Start(); err != nil {
		return task.ErrUnavailable
	}
	if err := w.control.Start(); err != nil {
		w.activities.Stop()
		return task.ErrUnavailable
	}
	return nil
}

// Stop drains and stops both owned worker pools.
func (w *Workers) Stop() { w.control.Stop(); w.activities.Stop() }

// Failed closes if either worker pool exits with a fatal SDK error.
func (w *Workers) Failed() <-chan struct{} { return w.failed }

func (w *Workers) onFatalError(error) {
	w.failOnce.Do(func() { close(w.failed) })
}

// EnsureCurrentDeployment bootstraps a previously unrouted deployment using its
// server conflict token. Startup requires a single matching build across both queues.
func EnsureCurrentDeployment(ctx context.Context, c client.Client, opts Options) error {
	if c == nil || opts.Deployment == "" || opts.BuildID == "" {
		return task.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	handle := c.WorkerDeploymentClient().GetHandle(opts.Deployment)
	for {
		description, err := handle.Describe(ctx, client.WorkerDeploymentDescribeOptions{})
		routing := description.Info.RoutingConfig
		if err == nil && !singleBuildRouting(routing, opts.BuildID) {
			return task.ErrConflict
		}
		if err == nil && opts.TaskQueue != "" && opts.ActivityQueue != "" {
			version, describeErr := handle.DescribeVersion(ctx, client.WorkerDeploymentDescribeVersionOptions{BuildID: opts.BuildID})
			if describeErr != nil || !deploymentQueuesRegistered(version.Info, opts) {
				err = task.ErrUnavailable
			}
		}
		if err == nil {
			if routing.CurrentVersion != nil {
				return nil
			}
			if !routing.CurrentVersionChangedTime.IsZero() {
				return task.ErrConflict
			}
			if len(description.ConflictToken) == 0 {
				return task.ErrConflict
			}
			_, err = handle.SetCurrentVersion(ctx, client.WorkerDeploymentSetCurrentVersionOptions{BuildID: opts.BuildID, ConflictToken: description.ConflictToken, Identity: "mao-initial-install"})
			if err == nil {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return task.ErrUnavailable
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func singleBuildRouting(routing client.WorkerDeploymentRoutingConfig, buildID string) bool {
	// A nonzero percentage with no target routes traffic to unversioned workers.
	if routing.RampingVersion != nil || routing.RampingVersionPercentage != 0 {
		return false
	}
	return routing.CurrentVersion == nil || routing.CurrentVersion.BuildID == buildID
}

// Both queues must belong to this version before routing work to it. Otherwise
// Temporal may treat cross-queue activities as independently versioned work.
func deploymentQueuesRegistered(info client.WorkerDeploymentVersionInfo, opts Options) bool {
	var control, activities bool
	for _, queue := range info.TaskQueuesInfos {
		control = control || queue.Name == opts.TaskQueue && queue.Type == client.TaskQueueTypeWorkflow
		activities = activities || queue.Name == opts.ActivityQueue && queue.Type == client.TaskQueueTypeActivity
	}
	return control && activities
}
