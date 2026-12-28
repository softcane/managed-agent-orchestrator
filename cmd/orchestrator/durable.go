package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/softcane/managed-agent-orchestrator/internal/coordination"
	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/externalworker"
	"github.com/softcane/managed-agent-orchestrator/internal/httpapi"
	"github.com/softcane/managed-agent-orchestrator/internal/kube"
	"github.com/softcane/managed-agent-orchestrator/internal/repository"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/telemetry"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalexec"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	temporalclient "go.temporal.io/sdk/client"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func runDurable(ctx context.Context, opts options, providers providerConfig, getenv func(string) string, key []byte, kubeClient client.Client, logger *slog.Logger) error {
	converter, err := temporalpayload.New(key, opts.artifactRoot)
	if err != nil {
		return errors.New("orchestrator: Temporal payload configuration invalid")
	}
	archive, err := temporalpayload.NewArchive(key, opts.artifactRoot)
	if err != nil {
		return errors.New("orchestrator: artifact storage unavailable")
	}
	workerOptions := temporalexec.Options{
		TaskQueue: "mao-" + opts.namespace, ActivityQueue: "mao-" + opts.namespace + "-activities",
		Deployment: "mao-" + opts.namespace, BuildID: opts.temporalBuild,
	}
	sdkLogger := logger.With("namespace", opts.namespace)
	logger = logger.With(
		"temporal_namespace", opts.temporalNamespace,
		"temporal_deployment", workerOptions.Deployment,
		"temporal_control_queue", workerOptions.TaskQueue,
		"temporal_activity_queue", workerOptions.ActivityQueue,
	)
	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	c, err := temporalclient.DialContext(startup, temporalclient.Options{
		HostPort: opts.temporalAddress, Namespace: opts.temporalNamespace, DataConverter: converter,
		Logger: telemetry.TemporalLogger(sdkLogger, opts.temporalNamespace, workerOptions.TaskQueue, workerOptions.ActivityQueue),
	})
	cancel()
	if err != nil {
		return errors.New("orchestrator: Temporal connection unavailable")
	}
	defer c.Close()
	store := temporalstate.NewClient(c, temporalstate.Config{DataConverter: converter, Namespace: opts.namespace, TaskQueue: workerOptions.TaskQueue, WorkflowName: temporalexec.TaskWorkflowName, Archive: archive,
		Input: func(state *temporalstate.State) any {
			return temporalexec.TaskInput{State: state, Namespace: state.Graph.Namespace, TaskID: state.Graph.ID, InspectionRetention: state.Graph.Workflow.InspectionRetention, ActivityQueue: workerOptions.ActivityQueue, PollInterval: opts.reconcileInterval, RolloverAfter: 200}
		}})
	runtime, err := providers.registryWithHistory(getenv, store)
	if err != nil {
		return err
	}
	catalog := kube.NewCatalog(kubeClient)
	catalog.DisableSandbox = !opts.enableSandbox
	service, err := workflow.NewService(store.Workflows(), catalog, runtime)
	if err != nil {
		return errors.New("orchestrator: workflow service initialization failed")
	}
	service.InspectionRetention = opts.retainInspectionResources
	service.DisableSandbox = !opts.enableSandbox
	if opts.externalWorkerURL != "" {
		worker, err := externalworker.New(opts.externalWorkerURL)
		if err != nil {
			return errors.New("orchestrator: invalid external worker endpoint")
		}
		service.ExternalWorker = worker
	}
	records, err := durable.NewService(store.Durable())
	if err != nil {
		return errors.New("orchestrator: command service initialization failed")
	}
	tools := &coordination.Tools{Records: records, Graphs: store.Workflows(), Executions: store}
	var compute task.Compute
	if opts.enableSandbox {
		compute = kube.NewCompute(kubeClient)
		repositories := &repository.Resolver{AllowedHosts: opts.gitAllowedHosts, LocalRoot: opts.repositoryRoot, CAFile: opts.gitCAFile, Credential: kube.RepositoryCredential(kubeClient)}
		service.Repositories = repositories
		tools.Repositories = repositories
		kubeConfig, err := newKubeConfig(opts.kubeconfig)
		if err != nil {
			return err
		}
		tools.Workspace, err = kube.NewWorkspace(kubeClient, kubeConfig)
		if err != nil {
			return errors.New("orchestrator: workspace service unavailable")
		}
	}
	engine, err := workflow.NewEngine(store.Workflows(), store, runtime, compute)
	if err != nil {
		return errors.New("orchestrator: activity service initialization failed")
	}
	engine.SetExternalWorker(service.ExternalWorker)
	engine.Logger = logger
	engine.Tools = tools
	engine.Authority = records
	activities := &temporalexec.Activities{
		Graph: engine, Commands: records, Preparation: tools, Archive: store, Logger: logger,
	}
	workers, err := temporalexec.NewWorkers(c, activities, workerOptions)
	if err != nil {
		return errors.New("orchestrator: Temporal worker configuration invalid")
	}
	logger = logger.With("namespace", opts.namespace)
	health := &readiness{
		lifecycle: ctx, logger: logger, workerFailed: workers.Failed(),
		temporal: func(ctx context.Context) error {
			_, err := c.CheckHealth(ctx, nil)
			return err
		},
		storage: func(ctx context.Context) bool {
			return probeStorage(ctx, opts.artifactRoot)
		},
	}
	handler, err := httpapi.NewDurable(service, records, httpapi.DurableConfig{
		Namespace: opts.namespace, Ready: health.ready, Logger: activities.Logger,
	})
	if err != nil {
		return err
	}
	if err = workers.Start(); err != nil {
		return errors.New("orchestrator: Temporal workers unavailable")
	}
	defer workers.Stop()
	if err = temporalexec.EnsureCurrentDeployment(ctx, c, workerOptions); err != nil {
		return errors.New("orchestrator: Temporal deployment routing unavailable")
	}
	return serve(ctx, opts, handler, logger, func(ctx context.Context) error {
		err := health.run(ctx)
		if errors.Is(err, task.ErrUnavailable) {
			logger.ErrorContext(ctx, "worker_fatal", "reason", "worker_pool_stopped")
		}
		return err
	})
}
