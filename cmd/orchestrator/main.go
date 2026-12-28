// Command orchestrator serves the task API and reconciles accepted tasks.
package main

import (
	"context"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	startupTimeout  = 30 * time.Second
	shutdownTimeout = 20 * time.Second
)

type options struct {
	enableSandbox             bool
	externalWorkerURL         string
	retainInspectionResources bool
	temporalAddress           string
	temporalNamespace         string
	artifactRoot              string
	repositoryRoot            string
	gitAllowedHosts           []string
	gitCAFile                 string
	temporalBuild             string
	listen                    string
	namespace                 string
	kubeconfig                string
	providersConfig           string
	enableExecution           bool
	allowNonLoopback          bool
	showVersion               bool
	reconcileInterval         time.Duration
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Getenv)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("orchestrator_failed", "reason", err.Error())
		os.Exit(1)
	}
}

func parseOptions(args []string, output io.Writer) (options, error) {
	var opts options
	flags := flag.NewFlagSet("orchestrator", flag.ContinueOnError)
	// Flag parse errors may contain arguments supplied on the command line.
	flags.SetOutput(io.Discard)
	flags.Usage = func() {
		flags.SetOutput(output)
		// Help output can only be written to the supplied writer.
		_, _ = fmt.Fprintln(output, "Usage: orchestrator [flags]")
		flags.PrintDefaults()
		flags.SetOutput(io.Discard)
	}
	flags.BoolVar(&opts.enableSandbox, "enable-sandbox", false, "enable dedicated Agent Sandbox compute and Git workspaces")
	flags.StringVar(&opts.externalWorkerURL, "external-worker-url", "", "trusted customer worker endpoint for OpenAI executors")
	flags.BoolVar(&opts.showVersion, "version", false, "print the binary build version and exit")
	flags.StringVar(&opts.listen, "listen", "127.0.0.1:8080", "literal IP and port for the HTTP listener")
	flags.BoolVar(&opts.allowNonLoopback, "allow-non-loopback", false, "allow a non-loopback listener with deployment-managed access control")
	flags.BoolVar(&opts.retainInspectionResources, "retain-inspection-resources", false, "quiesce and retain task sessions and compute until an explicit HTTP cleanup command")
	flags.StringVar(&opts.temporalAddress, "temporal-address", "127.0.0.1:7233", "private Temporal Service address")
	flags.StringVar(&opts.temporalNamespace, "temporal-namespace", "default", "Temporal namespace")
	flags.StringVar(&opts.temporalBuild, "temporal-build", binaryVersion(), "expected worker build ID (must match --version)")
	flags.StringVar(&opts.artifactRoot, "artifact-root", "/var/lib/mao/artifacts", "shared durable directory for encrypted Temporal payloads and final evidence")
	flags.StringVar(&opts.repositoryRoot, "local-repository-root", "", "optional dedicated local fixture repository root")
	flags.Func("git-allowed-host", "approved HTTPS Git host, optionally including port (repeatable; default github.com)", func(value string) error {
		if value == "" {
			return errors.New("empty Git host")
		}
		opts.gitAllowedHosts = append(opts.gitAllowedHosts, value)
		return nil
	})
	flags.StringVar(&opts.gitCAFile, "git-ca-file", "", "optional trusted PEM CA file for service Git HTTPS requests")

	flags.StringVar(&opts.namespace, "namespace", "", "authorized Kubernetes namespace")
	flags.StringVar(&opts.kubeconfig, "kubeconfig", "", "kubeconfig path (uses in-cluster credentials if omitted)")
	flags.StringVar(&opts.providersConfig, "providers-config", "", "JSON provider account configuration with environment variable references")
	flags.BoolVar(&opts.enableExecution, "enable-provider-execution", false, "explicitly enable provider execution")

	flags.DurationVar(&opts.reconcileInterval, "reconcile-interval", time.Second, "interval between active task observations")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return opts, err
	} else if err != nil || flags.NArg() != 0 {
		return opts, errors.New("orchestrator: invalid arguments (see --help)")
	}
	if opts.showVersion {
		return opts, nil
	}
	if len(opts.gitAllowedHosts) == 0 {
		opts.gitAllowedHosts = []string{"github.com"}
	}
	if opts.gitCAFile != "" && (!filepath.IsAbs(opts.gitCAFile) || filepath.Clean(opts.gitCAFile) != opts.gitCAFile) {
		return opts, errors.New("orchestrator: git-ca-file must be an absolute path")
	}

	if !opts.enableExecution {
		return opts, errors.New("orchestrator: --enable-provider-execution is required")
	}
	if opts.temporalBuild != binaryVersion() {
		return opts, errors.New("orchestrator: --temporal-build must match --version")
	}
	if len(validation.IsDNS1123Label(opts.namespace)) != 0 || opts.reconcileInterval <= 0 {
		return opts, errors.New("orchestrator: invalid task execution configuration (see --help)")
	}
	if opts.providersConfig == "" || !filepath.IsAbs(opts.artifactRoot) || filepath.Clean(opts.artifactRoot) != opts.artifactRoot || opts.artifactRoot == "/" {
		return opts, errors.New("orchestrator: --providers-config and an absolute --artifact-root are required")
	}
	host, port, err := net.SplitHostPort(opts.listen)
	address, addressErr := netip.ParseAddr(host)
	_, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || addressErr != nil || portErr != nil {
		return opts, errors.New("orchestrator: --listen must specify a literal IP and numeric port")
	}
	if !address.IsLoopback() && !opts.allowNonLoopback {
		return opts, errors.New("orchestrator: a non-loopback --listen requires --allow-non-loopback")
	}
	return opts, nil
}

func run(ctx context.Context, args []string, output io.Writer, getenv func(string) string) error {
	opts, err := parseOptions(args, output)
	if err != nil {
		return err
	}
	if opts.showVersion {
		_, err := fmt.Fprintln(output, binaryVersion())
		if err != nil {
			return errors.New("orchestrator: could not print build version")
		}
		return nil
	}
	configuredProviders, err := readProviderConfig(opts.providersConfig)
	if err != nil {
		return err
	}

	encryptionKey, err := base64.StdEncoding.DecodeString(getenv("ORCHESTRATOR_ENCRYPTION_KEY"))
	if err != nil || len(encryptionKey) != 32 {
		return errors.New("orchestrator: base64 AES-256 encryption key is required")
	}
	defer clear(encryptionKey)
	kubeClient, err := newKubeClient(opts.kubeconfig)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(output, nil)).With(
		"build_version", binaryVersion(), "temporal_build_id", opts.temporalBuild,
	)
	return runDurable(ctx, opts, configuredProviders, getenv, encryptionKey, kubeClient, logger)
}

func newKubeConfig(kubeconfig string) (*rest.Config, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	if err != nil {
		return nil, errors.New("orchestrator: Kubernetes configuration unavailable")
	}
	cfg.Timeout = 15 * time.Second
	return cfg, nil
}

func newKubeClient(kubeconfig string) (client.Client, error) {
	cfg, err := newKubeConfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, errors.New("orchestrator: could not register Kubernetes core API")
	}
	if err := networkingv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := catalogv1.AddToScheme(scheme); err != nil {
		return nil, errors.New("orchestrator: could not register catalog API")
	}
	kubeClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, errors.New("orchestrator: Kubernetes client initialization failed")
	}
	return kubeClient, nil
}

func serve(
	ctx context.Context, opts options, handler http.Handler, logger *slog.Logger,
	runWorker func(context.Context) error,
) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", opts.listen)
	if err != nil {
		return errors.New("orchestrator: could not start the HTTP listener")
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	requestCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()
	server := &http.Server{
		Handler:           handler,
		BaseContext:       func(net.Listener) context.Context { return requestCtx },
		ErrorLog:          log.New(httpErrorLog{logger: logger}, "", 0),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
	}
	workerDone := make(chan error, 1)
	serverDone := make(chan error, 1)
	go func() { workerDone <- runWorker(runCtx) }()
	go func() { serverDone <- server.Serve(listener) }()
	logger.InfoContext(ctx, "orchestrator_started")

	var workerErr, serverErr error
	select {
	case <-ctx.Done():
	case workerErr = <-workerDone:
		workerDone = nil
	case serverErr = <-serverDone:
		serverDone = nil
	}

	logger.InfoContext(ctx, "orchestrator_draining")
	cancel()
	shutdown, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancelShutdown()
	shutdownErr := server.Shutdown(shutdown)
	cancelRequests()
	if shutdownErr != nil {
		// The graceful shutdown failure is reported below.
		_ = server.Close()
	}
	if workerDone != nil {
		workerErr = <-workerDone
	}
	if serverDone != nil {
		serverErr = <-serverDone
	}

	switch {
	case workerErr != nil && ctx.Err() == nil && !errors.Is(workerErr, context.Canceled):
		return errors.New("orchestrator: task worker failed")
	case serverErr != nil && !errors.Is(serverErr, http.ErrServerClosed):
		return errors.New("orchestrator: HTTP server failed")
	case shutdownErr != nil:
		return errors.New("orchestrator: HTTP shutdown did not complete")
	default:
		return nil
	}
}
