// mao-workspace is installed in the sandbox image, never exposed as a listener.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
)

func main() { os.Exit(run()) }

func run() int {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "bootstrap":
			return bootstrap(ctx, args[1:])
		case "credential":
			return credential(args[1:])
		}
	}
	return metadataOperation(ctx, args, os.Stdin, os.Stdout)
}

func selectedRepositories() (map[string]task.RepositoryCheckout, error) {
	var checkouts map[string]task.RepositoryCheckout
	err := json.Unmarshal([]byte(os.Getenv(workspaceio.RepositoriesEnv)), &checkouts)
	return checkouts, err
}

func bootstrap(ctx context.Context, args []string) int {
	if len(args) != 2 {
		return 2
	}
	checkouts, err := selectedRepositories()
	if err != nil {
		return 2
	}
	recoverBranch, err := strconv.ParseBool(args[1])
	if err != nil {
		return 2
	}
	if workspaceio.Bootstrap(ctx, args[0], workspaceio.CredentialsDirectory, checkouts, recoverBranch) != nil {
		return 1
	}
	return 0
}

func credential(args []string) int {
	if len(args) != 3 {
		return 2
	}
	if args[2] != "get" {
		return 0
	}
	fields := make(map[string]string, 3)
	scanner := bufio.NewScanner(io.LimitReader(os.Stdin, workspaceio.MaxBytes))
	for scanner.Scan() && scanner.Text() != "" {
		key, value, ok := strings.Cut(scanner.Text(), "=")
		if !ok {
			return 2
		}
		if key == "protocol" || key == "host" || key == "path" {
			fields[key] = value
		}
	}
	if scanner.Err() != nil {
		return 2
	}
	reply, err := workspaceio.Credential(fields["protocol"], fields["host"], fields["path"], args[1], func() (string, error) {
		return workspaceio.ReadCredential(workspaceio.CredentialsDirectory, args[0])
	})
	if err != nil {
		return 1
	}
	if _, err := io.WriteString(os.Stdout, reply); err != nil {
		return 1
	}
	return 0
}

func metadataOperation(ctx context.Context, args []string, input io.Reader, output io.Writer) int {
	flags := flag.NewFlagSet("mao-workspace", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	root := flags.String("root", "", "workspace root")
	uid := flags.String("pod-uid", "", "expected pod identity")
	if flags.Parse(args) != nil || *root == "" || *uid == "" || *uid != os.Getenv("MAO_POD_UID") {
		return 2
	}
	limited := &io.LimitedReader{R: input, N: workspaceio.MaxBytes + 1}
	decoder := json.NewDecoder(limited)
	decoder.DisallowUnknownFields()
	var request workspaceio.Request
	if decoder.Decode(&request) != nil {
		return 2
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF || limited.N == 0 {
		return 2
	}
	response := workspaceio.Response{PodUID: *uid}
	var err error
	switch request.Operation {
	case "release":
		err = workspaceio.ReleaseWithHeartbeat(*uid, request.LastHeartbeat)
		response.Prepared = err == nil
	case "status":
		response.Prepared, err = workspaceio.Prepared(*uid)
	case "inspect":
		checkouts, decodeErr := selectedRepositories()
		if decodeErr != nil {
			return 2
		}
		response.Commit, err = workspaceio.CurrentCommit(ctx, *root, request.Alias, checkouts)
	default:
		return 2
	}
	if err != nil {
		switch {
		case errors.Is(err, task.ErrConflict):
			response.Failure = "conflict"
		case errors.Is(err, task.ErrInvalid):
			response.Failure = "invalid"
		default:
			response.Failure = "unavailable"
		}
	}
	if json.NewEncoder(output).Encode(response) != nil {
		return 1
	}
	return 0
}
