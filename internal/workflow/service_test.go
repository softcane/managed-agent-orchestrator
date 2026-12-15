package workflow

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/repository"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type admissionCatalog struct {
	task.ProfileCatalog
	spec task.Workflow
}

func (c admissionCatalog) Resolve(context.Context, string, string) (task.Workflow, error) {
	return c.spec, nil
}

type admissionStore struct {
	fixtureWorkflowStore
	digest string
}

func (s *admissionStore) Replay(_ context.Context, _, _, digest string) (Record, bool, error) {
	if s.saved.ID != "" && s.digest != digest {
		return Record{}, false, task.ErrConflict
	}
	return s.saved, s.saved.ID != "", nil
}

func (s *admissionStore) Create(_ context.Context, r Record, _, digest string) (Record, bool, error) {
	s.saved = r
	s.digest = digest
	return r, true, nil
}

func TestDeadlineContractAdmissionRequiresTimeoutAndDoesNotAddDefaults(t *testing.T) {
	t.Parallel()
	store := &admissionStore{}
	spec := task.Workflow{
		ContractVersion: task.DeadlineContract,
		Binding:         task.Binding{Mode: task.Hosted, ContractVersion: task.DeadlineContract},
		Policy:          &task.Policy{RequireIndependentReview: true},
		OutputKinds:     map[string]string{"answer": "text"},
	}
	input := task.Input{Checkout: []string{}, Workflow: "recipe", Text: "Summarize."}
	service := &Service{store: store, catalog: admissionCatalog{spec: spec}, runtime: fixtureRuntime{}}
	if _, _, err := service.StartTemporal(t.Context(), "ns", "request", "caller", input); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("omitted timeout accepted: %v", err)
	}
	spec.Timeout = 2 * time.Hour
	service.catalog = admissionCatalog{spec: spec}
	accepted, created, err := service.StartTemporal(t.Context(), "ns", "request", "caller", input)
	if err != nil || !created || len(accepted.Members) != 1 {
		t.Fatalf("admission changed work: members=%d error=%v", len(accepted.Members), err)
	}
	if accepted.Deadline.Sub(accepted.CreatedAt) != spec.Timeout {
		t.Fatal("deadline was not based on acceptance time and timeout")
	}
	spec.Timeout = time.Minute
	service.catalog = admissionCatalog{spec: spec}
	replayed, created, err := service.StartTemporal(t.Context(), "ns", "request", "caller", input)
	if err != nil || created || !replayed.Deadline.Equal(accepted.Deadline) || replayed.ID != accepted.ID {
		t.Fatalf("replay changed admission identity or deadline: created=%v error=%v", created, err)
	}
}

func (c admissionCatalog) ResolveProfile(context.Context, string, string) (task.Binding, error) {
	return c.spec.Binding, nil
}
func (c admissionCatalog) FreezeCompute(_ context.Context, _ string, b task.Binding) (task.Binding, error) {
	return b, nil
}

func TestNamedRepositoriesPinRealGitCommitsAndReplayWithoutRemote(t *testing.T) {
	root := t.TempDir()
	git := func(directory string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = directory
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + root, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_AUTHOR_NAME=Fixture", "GIT_AUTHOR_EMAIL=fixture@example.invalid", "GIT_COMMITTER_NAME=Fixture", "GIT_COMMITTER_EMAIL=fixture@example.invalid"}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git fixture failed: %v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	inputs := make(map[string]task.RepositoryInput)
	commits := make(map[string]string)
	for _, name := range []string{"research", "experiment"} {
		dir := filepath.Join(root, name)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		git(dir, "init", "-b", "main")
		if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte(name+" initial\n"), 0600); err != nil {
			t.Fatal(err)
		}
		git(dir, "add", "README.md")
		git(dir, "commit", "-m", "Initial")
		commits[name] = git(dir, "rev-parse", "HEAD")
		inputs[name] = task.RepositoryInput{URL: dir, Ref: "main", Access: task.RepositoryWrite}
	}
	spec := task.Workflow{ContractVersion: task.DeadlineContract, Timeout: time.Hour, Binding: task.Binding{Mode: task.SelfHosted, ContractVersion: task.DeadlineContract}, Policy: &task.Policy{RequireIndependentReview: true}, OutputKinds: map[string]string{"answer": "text"}, Roles: []task.Role{{Name: "reviewer", ProfileName: "reviewer", OutputKinds: map[string]string{"verification": "text"}}}}
	store := &admissionStore{}
	service := &Service{store: store, catalog: admissionCatalog{spec: spec}, runtime: fixtureRuntime{}, Repositories: &repository.Resolver{LocalRoot: root}}
	input := task.Input{Checkout: []string{"research"}, Workflow: "team", Text: "Compare and explain these projects", Repositories: inputs, WorkBoard: &task.WorkBoard{Repository: "research"}}
	accepted, created, err := service.StartTemporal(t.Context(), "ns", "same-key", "caller", input)
	if err != nil || !created {
		t.Fatalf("admission: %v", err)
	}
	if len(accepted.Workflow.Repositories) != 1 || accepted.Workflow.Repositories["research"].BaseCommit != commits["research"] {
		t.Fatal("coordinator received repositories it did not select")
	}
	for name, want := range commits {
		if accepted.Repositories[name].Revision != want {
			t.Fatalf("%s not frozen at its actual commit", name)
		}
	}
	if accepted.WorkBoard == nil || accepted.WorkBoard.Path != ".tasks/"+accepted.ID {
		t.Fatal("work board lost task-specific path")
	}
	for name, repo := range inputs {
		git(repo.URL, "commit", "--allow-empty", "-m", "Later")
		if git(repo.URL, "rev-parse", "HEAD") == commits[name] {
			t.Fatal("fixture did not advance remote")
		}
	}
	fresh := &Service{store: &admissionStore{}, catalog: admissionCatalog{spec: spec}, runtime: fixtureRuntime{}, Repositories: service.Repositories}
	newer, _, err := fresh.StartTemporal(t.Context(), "ns", "new-key", "caller", input)
	if err != nil {
		t.Fatal(err)
	}
	for name := range commits {
		if newer.Repositories[name].Revision == commits[name] {
			t.Fatal("new task reused stale source")
		}
	}
	for _, repo := range inputs {
		if err := os.RemoveAll(repo.URL); err != nil {
			t.Fatal(err)
		}
	}
	replay, created, err := service.StartTemporal(t.Context(), "ns", "same-key", "caller", input)
	if err != nil || created {
		t.Fatalf("replay should not need remote: %v", err)
	}
	for name, want := range commits {
		if replay.Repositories[name].Revision != want {
			t.Fatal("retry changed accepted commit")
		}
	}
	input.Repositories["research"] = task.RepositoryInput{URL: inputs["research"].URL, Ref: "different", Access: task.RepositoryWrite}
	if _, _, err := service.StartTemporal(t.Context(), "ns", "same-key", "caller", input); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("changed source under same key accepted: %v", err)
	}
}

func TestWritableHTTPSRepositoryRequiresCredentialBeforeRemoteAccess(t *testing.T) {
	service := &Service{store: &admissionStore{}, catalog: admissionCatalog{spec: task.Workflow{ContractVersion: task.DeadlineContract, Timeout: time.Hour, OutputKinds: map[string]string{"answer": "text"}}}}
	input := task.Input{Checkout: []string{}, Workflow: "team", Text: "Publish findings", Repositories: map[string]task.RepositoryInput{"notes": {URL: "https://github.com/acme/notes.git", Ref: "main", Access: task.RepositoryWrite}}}
	_, _, err := service.StartTemporal(t.Context(), "ns", "key", "caller", input)
	if !errors.Is(err, task.ErrInvalid) || !strings.Contains(err.Error(), "credential_ref") {
		t.Fatalf("missing write credentials did not fail before catalog/provider access: %v", err)
	}
}

type admissionRepositories struct{}

func (admissionRepositories) Resolve(_ context.Context, _ string, r task.RepositoryInput) (task.RepositorySnapshot, error) {
	return task.RepositorySnapshot{URL: r.URL, RequestedRef: r.Ref, Revision: strings.Repeat("a", 40), Access: r.Access, CredentialRef: r.CredentialRef}, nil
}

func TestReadOnlyRepositoriesDoNotRequireCredentialsCheckoutsOrReviewerRole(t *testing.T) {
	spec := task.Workflow{ContractVersion: task.DeadlineContract, Timeout: time.Hour, Binding: task.Binding{Mode: task.Hosted}, Policy: &task.Policy{RequireIndependentReview: false}, OutputKinds: map[string]string{"answer": "text"}}
	repos := make(map[string]task.RepositoryInput)
	for i := range 17 {
		repos[fmt.Sprintf("reference-%d", i)] = task.RepositoryInput{URL: "https://github.com/acme/reference.git", Ref: "main", Access: task.RepositoryRead}
	}
	newService := func() *Service {
		return &Service{store: &admissionStore{}, catalog: admissionCatalog{spec: spec}, runtime: fixtureRuntime{}, Repositories: admissionRepositories{}}
	}
	input := task.Input{Checkout: []string{}, Workflow: "research", Text: "Answer a question", Repositories: repos}
	got, created, err := newService().StartTemporal(t.Context(), "ns", "request", "caller", input)
	if err != nil || !created || len(got.Repositories) != 17 || len(got.Workflow.Repositories) != 0 || got.Workflow.Policy.RequireIndependentReview {
		t.Fatalf("read-only reference attachment silently changed access or team: %v", err)
	}
	for _, selection := range [][]string{nil, {"missing"}, {"reference-0", "reference-0"}, {"reference-0"}} {
		input.Checkout = selection
		if _, _, err := newService().StartTemporal(t.Context(), "ns", "request", "caller", input); !errors.Is(err, task.ErrInvalid) {
			t.Fatalf("invalid or hosted checkout selection accepted: %v", err)
		}
	}
}
