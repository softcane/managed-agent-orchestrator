package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Service admits tasks and exposes their immutable saved results.
type Service struct {
	DisableSandbox      bool
	ExternalWorker      task.ExternalWorker
	InspectionRetention bool
	Repositories        RepositoryResolver
	store               Store
	catalog             task.ProfileCatalog
	runtime             task.TeamRuntime
}

// RepositoryResolver pins a source commit before acknowledging task admission.
type RepositoryResolver interface {
	Resolve(context.Context, string, task.RepositoryInput) (task.RepositorySnapshot, error)
}

// NewService wires team admission without starting background execution.
func NewService(store Store, catalog task.ProfileCatalog, runtime task.TeamRuntime) (*Service, error) {
	if store == nil || catalog == nil || runtime == nil {
		return nil, task.ErrInvalid
	}
	return &Service{store: store, catalog: catalog, runtime: runtime}, nil
}

// StartTemporal freezes every permitted role before admitting a Temporal-owned task.
func (s *Service) StartTemporal(ctx context.Context, namespace, key, actor string, input task.Input) (Record, bool, error) {
	if !validText(actor) || len(actor) > 256 {
		return Record{}, false, task.ErrInvalid
	}

	if namespace == "" || input.Workflow == "" || !validKey(key) || !validText(input.Text) {
		return Record{}, false, task.ErrInvalid
	}
	if len(input.Acceptance) > 64 {
		return Record{}, false, task.ErrInvalid
	}
	for _, criterion := range input.Acceptance {
		if !validText(criterion) {
			return Record{}, false, task.ErrInvalid
		}
	}
	if input.Checkout == nil || input.Repositories != nil && len(input.Repositories) == 0 {
		return Record{}, false, task.ErrInvalid
	}
	for alias, repo := range input.Repositories {
		if len(validation.IsDNS1123Label(alias)) != 0 || strings.TrimSpace(repo.URL) == "" || strings.TrimSpace(repo.Ref) == "" {
			return Record{}, false, task.ErrInvalid
		}
		if repo.Access != task.RepositoryRead && repo.Access != task.RepositoryWrite {
			return Record{}, false, fmt.Errorf("%w: repository access must be read or write", task.ErrInvalid)
		}
		if strings.HasPrefix(repo.URL, "https://") && repo.Access == task.RepositoryWrite && repo.CredentialRef == nil {
			return Record{}, false, fmt.Errorf("%w: writable HTTPS repository requires credential_ref", task.ErrInvalid)
		}
		if ref := repo.CredentialRef; ref != nil && (len(validation.IsDNS1123Subdomain(ref.Name)) != 0 || len(validation.IsConfigMapKey(ref.Key)) != 0 || ref.Key == "") {
			return Record{}, false, task.ErrInvalid
		}
	}
	digest := hash([]any{input, "temporal", actor})
	if original, found, err := s.store.Replay(ctx, namespace, key, digest); err != nil || found {
		return original, false, err
	}
	spec, err := s.catalog.Resolve(ctx, namespace, input.Workflow)
	if err != nil {
		return Record{}, false, err
	}

	spec.Role = "coordinator"

	if err := validateSpec(spec); err != nil {
		return Record{}, false, err
	}
	spec.Binding, err = s.verifyBinding(ctx, namespace, spec.Binding, spec.Policy)
	if err != nil {
		return Record{}, false, err
	}
	spec.InspectionRetention = s.InspectionRetention
	// One Profile can occur on several roles and as another role's backup.
	// Use a single verified snapshot even if the catalog changes mid-admission.
	profiles := map[string]task.Binding{spec.Binding.ProfileName: spec.Binding}
	resolve := func(name string) (task.Binding, error) {
		if b, ok := profiles[name]; ok && name != "" {
			return b, nil
		}
		b, err := s.catalog.ResolveProfile(ctx, namespace, name)
		if err != nil {
			return task.Binding{}, err
		}
		b, err = s.verifyBinding(ctx, namespace, b, spec.Policy)
		if err != nil {
			return task.Binding{}, err
		}
		profiles[name] = b
		return b, nil
	}
	spec.Fallback, err = s.freezeFallback(spec.Binding, spec.Fallback, resolve)
	if err != nil {
		return Record{}, false, err
	}
	spec.Roles = slices.Clone(spec.Roles)
	bindings := make(map[string]task.Binding, len(spec.Roles))
	for i, role := range spec.Roles {
		binding, err := resolve(role.ProfileName)
		if err != nil {
			return Record{}, false, err
		}
		spec.Roles[i].Fallback, err = s.freezeFallback(binding, role.Fallback, resolve)
		if err != nil {
			return Record{}, false, err
		}
		bindings[role.Name] = binding
	}

	id := "team-" + hashKey(namespace, key)
	repositories := make(map[string]task.RepositorySnapshot, len(input.Repositories))
	if len(input.Repositories) > 0 {
		if s.Repositories == nil {
			return Record{}, false, task.ErrInvalid
		}
		for _, name := range slices.Sorted(maps.Keys(input.Repositories)) {
			snapshot, resolveErr := s.Repositories.Resolve(ctx, namespace, input.Repositories[name])
			if resolveErr != nil {
				return Record{}, false, resolveErr
			}
			repositories[name] = snapshot
		}
	}
	var board *task.WorkBoard
	if input.WorkBoard != nil {
		value := *input.WorkBoard
		if _, ok := repositories[value.Repository]; !ok {
			return Record{}, false, task.ErrInvalid
		}
		if value.Path == "" {
			value.Path = ".tasks/" + id
		}
		if len(value.Path) > 1024 || value.Path == "." || path.IsAbs(value.Path) || path.Clean(value.Path) != value.Path || value.Path == ".." || strings.HasPrefix(value.Path, "../") || strings.ContainsAny(value.Path, "\\\x00") {
			return Record{}, false, task.ErrInvalid
		}
		for _, part := range strings.Split(value.Path, "/") {
			if part == ".git" {
				return Record{}, false, task.ErrInvalid
			}
		}
		board = &value
	}
	objective := input.Text
	if len(input.Acceptance) != 0 {
		objective += "\n\nCaller acceptance criteria:\n" + strings.Join(input.Acceptance, "\n")
	}
	if len(repositories) > 0 {
		objective += "\n\nAttached repositories are available by alias. Selected repositories are checked out under repos/<alias> with origin configured. Use ordinary Git to fetch, commit and push. Report the exact pushed commit and full remote ref in workflow_result. Available aliases: "
		for _, name := range slices.Sorted(maps.Keys(repositories)) {
			objective += name + " at " + repositories[name].Revision + "; "
		}
	}
	if board != nil && slices.Contains(input.Checkout, board.Repository) {
		objective += "\nShared work-board files belong in repos/" + board.Repository + "/" + board.Path + ". Commit and push them like other work. This folder does not control execution state."
	}
	now := time.Now().UTC()
	coordinatorID := memberID(id, "coordinator")
	spec.Repositories, err = task.SelectRepositories(repositories, input.Checkout, id, coordinatorID)
	if err != nil {
		return Record{}, false, err
	}
	if len(spec.Repositories) > 0 && !task.UsesSandbox(spec.Binding) {
		return Record{}, false, fmt.Errorf("%w: checked-out repositories require a self-hosted workspace", task.ErrInvalid)
	}

	coordinator := Member{
		ID: coordinatorID, Role: "coordinator", Text: coordinatorText(spec, objective), Workflow: spec,
		CreatedAt: now, State: task.Accepted, Attempt: 1, ExecutionID: executionID(coordinatorID, 1),
	}
	record := Record{
		ID: id, Namespace: namespace, WorkRevision: 1, State: "accepted", Workflow: spec, Text: input.Text,
		CreatedAt: now, UpdatedAt: now, Deadline: now.Add(spec.Timeout), Members: []Member{coordinator},
		Checkout: slices.Clone(input.Checkout), Repositories: repositories, WorkBoard: board, Acceptance: input.Acceptance, ExecutionBackend: "temporal",
		CallerIdentity: actor, FrozenBindings: bindings,
	}

	return s.store.Create(ctx, record, key, digest)
}

// verifyBinding applies the same compute and provider checks to every role.
func (s *Service) verifyBinding(ctx context.Context, namespace string, binding task.Binding, policy *task.Policy) (task.Binding, error) {
	if binding.Mode == task.CustomerManaged {
		if s.ExternalWorker == nil || s.ExternalWorker.Scope() == "" || s.InspectionRetention || binding.Provider != "openai" || binding.Pool != nil {
			return task.Binding{}, task.ErrInvalid
		}
		binding.WorkerScope = s.ExternalWorker.Scope()
	}
	if task.UsesSandbox(binding) {
		if s.DisableSandbox {
			return task.Binding{}, task.ErrInvalid
		}
		freezer, ok := s.catalog.(task.ComputeFreezer)
		if !ok || policy == nil {
			return task.Binding{}, task.ErrInvalid
		}
		if binding.TemplateUID == "" {
			var err error
			binding, err = freezer.FreezeCompute(ctx, namespace, binding)
			if err != nil {
				return task.Binding{}, err
			}
		}
	}
	if binding.Pool == nil {
		verified, err := s.runtime.Verify(ctx, binding)
		if err != nil {
			return task.Binding{}, err
		}
		if binding.Mode == task.CustomerManaged {
			cp, ok := s.runtime.(task.CapabilityProvider)
			if !ok || !cp.Capabilities(verified).CustomerManaged || !cp.Capabilities(verified).Cancellation || cp.Capabilities(verified).Queue || verified.WorkerScope != binding.WorkerScope {
				return task.Binding{}, task.ErrInvalid
			}
		}
		return verified, nil
	}
	entries := binding.Pool.Entries
	if binding.Provider != "anthropic" || !task.UsesSandbox(binding) || len(entries) < 2 || len(entries) > 8 || entries[0] != binding.PoolEntry() {
		return task.Binding{}, task.ErrInvalid
	}
	binding.Pool = nil
	verified := &task.EnvironmentPool{}
	for _, entry := range entries {
		option, err := s.runtime.Verify(ctx, binding.WithEnvironment(entry))
		if err != nil {
			return task.Binding{}, err
		}
		if option.EnvironmentID != entry.ID || option.QueueScope == "" || option.RuntimeScope == "" || option.AgentVersion < 1 {
			return task.Binding{}, task.ErrInvalid
		}
		if binding.AgentVersion == 0 {
			binding.AgentVersion = option.AgentVersion
		}
		if binding.AgentVersion != option.AgentVersion {
			return task.Binding{}, task.ErrConflict
		}
		verified.Entries = append(verified.Entries, option.PoolEntry())
	}
	binding.Pool = verified
	return binding.WithEnvironment(verified.Entries[0]), nil
}

// Get returns current graph state; transport views must redact provider snapshots.
func (s *Service) Get(ctx context.Context, namespace, id string) (Record, error) {
	return s.store.Get(ctx, namespace, id)
}

// GetResult returns immutable evidence scoped to this namespace and task.
func (s *Service) GetResult(ctx context.Context, namespace, id, resultID string) (Result, error) {
	return s.store.Result(ctx, namespace, id, resultID)
}

func validateSpec(spec task.Workflow) error {
	if spec.Timeout <= 0 || len(task.Outputs(spec)) == 0 {
		return task.ErrInvalid
	}
	return nil
}

func coordinatorText(spec task.Workflow, text string) string {
	recipes := slices.Clone(spec.Roles)
	for i := range recipes {
		recipes[i].Fallback = nil
	}
	roles, _ := json.Marshal(recipes)
	work, _ := json.Marshal(spec.RequiredWork)
	return text + "\n\nYou coordinate this declared team. Delegate through workflow_delegate, inspect workflow_status, read exact saved evidence with workflow_read_result, and use workflow_message for peer coordination. Do not rely on provider-internal subagents to fulfill declared work.\nAvailable role recipes: " + string(roles) + "\nRequired work keys and roles: " + string(work) + "\nSave reviewable drafts with workflow_result complete_task:false. To finish, submit workflow_result complete_task:true with declared outputs, exact remote commits and references to saved results. Success requires all required work and accepted assignments to be accounted for."
}

func memberID(parent, identity string) string {
	return "member-" + hash([]string{parent, identity})[:32]
}
func hash(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func validText(text string) bool {
	return strings.TrimSpace(text) != "" && len(text) <= task.MaxTextBytes && utf8.ValidString(text)
}
func validKey(key string) bool {
	if len(key) == 0 || len(key) > 128 {
		return false
	}
	for _, r := range key {
		if r < 33 || r > 126 {
			return false
		}
	}
	return true
}

func hashKey(namespace, key string) string {
	sum := sha256.Sum256([]byte(namespace + "\x00" + key))
	return hex.EncodeToString(sum[:])
}
