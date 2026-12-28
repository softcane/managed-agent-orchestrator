// Package kube implements Kubernetes-backed task dependencies.
package kube

import (
	"context"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	anthropicProvider = "anthropic"
	openAIProvider    = "openai"
)

// Catalog resolves namespace-local configuration into immutable assignment snapshots.
type Catalog struct {
	reader client.Reader
	// DisableSandbox rejects managed Profiles before SandboxTemplate discovery or reads.
	DisableSandbox bool
}

// NewCatalog creates a reader for namespace-local, direct-ID catalog resources.
func NewCatalog(reader client.Reader) *Catalog {
	return &Catalog{reader: reader}
}

// Resolve reads the declared workflow and captures its coordinator binding and role recipes.
func (c *Catalog) Resolve(ctx context.Context, namespace, name string) (task.Workflow, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 {
		return task.Workflow{}, fmt.Errorf("%w: namespace", task.ErrInvalid)
	}
	workflowSpec, resolved, err := c.readWorkflow(ctx, namespace, name)
	if err != nil {
		return task.Workflow{}, err
	}
	spec := workflowSpec.Coordinator
	outputs, err := parseRoleSpec(spec)
	if err != nil {
		return task.Workflow{}, err
	}
	fallback, err := parseFallback(spec)
	if err != nil {
		return task.Workflow{}, err
	}
	resolved.Instructions = spec.Instructions
	resolved.OutputKinds = outputs
	resolved.Fallback = fallback

	if err := copyTeam(workflowSpec, &resolved); err != nil {
		return task.Workflow{}, err
	}
	binding, err := c.ResolveProfile(ctx, namespace, spec.ProfileRef.Name)
	if err != nil {
		return task.Workflow{}, err
	}
	resolved.Binding = binding
	resolved.Policy = &task.Policy{
		RequireSavedPlan:         true,
		RequireIndependentReview: workflowSpec.ReviewRequired,
	}
	return resolved, nil
}

func (c *Catalog) readWorkflow(ctx context.Context, namespace, name string) (catalogv1.WorkflowTemplateSpec, task.Workflow, error) {
	var workflow catalogv1.WorkflowTemplate
	if err := c.read(ctx, namespace, name, "workflow template", &workflow); err != nil {
		return workflow.Spec, task.Workflow{}, err
	}
	timeout, err := time.ParseDuration(workflow.Spec.Timeout)
	if err != nil || timeout <= 0 {
		return catalogv1.WorkflowTemplateSpec{}, task.Workflow{}, fmt.Errorf("%w: workflow timeout must be a positive duration", task.ErrInvalid)
	}
	if workflow.Spec.RemovedDurable != nil || workflow.Spec.RemovedLimits != nil {
		return catalogv1.WorkflowTemplateSpec{}, task.Workflow{}, fmt.Errorf("%w: workflow template still contains retired policy fields", task.ErrInvalid)
	}
	return workflow.Spec, task.Workflow{
		Name: workflow.Name, UID: string(workflow.UID), Generation: workflow.Generation,
		Timeout: timeout,
	}, nil
}

func parseRoleSpec(spec catalogv1.CoordinatorSpec) (map[string]string, error) {
	if len(validation.IsDNS1123Subdomain(spec.ProfileRef.Name)) != 0 ||
		len(spec.OutputKinds) == 0 || len(spec.OutputKinds) > 8 || strings.TrimSpace(spec.Instructions) == "" {
		return nil, fmt.Errorf("%w: role must specify a profile, instructions and at least one output", task.ErrInvalid)
	}
	outputs := make(map[string]string, len(spec.OutputKinds))
	for output, kind := range spec.OutputKinds {
		value, valid := outputKindValue(kind)
		if len(validation.IsDNS1123Label(output)) != 0 || !valid {
			return nil, fmt.Errorf("%w: workflow output", task.ErrInvalid)
		}
		outputs[output] = value
	}
	return outputs, nil
}

func outputKindValue(kind catalogv1.OutputKind) (string, bool) {
	switch kind {
	case "Text":
		return "text", true
	case "JSON":
		return "json", true
	case "Patch":
		return "patch", true
	default:
		return "", false
	}
}

func parseFallback(spec catalogv1.CoordinatorSpec) (*task.Fallback, error) {
	policy := spec.Fallback
	if policy == nil {
		return nil, nil
	}
	if name := policy.ProfileRef.Name; len(validation.IsDNS1123Subdomain(name)) != 0 ||
		name == spec.ProfileRef.Name || policy.MaxAttempts < 2 || policy.MaxAttempts > 8 ||
		policy.Allow == nil || len(policy.Allow) > 4 {
		return nil, fmt.Errorf("%w: fallback policy", task.ErrInvalid)
	}

	allow := make([]string, 0, len(policy.Allow))
	for _, class := range policy.Allow {
		switch class {
		case "Input", "Results", "Messages", "Workspace":
		default:
			return nil, fmt.Errorf("%w: fallback data class", task.ErrInvalid)
		}
		if slices.Contains(allow, string(class)) {
			return nil, fmt.Errorf("%w: duplicate fallback data class", task.ErrInvalid)
		}
		allow = append(allow, string(class))
	}
	if policy.ResultNames != nil && (!slices.Contains(allow, "Results") || len(policy.ResultNames) == 0 || len(policy.ResultNames) > 8) {
		return nil, fmt.Errorf("%w: fallback result names require Results permission", task.ErrInvalid)
	}
	for i, name := range policy.ResultNames {
		if len(validation.IsDNS1123Label(name)) != 0 || slices.Contains(policy.ResultNames[:i], name) {
			return nil, fmt.Errorf("%w: invalid or duplicate fallback result name", task.ErrInvalid)
		}
	}
	return &task.Fallback{
		ProfileName: policy.ProfileRef.Name, MaxAttempts: policy.MaxAttempts, Allow: allow,
		ResultNames: slices.Clone(policy.ResultNames),
	}, nil
}

func copyTeam(spec catalogv1.WorkflowTemplateSpec, resolved *task.Workflow) error {
	roles := make(map[string]catalogv1.RoleSpec, len(spec.Roles))
	for _, role := range spec.Roles {
		_, duplicate := roles[role.Name]
		if duplicate || role.Name == "coordinator" || len(validation.IsDNS1123Label(role.Name)) != 0 {
			return fmt.Errorf("%w: workflow role name must be unique and must not be coordinator", task.ErrInvalid)
		}
		roles[role.Name] = role
	}
	for _, role := range spec.Roles {
		for _, target := range slices.Concat(role.DependsOn, role.DelegateRoles) {
			if _, exists := roles[target]; !exists {
				return fmt.Errorf("%w: unknown dependency or delegation target", task.ErrInvalid)
			}
		}
		outputs, err := parseRoleSpec(role.CoordinatorSpec)
		if err != nil {
			return err
		}
		fallback, err := parseFallback(role.CoordinatorSpec)
		if err != nil {
			return err
		}
		resolved.Roles = append(resolved.Roles, task.Role{
			Name: role.Name, ProfileName: role.ProfileRef.Name, Instructions: role.Instructions,
			OutputKinds: outputs, DependsOn: slices.Clone(role.DependsOn), DelegateRoles: slices.Clone(role.DelegateRoles),
			CloseAfterResult: role.CloseAfterResult, Fallback: fallback,
		})
	}
	if err := validateDependencies(roles); err != nil {
		return err
	}
	keys := make(map[string]struct{}, len(spec.RequiredWork))
	for _, item := range spec.RequiredWork {
		_, roleExists := roles[item.Role]
		_, duplicate := keys[item.Key]
		if !roleExists || duplicate || len(validation.IsDNS1123Label(item.Key)) != 0 {
			return fmt.Errorf("%w: required work must have a unique key and known role", task.ErrInvalid)
		}
		keys[item.Key] = struct{}{}
		resolved.RequiredWork = append(resolved.RequiredWork, task.WorkItem(item))
	}
	return nil
}

func validateDependencies(roles map[string]catalogv1.RoleSpec) error {
	visiting := make(map[string]bool, len(roles))
	done := make(map[string]bool, len(roles))
	var visit func(string) bool
	visit = func(role string) bool {
		if visiting[role] {
			return false
		}
		if done[role] {
			return true
		}
		visiting[role] = true
		for _, dependency := range roles[role].DependsOn {
			if !visit(dependency) {
				return false
			}
		}
		visiting[role] = false
		done[role] = true
		return true
	}
	for role := range roles {
		if !visit(role) {
			return fmt.Errorf("%w: cyclic role dependencies", task.ErrInvalid)
		}
	}
	return nil
}

// ResolveProfile resolves and freezes a profile without accessing any provider endpoint.
func (c *Catalog) ResolveProfile(ctx context.Context, namespace, name string) (task.Binding, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 {
		return task.Binding{}, fmt.Errorf("%w: namespace", task.ErrInvalid)
	}
	var profile catalogv1.Profile
	if err := c.read(ctx, namespace, name, "profile", &profile); err != nil {
		return task.Binding{}, err
	}
	binding, err := profileBinding(&profile)
	if err != nil {
		return task.Binding{}, err
	}
	if task.UsesSandbox(binding) {
		if c.DisableSandbox {
			return task.Binding{}, fmt.Errorf("%w: managed Sandbox compute is disabled", task.ErrInvalid)
		}
		return c.FreezeCompute(ctx, namespace, binding)
	}
	return binding, nil
}

var accountAlias = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func profileBinding(profile *catalogv1.Profile) (task.Binding, error) {
	spec := profile.Spec
	provider, providerValid := providerID(spec.Provider)
	review, reviewValid := reviewValue(spec.Review)
	containerSize, sizeValid := containerSizeValue(spec.ContainerSize)
	mode := spec.Mode
	environmentRequired := provider == anthropicProvider || mode == task.ProviderHosted
	if spec.RemovedTimeoutSeconds != nil || spec.RemovedSpendControl != nil ||
		!providerValid || !reviewValid || !sizeValid ||
		(mode != task.ProviderHosted && mode != task.OrchestratorManaged && mode != task.CustomerManaged) ||
		(mode == task.OrchestratorManaged) != (spec.Sandbox != nil) ||
		(mode == task.CustomerManaged && provider != openAIProvider) ||
		!validNativeID(string(spec.AgentID)) || !accountAlias.MatchString(spec.Account) ||
		(spec.ContainerSize != "" && (provider != openAIProvider || mode != task.ProviderHosted)) ||
		(spec.Review == "AutoReview" && provider != openAIProvider) ||
		(environmentRequired && !validNativeID(string(spec.EnvironmentID))) ||
		(!environmentRequired && spec.EnvironmentID != "") {
		return task.Binding{}, fmt.Errorf("%w: profile configuration", task.ErrInvalid)
	}
	binding := task.Binding{
		Provider: provider, Mode: mode, Account: spec.Account, Review: review, ContainerSize: containerSize,
		AgentID: string(spec.AgentID), EnvironmentID: string(spec.EnvironmentID),
		ProfileName: profile.Name, ProfileUID: string(profile.UID), ProfileGeneration: profile.Generation,
	}
	if mode == task.CustomerManaged {
		binding.WorkingDirectory = "/workspace"
	}
	if sandbox := spec.Sandbox; sandbox != nil {
		dir := sandbox.WorkingDirectory
		if dir == "" {
			dir = "/workspace"
		}
		if len(validation.IsDNS1123Subdomain(sandbox.TemplateRef.Name)) != 0 ||
			len(validation.IsDNS1123Label(sandbox.ContainerName)) != 0 ||
			!validCredentialRef(sandbox.CredentialRef) ||
			len(dir) > 4096 || !path.IsAbs(dir) || path.Clean(dir) != dir {
			return task.Binding{}, fmt.Errorf("%w: profile sandbox", task.ErrInvalid)
		}
		binding.TemplateName, binding.ContainerName, binding.WorkingDirectory = sandbox.TemplateRef.Name, sandbox.ContainerName, dir
		binding.CredentialRef = task.SecretReference(sandbox.CredentialRef)
	}
	if spec.EnvironmentPool != nil {
		if provider != anthropicProvider || mode != task.OrchestratorManaged || len(spec.EnvironmentPool) == 0 || len(spec.EnvironmentPool) > 7 {
			return task.Binding{}, fmt.Errorf("%w: environmentPool requires OrchestratorManaged Anthropic and one to seven standbys", task.ErrInvalid)
		}
		pool, err := environmentPool(binding.PoolEntry(), spec.EnvironmentPool)
		if err != nil {
			return task.Binding{}, err
		}
		binding.Pool = pool
	}
	return binding, nil
}

func environmentPool(primary task.PoolEntry, standbys []catalogv1.PoolEnvironment) (*task.EnvironmentPool, error) {
	entries := make([]task.PoolEntry, 1, len(standbys)+1)
	entries[0] = primary
	for _, candidate := range standbys {
		id := string(candidate.EnvironmentID)
		if !validNativeID(id) || !validCredentialRef(candidate.CredentialRef) {
			return nil, fmt.Errorf("%w: invalid environmentPool entry", task.ErrInvalid)
		}
		ref := task.SecretReference(candidate.CredentialRef)
		for _, prior := range entries {
			if prior.ID == id || prior.CredentialRef == ref {
				return nil, fmt.Errorf("%w: duplicate native environment or credential reference", task.ErrInvalid)
			}
		}
		entries = append(entries, task.PoolEntry{ID: id, CredentialRef: ref})
	}
	return &task.EnvironmentPool{Entries: entries}, nil
}

func validCredentialRef(ref catalogv1.SecretReference) bool {
	return len(validation.IsDNS1123Subdomain(ref.Name)) == 0 && len(validation.IsConfigMapKey(ref.Key)) == 0
}

func reviewValue(value string) (string, bool) {
	switch value {
	case "":
		return "", true
	case "None":
		return "none", true
	case "AutoReview":
		return "auto_review", true
	default:
		return "", false
	}
}

func containerSizeValue(value string) (string, bool) {
	switch value {
	case "":
		return "", true
	case "Small":
		return "small", true
	case "Medium":
		return "medium", true
	case "Large":
		return "large", true
	default:
		return "", false
	}
}

func (c *Catalog) read(ctx context.Context, namespace, name, kind string, obj client.Object) error {
	if len(validation.IsDNS1123Subdomain(name)) != 0 {
		return fmt.Errorf("%w: %s reference", task.ErrInvalid, kind)
	}
	err := c.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj)
	switch {
	case apierrors.IsNotFound(err):
		return fmt.Errorf("%w: %s", task.ErrNotFound, kind)
	case err != nil:
		return fmt.Errorf("%w: read %s", task.ErrUnavailable, kind)
	case obj.GetDeletionTimestamp() != nil || obj.GetUID() == "" || obj.GetGeneration() < 1:
		return fmt.Errorf("%w: %s has no active identity", task.ErrConflict, kind)
	default:
		return nil
	}
}

var _ task.ProfileCatalog = (*Catalog)(nil)
