// Package kube implements Kubernetes-backed task dependencies.
package kube

import (
	"context"
	"fmt"
	"path"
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
	resolved.Instructions = spec.Instructions
	resolved.OutputKinds = outputs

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
		resolved.Roles = append(resolved.Roles, task.Role{
			Name: role.Name, ProfileName: role.ProfileRef.Name, Instructions: role.Instructions,
			OutputKinds: outputs, DependsOn: slices.Clone(role.DependsOn), DelegateRoles: slices.Clone(role.DelegateRoles),
			CloseAfterResult: role.CloseAfterResult,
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
	profile, err := c.readProfile(ctx, namespace, name)
	if err != nil {
		return task.Binding{}, err
	}
	binding, err := profileBinding(&profile)
	if err != nil {
		return task.Binding{}, err
	}
	agent, environment := &catalogv1.Agent{}, &catalogv1.Environment{}
	agentSpec, environmentSpec := &agent.Spec, &environment.Spec
	if err := c.read(ctx, namespace, profile.Spec.AgentRef.Name, "agent", agent); err != nil {
		return task.Binding{}, err
	}
	if err := c.read(ctx, namespace, profile.Spec.EnvironmentRef.Name, "environment", environment); err != nil {
		return task.Binding{}, err
	}
	agentProvider, agentKnown := providerID(agentSpec.Provider)
	environmentProvider, environmentKnown := providerID(environmentSpec.Provider)
	if !agentKnown || !environmentKnown || agentProvider != environmentProvider {
		return task.Binding{}, fmt.Errorf("%w: agent and environment use different providers", task.ErrInvalid)
	}
	binding.Provider = agentProvider
	if binding.Provider == openAIProvider && environmentSpec.Source.SelfHosted != task.IsSelfHosted(binding) {
		return task.Binding{}, fmt.Errorf("%w: OpenAI environment source and profile mode do not match", task.ErrInvalid)
	}
	agentSource, err := resolveSource(*agentSpec, false)
	if err != nil {
		return task.Binding{}, err
	}
	environmentSource, err := resolveSource(*environmentSpec, true)
	if err != nil {
		return task.Binding{}, err
	}
	binding.AgentID = agentSource
	binding.EnvironmentID = environmentSource
	binding.AgentUID, binding.AgentGeneration = string(agent.GetUID()), agent.GetGeneration()
	binding.EnvironmentUID, binding.EnvironmentGeneration = string(environment.GetUID()), environment.GetGeneration()
	if len(profile.Spec.EnvironmentPool) > 0 {
		if binding.Provider != anthropicProvider || !task.IsSelfHosted(binding) || len(profile.Spec.EnvironmentPool) > 7 {
			return task.Binding{}, fmt.Errorf("%w: environmentPool requires self-hosted Anthropic and at most seven standbys", task.ErrInvalid)
		}
		pool := &task.EnvironmentPool{Entries: []task.PoolEntry{binding.PoolEntry()}}
		for _, candidate := range profile.Spec.EnvironmentPool {
			var env catalogv1.Environment
			if err := c.read(ctx, namespace, candidate.EnvironmentRef.Name, "pool environment", &env); err != nil {
				return task.Binding{}, err
			}
			id, err := resolveSource(env.Spec, true)
			provider, _ := providerID(env.Spec.Provider)
			ref := task.SecretReference(candidate.CredentialRef)
			if err != nil || provider != anthropicProvider || id == "" || len(validation.IsDNS1123Subdomain(ref.Name)) != 0 || len(validation.IsConfigMapKey(ref.Key)) != 0 {
				return task.Binding{}, fmt.Errorf("%w: invalid environmentPool entry", task.ErrInvalid)
			}
			for _, prior := range pool.Entries {
				if prior.ID == id || prior.CredentialRef == ref {
					return task.Binding{}, fmt.Errorf("%w: duplicate native environment or credential reference", task.ErrInvalid)
				}
			}
			pool.Entries = append(pool.Entries, task.PoolEntry{ID: id, UID: string(env.UID), Generation: env.Generation, CredentialRef: ref})
		}
		binding.Pool = pool
	}
	if task.IsSelfHosted(binding) {
		return c.FreezeCompute(ctx, namespace, binding)
	}
	return binding, nil
}

func (c *Catalog) readProfile(ctx context.Context, namespace, name string) (catalogv1.Profile, error) {
	var profile catalogv1.Profile
	if err := c.read(ctx, namespace, name, "profile", &profile); err != nil {
		return catalogv1.Profile{}, err
	}
	if profile.Spec.RemovedTimeoutSeconds != nil || profile.Spec.RemovedSpendControl != nil {
		return catalogv1.Profile{}, fmt.Errorf("%w: profile contains removed session fields", task.ErrInvalid)
	}
	return profile, nil
}

func profileBinding(profile *catalogv1.Profile) (task.Binding, error) {
	spec := profile.Spec
	mode := spec.Mode
	if mode == "" {
		mode = task.SelfHosted
	}
	review, reviewValid := reviewValue(spec.Review)
	containerSize, sizeValid := containerSizeValue(spec.ContainerSize)
	if !reviewValid || !sizeValid || (mode != task.Hosted && mode != task.SelfHosted) ||
		(mode == task.SelfHosted) != (spec.Sandbox != nil) ||
		strings.TrimSpace(spec.Account) == "" {
		return task.Binding{}, fmt.Errorf("%w: profile configuration", task.ErrInvalid)
	}
	binding := task.Binding{
		Mode: mode, Account: spec.Account, Review: review, ContainerSize: containerSize,
		ProfileName: profile.Name, ProfileUID: string(profile.UID), ProfileGeneration: profile.Generation,
	}
	if sandbox := spec.Sandbox; sandbox != nil {
		dir := sandbox.WorkingDirectory
		if dir == "" {
			dir = "/workspace"
		}
		if len(validation.IsDNS1123Subdomain(sandbox.TemplateRef.Name)) != 0 ||
			len(validation.IsDNS1123Label(sandbox.ContainerName)) != 0 ||
			len(validation.IsDNS1123Subdomain(sandbox.CredentialRef.Name)) != 0 ||
			len(validation.IsConfigMapKey(sandbox.CredentialRef.Key)) != 0 ||
			!path.IsAbs(dir) || path.Clean(dir) != dir {
			return task.Binding{}, fmt.Errorf("%w: profile sandbox", task.ErrInvalid)
		}
		binding.TemplateName, binding.ContainerName, binding.WorkingDirectory = sandbox.TemplateRef.Name, sandbox.ContainerName, dir
		binding.CredentialRef = task.SecretReference(sandbox.CredentialRef)
	}
	return binding, nil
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
