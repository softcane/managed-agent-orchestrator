package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupVersion identifies the served catalog API.
var GroupVersion = schema.GroupVersion{Group: "orchestration.softcane.io", Version: "v1alpha1"}

// AddToScheme registers the catalog resources.
func AddToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion,
		&Agent{}, &AgentList{}, &Environment{}, &EnvironmentList{},
		&Profile{}, &ProfileList{}, &WorkflowTemplate{}, &WorkflowTemplateList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

// LocalReference identifies a resource in the same namespace.
type LocalReference struct {
	// Name is the name of the referenced object in this object's namespace.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`
}

// NativeSource selects an existing native resource or per-session OpenAI compute.
// +kubebuilder:validation:XValidation:rule="!has(self.resourceRef)",message="resourceRef was removed; supply the native provider id"
// +kubebuilder:validation:XValidation:rule="(has(self.id) ? 1 : 0) + (has(self.selfHosted) && self.selfHosted ? 1 : 0) == 1",message="exactly one of id or selfHosted must be selected"
// +kubebuilder:validation:XValidation:rule="!has(self.selfHosted) || self.selfHosted",message="selfHosted must be true when present"
type NativeSource struct {
	// Reject removed input before Kubernetes can silently prune it.
	// +optional
	RemovedResourceRef *runtime.RawExtension `json:"resourceRef,omitempty"`
	// ID is the identifier of an existing resource in the native provider.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^\S+$`
	// +optional
	ID string `json:"id,omitempty"`
	// SelfHosted requests a new per-session OpenAI environment instead of an existing one.
	// +optional
	SelfHosted bool `json:"selfHosted,omitempty"`
}

// CatalogSpec selects a provider and an existing resource.
type CatalogSpec struct {
	// Provider identifies the native API that owns the selected resource.
	// +kubebuilder:validation:Enum=Anthropic;OpenAI
	Provider string `json:"provider"`
	// Source selects exactly one existing ID or a self-hosted environment.
	Source NativeSource `json:"source"`
}

// SecretReference selects a same-namespace Secret key.
type SecretReference struct {
	// Name is the Secret name in this object's namespace.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`
	// Key selects one entry in the Secret.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9._-]+$`
	Key string `json:"key"`
}

// SandboxSpec selects the dedicated worker configuration.
type SandboxSpec struct {
	// TemplateRef selects a same-namespace Agent Sandbox template.
	TemplateRef LocalReference `json:"templateRef"`
	// ContainerName identifies the connector container in the template.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	ContainerName string `json:"containerName"`
	// WorkingDirectory is the clean absolute path used by the connector.
	// +kubebuilder:default="/workspace"
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:Pattern=`^/`
	// +kubebuilder:validation:XValidation:rule="self == '/' || (!self.endsWith('/') && !self.contains('//') && !self.matches('(^|/)[.][.]?(/|$)'))",message="working directory must be a clean absolute path"
	// +optional
	WorkingDirectory string `json:"workingDirectory,omitempty"`
	// CredentialRef selects the same-namespace Secret key for the connector.
	CredentialRef SecretReference `json:"credentialRef"`
}

// Agent references a provider agent managed outside this orchestrator.
// +kubebuilder:validation:XValidation:rule="!has(self.spec.source.selfHosted)",message="agents require an existing agent source"
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:storageversion
type Agent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              CatalogSpec `json:"spec"`
}

// AgentList holds a list of catalog agents.
// +kubebuilder:object:root=true
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Agent `json:"items"`
}

// Environment selects reusable or per-session provider compute.
// +kubebuilder:validation:XValidation:rule="!has(self.spec.source.selfHosted) || self.spec.provider == 'OpenAI'",message="only OpenAI supports per-session self-hosted environments"
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:storageversion
type Environment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              CatalogSpec `json:"spec"`
}

// EnvironmentList holds a list of catalog environments.
// +kubebuilder:object:root=true
type EnvironmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Environment `json:"items"`
}

// PoolEnvironment pairs a standby environment with its own connector credential.
type PoolEnvironment struct {
	// EnvironmentRef names an Anthropic Environment in this namespace.
	EnvironmentRef LocalReference `json:"environmentRef"`
	// CredentialRef selects the corresponding environment key in this namespace.
	CredentialRef SecretReference `json:"credentialRef"`
}

// ProfileSpec pairs catalog resources with a provider account and compute settings.
// +kubebuilder:validation:XValidation:rule="!has(self.environmentPool) || ((!has(self.mode) || self.mode == 'SelfHosted') && self.environmentPool.all(e, e.environmentRef.name != self.environmentRef.name))",message="a pool requires self-hosted mode and distinct standby environments"
// +kubebuilder:validation:XValidation:rule="(!has(self.mode) || self.mode == 'SelfHosted') == has(self.sandbox)",message="SelfHosted requires sandbox and Hosted forbids it"
// +kubebuilder:validation:XValidation:rule="!has(self.timeoutSeconds) && !has(self.spendControl)",message="Profile timeoutSeconds and spendControl were removed"
type ProfileSpec struct {
	// AgentRef selects the provider agent in this namespace.
	AgentRef LocalReference `json:"agentRef"`
	// EnvironmentRef selects the provider environment in this namespace.
	EnvironmentRef LocalReference `json:"environmentRef"`
	// EnvironmentPool lists additional self-hosted Anthropic environments in
	// preference order. The primary environmentRef is tried first.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=7
	EnvironmentPool []PoolEnvironment `json:"environmentPool,omitempty"`
	// Account names a provider account configured in the orchestrator deployment.
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^\S+$`
	Account string `json:"account"`
	// Mode selects hosted sessions or dedicated self-hosted compute.
	// +kubebuilder:default=SelfHosted
	// +kubebuilder:validation:Enum=Hosted;SelfHosted
	// +optional
	Mode string `json:"mode,omitempty"`
	// Sandbox configures dedicated compute when mode is SelfHosted.
	// +optional
	Sandbox *SandboxSpec `json:"sandbox,omitempty"`
	// Review selects the provider's review behavior for submitted work.
	// +kubebuilder:validation:Enum=None;AutoReview
	// +optional
	Review string `json:"review,omitempty"`
	// ContainerSize selects the provider's self-hosted container size.
	// +kubebuilder:validation:Enum=Small;Medium;Large
	// +optional
	ContainerSize string `json:"containerSize,omitempty"`
	// These schema guards reject removed fields before Kubernetes can prune them.
	// +optional
	RemovedTimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
	// +optional
	RemovedSpendControl *runtime.RawExtension `json:"spendControl,omitempty"`
}

// Profile selects a provider binding and dedicated compute policy.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:storageversion
type Profile struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ProfileSpec `json:"spec"`
}

// ProfileList holds a list of profiles.
// +kubebuilder:object:root=true
type ProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Profile `json:"items"`
}

// OutputKind determines how the submitted result is validated.
// +kubebuilder:validation:Enum=Text;JSON;Patch
type OutputKind string

// CoordinatorSpec configures the profile, instructions, and required output.
type CoordinatorSpec struct {
	// ProfileRef selects the provider binding in this namespace.
	ProfileRef LocalReference `json:"profileRef"`
	// Instructions describe the work assigned to this participant.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=8192
	Instructions string `json:"instructions"`
	// OutputKinds maps each required result name to its validation kind.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=8
	// +kubebuilder:validation:XValidation:rule="self.all(name, name.size() <= 63 && name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'))",message="output name must be a DNS label"
	OutputKinds map[string]OutputKind `json:"outputKinds"`
}

// RoleSpec defines a reusable assignment recipe within a workflow.
type RoleSpec struct {
	// Name uniquely identifies this role within the workflow template.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name            string `json:"name"`
	CoordinatorSpec `json:",inline"`
	// DependsOn names roles whose results must be available before this role starts.
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	DependsOn []string `json:"dependsOn,omitempty"`
	// DelegateRoles names roles that this role may delegate work to.
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	DelegateRoles []string `json:"delegateRoles,omitempty"`
	// CloseAfterResult releases the worker session after its terminal result is acknowledged.
	// +kubebuilder:default=false
	// +optional
	CloseAfterResult bool `json:"closeAfterResult,omitempty"`
}

// WorkItem declares work to account for before accepting task completion.
type WorkItem struct {
	// Key uniquely identifies this required work item within the template.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Key string `json:"key"`
	// Role names the participant responsible for this work item.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Role string `json:"role"`
}

// WorkflowTemplateSpec defines a task deadline and its assignment recipes.
// +kubebuilder:validation:XValidation:rule="!has(self.durable) && !has(self.limits)",message="WorkflowTemplate durable and limits were removed"
// +kubebuilder:validation:XValidation:rule="!has(self.roles) || self.roles.all(role, role.name != 'coordinator')",message="coordinator is reserved as a role name"
// +kubebuilder:validation:XValidation:rule="!has(self.roles) || self.roles.all(role, (!has(role.dependsOn) || role.dependsOn.all(name, self.roles.exists(target, target.name == name))) && (!has(role.delegateRoles) || role.delegateRoles.all(name, self.roles.exists(target, target.name == name))))",message="dependencies and delegation targets must name declared roles"
// +kubebuilder:validation:XValidation:rule="!has(self.requiredWork) || (has(self.roles) && self.requiredWork.all(item, self.roles.exists(role, role.name == item.role)))",message="required work must name a declared role"
type WorkflowTemplateSpec struct {
	// ReviewRequired selects whether repository delivery needs another assigned member's approval.
	// This is required so repository attachment never silently chooses team structure.
	ReviewRequired bool `json:"reviewRequired"`

	// Timeout is a positive Go duration measured from task acceptance, including queueing, pauses, and waits.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="timeout must be a positive Go duration"
	Timeout string `json:"timeout"`
	// Coordinator declares the lead participant and its required results.
	Coordinator CoordinatorSpec `json:"coordinator"`
	// Roles declares the named participants that may receive delegated work.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Roles []RoleSpec `json:"roles,omitempty"`
	// RequiredWork declares work items that must be accounted for before completion.
	// +listType=map
	// +listMapKey=key
	// +kubebuilder:validation:MaxItems=1000
	// +optional
	RequiredWork []WorkItem `json:"requiredWork,omitempty"`
	// +optional
	RemovedLimits *runtime.RawExtension `json:"limits,omitempty"`
	// +optional
	RemovedDurable *runtime.RawExtension `json:"durable,omitempty"`
}

// WorkflowTemplate declares the team and results for a task.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:storageversion
type WorkflowTemplate struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              WorkflowTemplateSpec `json:"spec"`
}

// WorkflowTemplateList holds a list of workflow templates.
// +kubebuilder:object:root=true
type WorkflowTemplateList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WorkflowTemplate `json:"items"`
}
