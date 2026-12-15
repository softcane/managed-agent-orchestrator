package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// FreezeCompute captures an approved source template identity after validating
// the exact object read. Compute and the startup gate recheck the frozen identity.
func (c *Catalog) FreezeCompute(ctx context.Context, namespace string, binding task.Binding) (task.Binding, error) {
	template := &unstructured.Unstructured{}
	template.SetGroupVersionKind(schema.GroupVersionKind{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Kind: "SandboxTemplate"})
	if err := c.read(ctx, namespace, binding.TemplateName, "sandbox template", template); err != nil {
		return task.Binding{}, err
	}
	if err := validateMediatedTemplate(template, binding.ContainerName); err != nil {
		return task.Binding{}, err
	}
	binding.TemplateUID = string(template.GetUID())
	binding.TemplateGeneration = template.GetGeneration()
	snapshot, err := json.Marshal(template.Object["spec"])
	if err != nil {
		return task.Binding{}, fmt.Errorf("%w: sandbox template snapshot", task.ErrInvalid)
	}
	binding.TemplateSpec = string(snapshot)
	return binding, nil
}

func validateMediatedTemplate(template *unstructured.Unstructured, containerName string) error {
	invalid := func() error {
		return fmt.Errorf("%w: sandbox template does not enforce mediated execution", task.ErrInvalid)
	}
	management, _, _ := unstructured.NestedString(template.Object, "spec", "networkPolicyManagement")
	policyMap, found, err := unstructured.NestedMap(template.Object, "spec", "networkPolicy")
	if err != nil || !found || management != "Managed" {
		return invalid()
	}
	var policy networkingv1.NetworkPolicySpec
	if runtime.DefaultUnstructuredConverter.FromUnstructured(policyMap, &policy) != nil {
		return invalid()
	}
	// Every egress rule must name a destination; empty or universal rules would
	// bypass mediation. Operators must separately qualify actual CNI enforcement.
	for _, rule := range policy.Egress {
		if len(rule.To) == 0 {
			return invalid()
		}
		for _, peer := range rule.To {
			if peer.IPBlock != nil {
				prefix, err := netip.ParsePrefix(peer.IPBlock.CIDR)
				if err != nil || prefix.Bits() == 0 {
					return invalid()
				}
			} else if (peer.PodSelector == nil || len(peer.PodSelector.MatchLabels)+len(peer.PodSelector.MatchExpressions) == 0) &&
				(peer.NamespaceSelector == nil || len(peer.NamespaceSelector.MatchLabels)+len(peer.NamespaceSelector.MatchExpressions) == 0) {
				return invalid()
			}
		}
	}
	podMap, found, err := unstructured.NestedMap(template.Object, "spec", "podTemplate", "spec")
	if err != nil || !found {
		return invalid()
	}
	var pod corev1.PodSpec
	if runtime.DefaultUnstructuredConverter.FromUnstructured(podMap, &pod) != nil {
		return invalid()
	}
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken || pod.HostNetwork || pod.HostPID || pod.HostIPC ||
		pod.ServiceAccountName != "" || len(pod.InitContainers) > 0 || len(pod.EphemeralContainers) > 0 || len(pod.Containers) != 1 {
		return invalid()
	}
	for _, volume := range pod.Volumes {
		if volume.EmptyDir == nil {
			return invalid()
		}
	}
	container := pod.Containers[0]
	if !validWorkspaceStorage(template, &pod) {
		return invalid()
	}
	if container.Name != containerName || len(container.EnvFrom) != 0 || container.SecurityContext == nil {
		return invalid()
	}
	security := container.SecurityContext
	if security.Privileged != nil && *security.Privileged || security.AllowPrivilegeEscalation == nil || *security.AllowPrivilegeEscalation ||
		security.Capabilities == nil || len(security.Capabilities.Add) != 0 {
		return invalid()
	}
	dropped := false
	for _, capability := range security.Capabilities.Drop {
		dropped = dropped || capability == "ALL"
	}
	if !dropped {
		return invalid()
	}
	nonRoot := security.RunAsNonRoot
	if nonRoot == nil && pod.SecurityContext != nil {
		nonRoot = pod.SecurityContext.RunAsNonRoot
	}
	if nonRoot == nil || !*nonRoot {
		return invalid()
	}
	for _, variable := range container.Env {
		if variable.ValueFrom != nil && (variable.ValueFrom.SecretKeyRef != nil || variable.ValueFrom.ConfigMapKeyRef != nil || variable.ValueFrom.ResourceFieldRef != nil) {
			return invalid()
		}
	}
	rawContainers, _, _ := unstructured.NestedSlice(podMap, "containers")
	rawContainer, _ := rawContainers[0].(map[string]any)
	env, _, _ := unstructured.NestedSlice(rawContainer, "env")
	if validateConnectorEnvironment(env) != nil {
		return invalid()
	}
	if !hasPodIdentity(&corev1.Pod{Spec: pod}, containerName) {
		return invalid()
	}
	return nil
}
