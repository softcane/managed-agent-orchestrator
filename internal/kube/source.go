package kube

import (
	"fmt"
	"strings"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func resolveSource(spec catalogv1.CatalogSpec, environment bool) (string, error) {
	provider, ok := providerID(spec.Provider)
	if !ok {
		return "", fmt.Errorf("%w: provider", task.ErrInvalid)
	}
	source := spec.Source
	if source.RemovedResourceRef != nil {
		return "", fmt.Errorf("%w: resourceRef was removed; use a native ID", task.ErrInvalid)
	}
	if source.SelfHosted {
		if source.ID != "" || !environment || provider != openAIProvider {
			return "", fmt.Errorf("%w: selfHosted is only valid for OpenAI environments without an ID", task.ErrInvalid)
		}
		return "", nil
	}
	if !validNativeID(source.ID) {
		return "", fmt.Errorf("%w: native ID", task.ErrInvalid)
	}
	return source.ID, nil
}

// providerID translates catalog enum values to the provider wire identifiers.
// The old v1alpha1 spellings remain readable while stored catalogs are migrated.
func providerID(value string) (string, bool) {
	switch value {
	case "OpenAI", openAIProvider:
		return openAIProvider, true
	case "Anthropic", anthropicProvider:
		return anthropicProvider, true
	default:
		return "", false
	}
}

func validNativeID(id string) bool {
	return id != "" && len(id) <= 256 && strings.IndexFunc(id, func(char rune) bool {
		return char <= ' ' || char == 127
	}) < 0
}

func isCurrentReady(obj *unstructured.Unstructured) bool {
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok || condition["type"] != "Ready" {
			continue
		}
		generation, _, _ := unstructured.NestedInt64(condition, "observedGeneration")
		return condition["status"] == string(metav1.ConditionTrue) && obj.GetGeneration() > 0 && generation == obj.GetGeneration()
	}
	return false
}
