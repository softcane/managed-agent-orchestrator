package kube

import (
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// providerID translates catalog enum values to the provider wire identifiers.
func providerID(value string) (string, bool) {
	switch value {
	case "OpenAI":
		return openAIProvider, true
	case "Anthropic":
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
