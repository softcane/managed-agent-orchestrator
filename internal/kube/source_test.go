package kube

import (
	"testing"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
)

func TestNativeSources(t *testing.T) {
	for _, provider := range []string{"OpenAI", "Anthropic"} {
		for _, environment := range []bool{false, true} {
			id, err := resolveSource(catalogv1.CatalogSpec{Provider: provider, Source: catalogv1.NativeSource{ID: "native-id"}}, environment)
			if err != nil || id != "native-id" {
				t.Fatal("native ID resolution failed", err)
			}
			_, err = resolveSource(catalogv1.CatalogSpec{Provider: provider, Source: catalogv1.NativeSource{SelfHosted: true}}, environment)
			if (err == nil) != (provider == "OpenAI" && environment) {
				t.Fatal("invalid self-hosted source accepted")
			}
		}
	}
	for _, source := range []catalogv1.NativeSource{{}, {ID: "with space"}, {ID: "id", SelfHosted: true}} {
		if _, err := resolveSource(catalogv1.CatalogSpec{Provider: "OpenAI", Source: source}, true); err == nil {
			t.Fatal("invalid native source accepted")
		}
	}
}
