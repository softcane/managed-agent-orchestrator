package kube

import (
	"testing"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
)

func TestNativeSources(t *testing.T) {
	for _, provider := range []string{"OpenAI", "Anthropic", "openai", "anthropic"} {
		for _, environment := range []bool{false, true} {
			id, err := resolveSource(catalogv1.CatalogSpec{Provider: provider, Source: catalogv1.NativeSource{ID: "native-id"}}, environment)
			if err != nil || id != "native-id" {
				t.Fatal("native ID resolution failed", err)
			}
			_, err = resolveSource(catalogv1.CatalogSpec{Provider: provider, Source: catalogv1.NativeSource{SelfHosted: true}}, environment)
			if (err == nil) != ((provider == "OpenAI" || provider == "openai") && environment) {
				t.Fatal("invalid self-hosted source accepted")
			}
		}
	}
	for _, source := range []catalogv1.NativeSource{{}, {ID: "with space"}, {ID: "id", SelfHosted: true}} {
		if _, err := resolveSource(catalogv1.CatalogSpec{Provider: "openai", Source: source}, true); err == nil {
			t.Fatal("invalid native source accepted")
		}
	}
}

func TestLegacyCatalogEnumValuesRemainReadable(t *testing.T) {
	outputs, err := parseRoleSpec(catalogv1.CoordinatorSpec{
		ProfileRef:   catalogv1.LocalReference{Name: "analyst"},
		Instructions: "Calculate the result.",
		OutputKinds:  map[string]catalogv1.OutputKind{"calculation": "json"},
	})
	if err != nil || outputs["calculation"] != "json" {
		t.Fatalf("legacy output kind = %v, %v", outputs, err)
	}
	binding, err := profileBinding(&catalogv1.Profile{Spec: catalogv1.ProfileSpec{
		Mode: "Hosted", Account: "research", Review: "auto_review", ContainerSize: "medium",
	}})
	if err != nil || binding.Review != "auto_review" || binding.ContainerSize != "medium" {
		t.Fatalf("legacy profile options = %+v, %v", binding, err)
	}
}
