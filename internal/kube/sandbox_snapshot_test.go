package kube

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestComputeSnapshotSurvivesSourceEditsAndDeletion(t *testing.T) {
	source := mediatedTemplateFixture()
	source.SetUID("template-uid")
	source.SetGeneration(2)
	reader := fake.NewClientBuilder().WithRuntimeObjects(source).Build()
	record := testRecord()
	record.Workflow.Binding.TemplateName = source.GetName()
	frozen, err := NewCatalog(reader).FreezeCompute(t.Context(), "research", record.Workflow.Binding)
	if err != nil || frozen.TemplateSpec == "" {
		t.Fatal("template not captured", err)
	}
	record.Workflow.Binding = frozen
	before, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Delete(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	after, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	before.sandbox.SetUID("same")
	if !sandboxMatches(before.sandbox, after.sandbox, "same") {
		t.Fatal("source deletion changed accepted compute")
	}
	record.Workflow.Binding.TemplateSpec = ""
	if _, err := resourcesFor(record); err == nil {
		t.Fatal("missing snapshot accepted")
	}
}
