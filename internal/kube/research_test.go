package kube

import (
	"io"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// A hosted catalog needs no upstream Sandbox types, discovery or permissions.
func TestHostedResearchCatalog(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, catalogv1.AddToScheme(scheme))
	file, err := os.Open("../../config/research/catalog.yaml")
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	objects := []client.Object{&catalogv1.Profile{}, &catalogv1.Profile{}, &catalogv1.WorkflowTemplate{}}
	for _, obj := range objects {
		require.NoError(t, decoder.Decode(obj))
		obj.SetGeneration(1)
		obj.SetUID(types.UID("uid-" + obj.GetName()))
		obj.SetNamespace("research")
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	catalog := NewCatalog(reader)
	spec, err := catalog.Resolve(t.Context(), "research", "research")
	require.NoError(t, err)
	require.Equal(t, task.ProviderHosted, spec.Binding.Mode)
	require.Equal(t, "openai", spec.Binding.Provider)
	require.Empty(t, spec.Binding.TemplateName)
	require.NotNil(t, spec.Fallback)
	require.Equal(t, []string{"brief"}, spec.Fallback.ResultNames)
	backup, err := catalog.ResolveProfile(t.Context(), "research", spec.Fallback.ProfileName)
	require.NoError(t, err)
	require.Equal(t, "anthropic", backup.Provider)
	require.Equal(t, task.ProviderHosted, backup.Mode)
	require.NoError(t, reader.Delete(t.Context(), objects[1]))
	require.Equal(t, "env_example", backup.EnvironmentID)
	_, err = catalog.ResolveProfile(t.Context(), "research", spec.Fallback.ProfileName)
	require.ErrorIs(t, err, task.ErrNotFound)
}

func TestRejectEmptyResultRestriction(t *testing.T) {
	spec := catalogv1.CoordinatorSpec{ProfileRef: catalogv1.LocalReference{Name: "source"}, Fallback: &catalogv1.FallbackSpec{
		ProfileRef: catalogv1.LocalReference{Name: "target"}, MaxAttempts: 2, Allow: []catalogv1.FallbackDataClass{"Results"}, ResultNames: []string{}}}
	_, err := parseFallback(spec)
	require.ErrorIs(t, err, task.ErrInvalid)
}

// Resolve the live qualification templates with the managed profiles and
// inert SandboxTemplates. No agent IDs, credentials or cluster are needed.
func TestDelegatedRecoveryCatalog(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, catalogv1.AddToScheme(scheme))
	var objects []client.Object
	for _, file := range []struct {
		path    string
		objects []client.Object
	}{
		{"../../config/mixed-provider/catalog.yaml", []client.Object{&catalogv1.Profile{}, &catalogv1.Profile{}}},
		{"../../test/durablejourney/testdata/delegated-recovery.yaml", []client.Object{&catalogv1.WorkflowTemplate{}, &catalogv1.WorkflowTemplate{}}},
	} {
		f, err := os.Open(file.path)
		require.NoError(t, err)
		t.Cleanup(func() { _ = f.Close() })
		decoder := yaml.NewYAMLOrJSONDecoder(f, 4096)
		for _, obj := range file.objects {
			require.NoError(t, decoder.Decode(obj))
			objects = append(objects, obj)
			if profile, ok := obj.(*catalogv1.Profile); ok {
				template := mediatedTemplateFixture()
				template.SetName(profile.Spec.Sandbox.TemplateRef.Name)
				objects = append(objects, template)
			}
		}
		require.ErrorIs(t, decoder.Decode(&catalogv1.WorkflowTemplate{}), io.EOF)
	}
	for _, obj := range objects {
		obj.SetGeneration(1)
		obj.SetUID(types.UID("uid-" + obj.GetName()))
		obj.SetNamespace("research")
	}
	catalog := NewCatalog(fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build())
	for _, tc := range []struct{ name, source, destination string }{
		{"delegated-openai-to-claude", "openai", "anthropic"},
		{"delegated-claude-to-openai", "anthropic", "openai"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, err := catalog.Resolve(t.Context(), "research", tc.name)
			require.NoError(t, err)
			require.Equal(t, 15*time.Minute, spec.Timeout)
			require.Equal(t, "openai", spec.Binding.Provider)
			require.Nil(t, spec.Fallback)
			require.Len(t, spec.Roles, 1)
			role := spec.Roles[0]
			require.Equal(t, []task.WorkItem{{Key: "analysis", Role: "analyst"}}, spec.RequiredWork)
			require.True(t, role.CloseAfterResult)
			require.NotNil(t, role.Fallback)
			source, err := catalog.ResolveProfile(t.Context(), "research", role.ProfileName)
			require.NoError(t, err)
			backup, err := catalog.ResolveProfile(t.Context(), "research", role.Fallback.ProfileName)
			require.NoError(t, err)
			require.Equal(t, tc.source, source.Provider)
			require.Equal(t, tc.destination, backup.Provider)
			require.Equal(t, int64(2), role.Fallback.MaxAttempts)
			require.Equal(t, []string{"Results"}, role.Fallback.Allow)
			require.Equal(t, []string{"brief"}, role.Fallback.ResultNames)
		})
	}
}
