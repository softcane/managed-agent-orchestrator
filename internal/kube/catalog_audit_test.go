package kube

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"

	catalogv1 "github.com/softcane/managed-agent-orchestrator/api/v1alpha1"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type profileOnlyReader struct {
	client.Reader
	t *testing.T
}

func (r profileOnlyReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	require.Equal(r.t, client.ObjectKey{Namespace: "research", Name: "managed"}, key)
	profile, ok := obj.(*catalogv1.Profile)
	require.True(r.t, ok, "unexpected lookup for %T", obj)
	profile.Name, profile.Namespace = key.Name, key.Namespace
	profile.UID, profile.Generation = "managed-uid", 1
	profile.Spec = catalogv1.ProfileSpec{
		Mode: task.OrchestratorManaged, Provider: "OpenAI", Account: "example", AgentID: "agent",
		Sandbox: &catalogv1.SandboxSpec{
			TemplateRef: catalogv1.LocalReference{Name: "worker"}, ContainerName: "connector",
			CredentialRef: catalogv1.SecretReference{Name: "worker", Key: "token"},
		},
	}
	return nil
}

func TestDisabledSandboxRejectsManagedProfileBeforeTemplateLookup(t *testing.T) {
	catalog := NewCatalog(profileOnlyReader{t: t})
	catalog.DisableSandbox = true
	_, err := catalog.ResolveProfile(t.Context(), "research", "managed")
	require.ErrorIs(t, err, task.ErrInvalid)
}
