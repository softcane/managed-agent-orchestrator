package kube

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// RepositoryCredential reads a same-namespace Git credential for service-side
// read-only Git verification. It never writes the value to durable task state.
func RepositoryCredential(reader client.Reader) func(context.Context, string, task.SecretReference) (string, error) {
	return func(ctx context.Context, namespace string, ref task.SecretReference) (string, error) {
		if reader == nil || namespace == "" || ref.Name == "" || ref.Key == "" {
			return "", task.ErrInvalid
		}
		var secret corev1.Secret
		if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, &secret); err != nil || !secret.DeletionTimestamp.IsZero() {
			return "", task.ErrUnavailable
		}
		value := secret.Data[ref.Key]
		if len(value) == 0 {
			return "", task.ErrUnavailable
		}
		return string(value), nil
	}
}
