package kube

import (
	"context"
	"fmt"
	"slices"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RestartPod removes only the terminal Pod named by persisted recovery intent.
// The Sandbox controller recreates it with the same dedicated workspace claim.
func (c *Compute) RestartPod(ctx context.Context, record task.Record, failed task.FailedPod) error {
	if failed.Name == "" || failed.UID == "" || failed.WorkspaceUID == "" || !slices.Contains(record.PodRestarts, failed) {
		return task.ErrInvalid
	}
	desired, err := resourcesFor(record)
	if err != nil {
		return err
	}
	sandbox := blankSandbox()
	present, err := c.get(ctx, desired.sandbox, sandbox)
	if err != nil {
		return err
	}
	if !present || record.SandboxUID == "" || !sandboxMatches(sandbox, desired.sandbox, record.SandboxUID) || !sandbox.GetDeletionTimestamp().IsZero() {
		return task.ErrConflict
	}
	var pod corev1.Pod
	if err = c.client.Get(ctx, client.ObjectKey{Namespace: record.Namespace, Name: failed.Name}, &pod); apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("%w: read failed Pod", task.ErrUnavailable)
	}
	if string(pod.UID) != failed.UID {
		return nil
	}
	if !hasSandboxController(&pod, sandbox) || pod.Labels[taskOwnerLabel] != sandbox.GetLabels()[taskOwnerLabel] || pod.Status.Phase != corev1.PodFailed {
		return task.ErrConflict
	}
	uid, err := workspaceClaimUID(ctx, c.client, sandbox, &pod)
	if err != nil {
		return err
	}
	if uid != failed.WorkspaceUID {
		return task.ErrConflict
	}
	return c.delete(ctx, &pod)
}

var _ task.PodRestarter = (*Compute)(nil)
