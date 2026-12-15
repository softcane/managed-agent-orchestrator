package kube

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Select one current, controller-owned Pod. Readiness never proves provider
// connection; a Failed phase can authorize identity-fenced Pod recovery.
func (c *Compute) sandboxPod(ctx context.Context, sandbox *unstructured.Unstructured) (*corev1.Pod, task.SandboxIssue) {
	var pods corev1.PodList
	selector := client.MatchingLabels{taskOwnerLabel: sandbox.GetLabels()[taskOwnerLabel]}
	if err := c.client.List(ctx, &pods, client.InNamespace(sandbox.GetNamespace()), selector); err != nil {
		return nil, task.SandboxPodObservationUnavailable
	}
	var selected *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !hasSandboxController(pod, sandbox) || pod.UID == "" || !pod.DeletionTimestamp.IsZero() {
			continue
		}
		if selected != nil {
			return nil, task.SandboxPodObservationUnavailable
		}
		selected = pod
	}
	if selected == nil {
		return nil, task.SandboxPodPending
	}
	return selected, 0
}

func hasSandboxController(pod *corev1.Pod, sandbox *unstructured.Unstructured) bool {
	owner := metav1.GetControllerOfNoCopy(pod)
	return owner != nil && owner.UID == sandbox.GetUID() && owner.Name == sandbox.GetName() &&
		owner.Kind == sandboxGVK.Kind && owner.APIVersion == sandboxGVK.GroupVersion().String()
}

func podIssue(pod *corev1.Pod, containerName string) task.SandboxIssue {
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return task.SandboxContainerTerminated
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == corev1.PodReasonUnschedulable {
			return task.SandboxUnschedulable
		}
	}
	for _, status := range pod.Status.InitContainerStatuses {
		// A successful init container is expected to terminate.
		if status.State.Terminated != nil && status.State.Terminated.ExitCode == 0 {
			continue
		}
		if issue := containerIssue(status.State); issue != 0 {
			return issue
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == containerName {
			if issue := containerIssue(status.State); issue != 0 {
				return issue
			}
			break
		}
	}
	return task.SandboxNotReady
}

func containerIssue(state corev1.ContainerState) task.SandboxIssue {
	if state.Terminated != nil {
		return task.SandboxContainerTerminated
	}
	if state.Waiting == nil {
		return 0
	}
	switch state.Waiting.Reason {
	case "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull":
		return task.SandboxImagePullFailed
	case "CreateContainerConfigError":
		return task.SandboxContainerConfigError
	case "CreateContainerError", "RunContainerError", "StartError", "CrashLoopBackOff":
		return task.SandboxContainerStartFailed
	default:
		return 0
	}
}
