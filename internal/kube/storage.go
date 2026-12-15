package kube

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Dedicated storage is a fresh, dynamically provisioned filesystem for this
// Sandbox. No existing PV, selector, clone, snapshot or driver annotations.
func validWorkspaceStorage(template *unstructured.Unstructured, pod *corev1.PodSpec) bool {
	claims, _, err := unstructured.NestedSlice(template.Object, "spec", "volumeClaimTemplates")
	if err != nil || len(claims) > 1 {
		return false
	}
	if len(claims) == 0 {
		return true
	}
	claim, ok := claims[0].(map[string]any)
	if !ok || !onlyKeys(claim, "metadata", "spec") {
		return false
	}
	metadata, _, err := unstructured.NestedMap(claim, "metadata")
	if err != nil || !onlyKeys(metadata, "name") || metadata["name"] != "workspace" {
		return false
	}
	spec, _, err := unstructured.NestedMap(claim, "spec")
	if err != nil || !onlyKeys(spec, "accessModes", "storageClassName", "volumeMode", "resources") {
		return false
	}
	resources, _, err := unstructured.NestedMap(spec, "resources")
	if err != nil || !onlyKeys(resources, "requests") {
		return false
	}
	requests, _, err := unstructured.NestedMap(resources, "requests")
	if err != nil || !onlyKeys(requests, "storage") {
		return false
	}
	var pvc corev1.PersistentVolumeClaim
	if runtime.DefaultUnstructuredConverter.FromUnstructured(claim, &pvc) != nil {
		return false
	}
	class := ptr.Deref(pvc.Spec.StorageClassName, "")
	if class == "" || len(validation.IsDNS1123Subdomain(class)) != 0 ||
		ptr.Deref(pvc.Spec.VolumeMode, corev1.PersistentVolumeFilesystem) != corev1.PersistentVolumeFilesystem ||
		pvc.Spec.Resources.Requests.Storage().Sign() <= 0 || len(pvc.Spec.AccessModes) != 1 ||
		(pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce && pvc.Spec.AccessModes[0] != corev1.ReadWriteOncePod) {
		return false
	}
	for _, volume := range pod.Volumes {
		if volume.Name == "workspace" {
			// An explicit volume would override the generated claim volume.
			return false
		}
	}
	container := pod.Containers[0]
	if len(container.VolumeDevices) != 0 {
		return false
	}
	workspaceMounts := 0
	for _, mount := range container.VolumeMounts {
		if mount.Name == "workspace" {
			workspaceMounts++
			if mount.MountPath != "/workspace" || mount.ReadOnly || mount.SubPath != "" ||
				mount.SubPathExpr != "" || mount.MountPropagation != nil || mount.RecursiveReadOnly != nil {
				return false
			}
		} else {
			mountPath := path.Clean(mount.MountPath)
			if mountPath == "/" || mountPath == "/workspace" || strings.HasPrefix(mountPath, "/workspace/") {
				return false
			}
		}
	}
	return workspaceMounts == 1
}

func onlyKeys(value map[string]any, allowed ...string) bool {
	for key := range value {
		if !slices.Contains(allowed, key) {
			return false
		}
	}
	return true
}

func hasWorkspaceClaim(sandbox *unstructured.Unstructured) bool {
	claims, _, _ := unstructured.NestedSlice(sandbox.Object, "spec", "volumeClaimTemplates")
	return len(claims) != 0
}

// Check the actual mount before accessing the workspace or opening the startup gate.
// A name alone never authorizes access to somebody else's PVC.
func verifyWorkspaceClaim(ctx context.Context, reader client.Reader, sandbox *unstructured.Unstructured, pod *corev1.Pod) error {
	_, err := workspaceClaimUID(ctx, reader, sandbox, pod)
	return err
}

func workspaceClaimUID(ctx context.Context, reader client.Reader, sandbox *unstructured.Unstructured, pod *corev1.Pod) (string, error) {
	if !hasWorkspaceClaim(sandbox) {
		return "", nil
	}
	name := "workspace-" + sandbox.GetName()
	mounted := false
	for _, volume := range pod.Spec.Volumes {
		if volume.Name == "workspace" && volume.PersistentVolumeClaim != nil &&
			volume.PersistentVolumeClaim.ClaimName == name && !volume.PersistentVolumeClaim.ReadOnly {
			mounted = true
		}
	}
	if !mounted {
		return "", fmt.Errorf("%w: workspace claim mount", task.ErrConflict)
	}
	var pvc corev1.PersistentVolumeClaim
	if err := reader.Get(ctx, client.ObjectKey{Namespace: sandbox.GetNamespace(), Name: name}, &pvc); err != nil {
		return "", fmt.Errorf("%w: read workspace claim", task.ErrUnavailable)
	}
	owner := metav1.GetControllerOf(&pvc)
	if owner == nil || owner.UID != sandbox.GetUID() || owner.Name != sandbox.GetName() ||
		owner.Kind != sandboxGVK.Kind || owner.APIVersion != sandboxGVK.GroupVersion().String() ||
		pvc.UID == "" || !pvc.DeletionTimestamp.IsZero() || pvc.Status.Phase != corev1.ClaimBound {
		return "", fmt.Errorf("%w: workspace claim ownership or readiness", task.ErrConflict)
	}
	return string(pvc.UID), nil
}

// Foreground GC normally handles this. Confirm absence even after out-of-band
// Sandbox deletion or delayed finalization. Never delete a leftover claim by name.
func (c *Compute) workspaceClaimAbsent(ctx context.Context, sandbox *unstructured.Unstructured) (bool, error) {
	if !hasWorkspaceClaim(sandbox) {
		return true, nil
	}
	var pvc corev1.PersistentVolumeClaim
	err := c.client.Get(ctx, client.ObjectKey{Namespace: sandbox.GetNamespace(), Name: "workspace-" + sandbox.GetName()}, &pvc)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("%w: observe workspace claim cleanup", task.ErrUnavailable)
	}
	return false, fmt.Errorf("%w: workspace claim cleanup pending", task.ErrUnavailable)
}
