//go:build integration

package operationaljourney_test

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/go-logr/logr/testr"
	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	kubeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

type storageProof struct {
	PodUID     string `json:"pod_uid"`
	SandboxUID string `json:"sandbox_uid"`
	ClaimName  string `json:"pvc_name"`
	ClaimUID   string `json:"pvc_uid"`
	VolumeName string `json:"pv_name"`
	VolumeUID  string `json:"pv_uid"`
	Digest     string `json:"unsaved_file_sha256"`
}

// Exercise the maintained image, with no production fault hooks or credentials.
// Stop the orchestrator at the pre-push boundary so no restoration or
// connector release can explain the replacement Pod's surviving bytes.
func (j *journey) verifyDedicatedStorage(plans formal.Schedules) {
	j.t.Helper()
	j.kube("patch", "sandboxtemplate/operational-workspace", "--type=json", "-p", `[
  {"op":"remove","path":"/spec/podTemplate/spec/volumes"},
  {"op":"add","path":"/spec/volumeClaimTemplates","value":[{
   "metadata":{"name":"workspace"},"spec":{"storageClassName":"standard","volumeMode":"Filesystem",
   "accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"1Gi"}}}}]}
 ]`)
	defer j.kube("patch", "sandboxtemplate/operational-workspace", "--type=json", "-p", `[
  {"op":"remove","path":"/spec/volumeClaimTemplates"},
  {"op":"add","path":"/spec/podTemplate/spec/volumes","value":[{"name":"workspace","emptyDir":{}}]}
 ]`)

	id, receipt := j.submit("pvc-pod-loss-before-push")
	original := j.running(id, 1)
	j.verifySandbox(original)
	j.kube("exec", original.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec",
		"printf 'unsaved-only-on-dedicated-volume' > /workspace/unsaved.txt; sync")
	before := j.storage(original, true)
	j.save("pvc-before-pod-loss.json", before)

	// A concurrent task must allocate another PVC/PV and start without these bytes.
	otherID, _ := j.submit("pvc-isolation-control")
	other := j.running(otherID, 1)
	j.verifySandbox(other)
	isolated := j.storage(other, false)
	if before.ClaimUID == isolated.ClaimUID || before.VolumeUID == isolated.VolumeUID {
		j.t.Fatal("tasks share workspace storage")
	}
	j.kube("exec", other.SandboxName, "-c", "worker", "--", "test", "!", "-e", "/workspace/unsaved.txt")
	j.command(otherID, "cancel-isolation", durable.CommandInput{Kind: "cancel"})
	j.waitCleanup(other)
	j.waitStorageGone(isolated)

	var after, prior storageProof
	var current workflow.Member
	baseline := j.stats()
	plans.Run(j.t, j.evidence, "workspace", 0, func(action string) formal.Observation {
		outcome := ""
		switch action {
		case "delete-pod":
			j.kube("scale", "deployment/mao-v1", "--replicas=0")
			j.until("all v1 workers stopped before unsaved Pod loss", func() bool {
				return j.kube("get", "pods", "-l", "orchestration.softcane.io/build=v1", "-o", "name") == ""
			})
			j.deleteStorageResource("Pod", original.SandboxName, before.PodUID)
			j.until("replacement Pod has a new UID and is running", func() bool {
				raw, err := j.runKube("get", "pod", original.SandboxName, "-o", "json")
				if err != nil {
					return false
				}
				p := decode[corev1.Pod](j.t, raw)
				return string(p.UID) != before.PodUID && p.Status.Phase == corev1.PodRunning
			})
			j.kube("wait", "--for=condition=Ready", "pod/"+original.SandboxName, "--timeout=60s")
			after = j.storage(original, true)
			if after.PodUID == before.PodUID || after.SandboxUID != before.SandboxUID || after.ClaimUID != before.ClaimUID ||
				after.VolumeUID != before.VolumeUID || after.Digest != before.Digest {
				j.t.Fatal("unsaved workspace did not survive on the same PVC and PV")
			}
			j.kube("exec", original.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec",
				`test ! -e "/tmp/native-started-$MAO_POD_UID"; test ! -e "/tmp/mao-ready-$MAO_POD_UID"`)
			j.save("pvc-replacement-before-connector.json", after)

			outcome = "gated-same-volume"
		case "restart":
			j.kube("scale", "deployment/mao-v1", "--replicas=1")
			j.kube("rollout", "status", "deployment/mao-v1", "--timeout=150s")
			j.api = j.forwardHTTP()
			j.request(j.api, http.MethodGet, "/readyz", "", nil, http.StatusOK)
			_, replay := j.submit("pvc-pod-loss-before-push")
			if !bytes.Equal(receipt, replay) {
				j.t.Fatal("task receipt changed across storage failure")
			}
			current = j.running(id, 1)
			if current.SessionID != original.SessionID || current.ExecutionID != original.ExecutionID {
				j.t.Fatal("Pod-only recovery replaced the execution")
			}
			j.verifySandbox(current)

			outcome = "same-execution"
		case "crash-connector":
			prior = j.storage(current, true)
			j.kube("scale", "deployment/mao-v1", "--replicas=0")
			j.until("worker stopped for crash boundary", func() bool {
				return j.kube("get", "pods", "-l", "orchestration.softcane.io/build=v1", "-o", "name") == ""
			})
			j.kube("exec", current.SandboxName, "-c", "worker", "--", "touch", "/tmp/fail-connector")
			j.until("connector exited and Pod is Failed", func() bool {
				raw, err := j.runKube("get", "pod", current.SandboxName, "-o", "json")
				if err != nil {
					return false
				}
				pod := decode[corev1.Pod](j.t, raw)
				return string(pod.UID) == prior.PodUID && pod.Status.Phase == corev1.PodFailed
			})

			outcome = "failed"
		case "recover":
			j.kube("scale", "deployment/mao-v1", "--replicas=1")
			j.kube("rollout", "status", "deployment/mao-v1", "--timeout=150s")
			j.api = j.forwardHTTP()
			j.until("failed Pod automatically replaced", func() bool {
				raw, err := j.runKube("get", "pod", current.SandboxName, "-o", "json")
				if err != nil {
					return false
				}
				pod := decode[corev1.Pod](j.t, raw)
				return string(pod.UID) != prior.PodUID && pod.Status.Phase == corev1.PodRunning
			})
			j.verifySandbox(current)
			recovered := j.storage(current, true)
			if recovered.SandboxUID != prior.SandboxUID || recovered.ClaimUID != prior.ClaimUID || recovered.VolumeUID != prior.VolumeUID || recovered.Digest != prior.Digest {
				j.t.Fatal("automatic restart lost persistent identity or unsaved bytes")
			}
			next := j.running(id, 1)
			if next.SessionID != original.SessionID || next.ExecutionID != original.ExecutionID || j.stats().Creates != baseline.Creates {
				j.t.Fatal("automatic Pod recovery duplicated provider work")
			}
			j.save("pvc-automatic-crash-1.json", map[string]any{"before": prior, "after": recovered, "same_session": true, "provider_creates": baseline.Creates})

			outcome = "preserved"
		default:
			j.t.Fatalf("unsupported workspace action %q", action)
		}
		stats := j.stats()
		return formal.Observation{Result: outcome, Creates: stats.Creates - baseline.Creates, Deletes: stats.Deletes - baseline.Deletes}
	})
	// Push a tested Git commit, then destroy the entire Sandbox and its PVC.
	// A new execution must recover the saved files onto a different allocation.
	j.plan(current)
	j.kube("exec", current.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec",
		"printf '\n# saved only in the original workspace\n' >> /workspace/repos/calculator/check.sh")
	savedScript := j.kube("exec", current.SandboxName, "-c", "worker", "--", "sha256sum", "/workspace/repos/calculator/check.sh")
	saved := j.pushRepair(current, false)

	// A Pod replacement must preserve edits made after the last push.
	j.kube("exec", current.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec",
		"printf '\n# newer unsaved edit\n' >> /workspace/repos/calculator/check.sh; sync")
	newerScript := j.kube("exec", current.SandboxName, "-c", "worker", "--", "sha256sum", "/workspace/repos/calculator/check.sh")
	oldPod := j.storage(current, true)
	j.deleteStorageResource("Pod", current.SandboxName, oldPod.PodUID)
	j.until("replacement connector released on persistent workspace", func() bool {
		raw, err := j.runKube("get", "pod", current.SandboxName, "-o", "json")
		if err != nil {
			return false
		}
		pod := decode[corev1.Pod](j.t, raw)
		if string(pod.UID) == oldPod.PodUID {
			return false
		}
		_, err = j.runKube("exec", current.SandboxName, "-c", "worker", "--", "/bin/sh", "-ec",
			`test "$MAO_POD_UID" = "$1"; test -f "/tmp/native-started-$MAO_POD_UID"`, "check-pod", string(pod.UID))
		return err == nil
	})

	j.inject(current, "status-after-pvc-pod-restart", "workflow_status", map[string]any{})
	j.reply(current, "status-after-pvc-pod-restart")
	if got := j.kube("exec", current.SandboxName, "-c", "worker", "--", "sha256sum", "/workspace/repos/calculator/check.sh"); got != newerScript {
		j.save("pvc-stale-commit-failure.json", map[string]string{"saved": savedScript, "newer": newerScript, "after_restart": got})
		j.t.Fatal("Pod restart overwrote the newer persistent file with its older remote commit")
	}
	j.save("pvc-unsaved-after-push.json", map[string]string{"saved": savedScript, "newer": newerScript})
	j.deleteStorageResource("Sandbox", current.SandboxName, before.SandboxUID)
	replacement := j.running(id, 2)
	j.verifySandbox(replacement)
	recovered := j.storage(replacement, false)
	if recovered.SandboxUID == before.SandboxUID || recovered.ClaimUID == before.ClaimUID || recovered.VolumeUID == before.VolumeUID ||
		replacement.SessionID == original.SessionID {
		j.t.Fatal("new attempt reused retired storage or session")
	}
	j.kube("exec", replacement.SandboxName, "-c", "worker", "--", "test", "!", "-e", "/workspace/unsaved.txt")
	if got := j.gitHead(replacement); got != saved.Commit {
		j.t.Fatalf("fresh PVC has commit %s, want %s", got, saved.Commit)
	}
	if got := j.kube("exec", replacement.SandboxName, "-c", "worker", "--", "sha256sum", "/workspace/repos/calculator/check.sh"); got != savedScript {
		j.t.Fatal("replacement did not restore the exact saved script bytes")
	}
	j.waitStorageGone(before)
	j.finish(id, replacement, saved)
	j.waitCleanup(original, replacement)
	j.waitStorageGone(recovered)
	j.save("pvc-failure-summary.json", map[string]any{
		"task_id": id, "before": before, "pod_replacement": after, "new_attempt": recovered, "isolated_task": isolated,
		"remote_commit": saved, "pre_push_bytes_survived": true, "replacement_connector_held": true,
		"restored_script_sha256":              strings.Fields(savedScript)[0],
		"new_attempt_recovered_remote_commit": true, "unsaved_bytes_not_copied_to_new_attempt": true, "storage_cleanup_confirmed": true,
	})
	j.verifyRestartLimit()
	j.verifyUnboundWorkspaceClaim()
}

func (j *journey) storage(m workflow.Member, digest bool) storageProof {
	j.t.Helper()
	pod := decode[corev1.Pod](j.t, []byte(j.kube("get", "pod", m.SandboxName, "-o", "json")))
	owner := metav1.GetControllerOf(&pod)
	if owner == nil || owner.Kind != "Sandbox" {
		j.t.Fatal("workspace Pod has no Sandbox controller")
	}
	sandboxUID := j.kube("get", "sandbox", m.SandboxName, "-o", "jsonpath={.metadata.uid}")
	if sandboxUID != string(owner.UID) {
		j.t.Fatal("workspace Pod has another Sandbox owner")
	}
	name := ""
	for _, v := range pod.Spec.Volumes {
		if v.Name == "workspace" && v.PersistentVolumeClaim != nil {
			name = v.PersistentVolumeClaim.ClaimName
		}
	}
	if name == "" {
		j.t.Fatal("workspace is not a PVC")
	}
	claim := decode[corev1.PersistentVolumeClaim](j.t, []byte(j.kube("get", "pvc", name, "-o", "json")))
	claimOwner := metav1.GetControllerOf(&claim)
	if claimOwner == nil || claimOwner.UID != owner.UID || claim.Status.Phase != corev1.ClaimBound {
		j.t.Fatal("workspace claim is not bound and Sandbox-owned")
	}
	volume := decode[corev1.PersistentVolume](j.t, []byte(j.kube("get", "pv", claim.Spec.VolumeName, "-o", "json")))
	if volume.Spec.ClaimRef == nil || volume.Spec.ClaimRef.UID != claim.UID {
		j.t.Fatal("PV does not bind this exact claim")
	}
	proof := storageProof{PodUID: string(pod.UID), SandboxUID: sandboxUID, ClaimName: name, ClaimUID: string(claim.UID), VolumeName: volume.Name, VolumeUID: string(volume.UID)}
	if digest {
		fields := strings.Fields(j.kube("exec", m.SandboxName, "-c", "worker", "--", "sha256sum", "/workspace/unsaved.txt"))
		if len(fields) != 2 || len(fields[0]) != 64 {
			j.t.Fatal("unsaved file digest unavailable")
		}
		proof.Digest = fields[0]
	}
	return proof
}

func (j *journey) waitStorageGone(proof storageProof) {
	j.t.Helper()
	j.until("dedicated PVC and PV deleted: "+proof.ClaimName, func() bool {
		return j.kube("get", "pvc/"+proof.ClaimName, "pv/"+proof.VolumeName, "--ignore-not-found", "-o", "name") == ""
	})
}

func (j *journey) deleteStorageResource(kind, name, uid string) {
	j.t.Helper()
	if uid == "" {
		j.t.Fatal("refusing fault injection without a UID")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	must(j.t, err)
	scheme := runtime.NewScheme()
	must(j.t, corev1.AddToScheme(scheme))
	c, err := kubeclient.New(cfg, kubeclient.Options{Scheme: scheme, Log: testr.New(j.t)})
	must(j.t, err)
	obj := &unstructured.Unstructured{}
	gvk := schema.GroupVersionKind{Version: "v1", Kind: kind}
	if kind == "Sandbox" {
		gvk.Group = "agents.x-k8s.io"
		gvk.Version = "v1beta1"
	}
	obj.SetGroupVersionKind(gvk)
	obj.SetNamespace(j.namespace)
	obj.SetName(name)
	pinned := types.UID(uid)
	must(j.t, c.Delete(j.ctx, obj, kubeclient.Preconditions{UID: &pinned}, kubeclient.GracePeriodSeconds(0), kubeclient.PropagationPolicy(metav1.DeletePropagationForeground)))
}

func (j *journey) verifyUnboundWorkspaceClaim() {
	j.t.Helper()
	j.kube("patch", "sandboxtemplate/operational-workspace", "--type=json", "-p",
		`[{"op":"replace","path":"/spec/volumeClaimTemplates/0/spec/storageClassName","value":"fixture-missing-class"}]`)
	id, _ := j.submit("pvc-unbound-cancel")
	var member workflow.Member
	j.until("unbound workspace is reported without starting its connector", func() bool {
		v, ok := j.observe(id)
		if !ok || len(v.Graph.Members) != 1 {
			return false
		}
		member = v.Graph.Members[0]
		return member.Reason == "sandbox_unschedulable"
	})
	raw := j.kube("get", "pvc/workspace-"+member.SandboxName, "-o", "json")
	claim := decode[corev1.PersistentVolumeClaim](j.t, []byte(raw))
	if claim.Status.Phase != corev1.ClaimPending || claim.Spec.VolumeName != "" {
		j.t.Fatal("missing StorageClass unexpectedly provisioned a workspace")
	}
	pod := decode[corev1.Pod](j.t, []byte(j.kube("get", "pod", member.SandboxName, "-o", "json")))
	if pod.Status.Phase != corev1.PodPending || len(pod.Status.ContainerStatuses) != 0 {
		j.t.Fatal("unbound workspace started a container")
	}
	// Hold garbage collection to prove cancellation cannot report completed cleanup early.
	j.kube("patch", "pvc", claim.Name, "--type=merge", "-p", `{"metadata":{"finalizers":["kubernetes.io/pvc-protection","fixture.softcane.io/hold"]}}`)
	j.request(j.api, http.MethodPost, j.path("/"+id+"/commands"), "cancel-unbound", durable.CommandInput{Kind: "cancel"}, http.StatusAccepted)
	j.until("claim deletion requested but finalizer blocks cleanup", func() bool {
		raw := j.kube("get", "pvc", claim.Name, "-o", "json")
		c := decode[corev1.PersistentVolumeClaim](j.t, []byte(raw))
		return !c.DeletionTimestamp.IsZero()
	})
	if v := j.task(id); v.State == "cancelled" {
		j.t.Fatal("cancellation completed while dedicated claim still exists")
	}
	// Remove only the test-owned finalizer, leaving Kubernetes protection intact.
	current := decode[corev1.PersistentVolumeClaim](j.t, []byte(j.kube("get", "pvc", claim.Name, "-o", "json")))
	for index, finalizer := range current.Finalizers {
		if finalizer == "fixture.softcane.io/hold" {
			j.kube("patch", "pvc", claim.Name, "--type=json", "-p", fmt.Sprintf(`[{"op":"test","path":"/metadata/uid","value":%q},{"op":"test","path":"/metadata/finalizers/%d","value":"fixture.softcane.io/hold"},{"op":"remove","path":"/metadata/finalizers/%d"}]`, string(claim.UID), index, index))
		}
	}
	j.waitCleanup(member)
	j.until("unbound task cancelled after claim cleanup", func() bool { v, ok := j.observe(id); return ok && v.State == "cancelled" })
	if remaining := j.kube("get", "pvc", claim.Name, "--ignore-not-found", "-o", "name"); remaining != "" {
		j.t.Fatal("cancelled task leaked its unbound claim")
	}
	j.save("pvc-unbound-cancellation.json", map[string]any{"task_id": id, "pvc_uid": claim.UID, "connector_started": false, "cleanup_waited_for_finalizer": true})
}

// A permanent connector failure must stop retrying without destroying the PVC.
func (j *journey) verifyRestartLimit() {
	id, _ := j.submit("pvc-restart-limit")
	member := j.running(id, 1)
	j.verifySandbox(member)
	original := j.storage(member, false)
	creates := j.stats().Creates
	for crash := 1; crash <= 4; crash++ {
		before := j.storage(member, false)
		j.kube("exec", member.SandboxName, "-c", "worker", "--", "touch", "/tmp/fail-connector")
		if crash == 4 {
			j.until("restart limit holds the execution", func() bool {
				view, ok := j.observe(id)
				if !ok || len(view.Graph.Members) != 1 {
					return false
				}
				m := view.Graph.Members[0]
				return m.State == "held" && m.Reason == "sandbox_restart_limit_reached"
			})
			held := j.storage(member, false)
			if held.PodUID != before.PodUID || held.ClaimUID != original.ClaimUID || j.stats().Creates != creates {
				j.t.Fatal("restart limit mutated resources or provider identity")
			}
			j.save("pvc-restart-limit.json", map[string]any{"held": held, "same_session": j.task(id).Graph.Members[0].SessionID == member.SessionID, "provider_creates": creates})
			break
		}
		j.until("failed Pod replaced within retry budget", func() bool {
			raw, err := j.runKube("get", "pod", member.SandboxName, "-o", "json")
			if err != nil {
				return false
			}
			p := decode[corev1.Pod](j.t, raw)
			return string(p.UID) != before.PodUID && p.Status.Phase == corev1.PodRunning
		})
		j.verifySandbox(member)
	}
	j.command(id, "cancel-restart-limit", durable.CommandInput{Kind: "cancel"})
	j.waitCleanup(member)
	j.waitStorageGone(original)
}
