package workspaceio

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGateIsDurableIdempotentAndPodSpecific(t *testing.T) {
	directory := t.TempDir()
	if ready, err := gateState(directory, "pod-one"); err != nil || ready {
		t.Fatal("new pod was released")
	}
	if err := releaseGate(directory, "pod-one"); err != nil {
		t.Fatal(err)
	}
	if err := releaseGate(directory, "pod-one"); err != nil {
		t.Fatal("release retry failed")
	}
	if ready, err := gateState(directory, "pod-one"); err != nil || !ready {
		t.Fatal("released pod has no durable gate")
	}
	if ready, err := gateState(directory, "pod-two"); err != nil || ready {
		t.Fatal("replacement reused old pod gate")
	}
	if err := releaseGate(directory, "../outside"); err == nil {
		t.Fatal("invalid identity accepted")
	}
	if err := os.WriteFile(filepath.Join(directory, "mao-ready-corrupt"), []byte("different"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := releaseGate(directory, "corrupt"); err == nil {
		t.Fatal("corrupt gate accepted")
	}
}

func TestReleaseInstallsImmutablePodLeaseFence(t *testing.T) {
	directory := t.TempDir()
	heartbeat := "2026-12-03T19:00:00.123456Z"
	if err := releaseGateWithHeartbeat(directory, "replacement", heartbeat); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "mao-heartbeat-replacement"))
	if err != nil || string(data) != heartbeat {
		t.Fatal("lease fence missing", err)
	}
	if ready, err := gateState(directory, "replacement"); err != nil || !ready {
		t.Fatal("lease handoff did not release gate", err)
	}
	if err := releaseGateWithHeartbeat(directory, "replacement", heartbeat); err != nil {
		t.Fatal(err)
	}
	if err := releaseGateWithHeartbeat(directory, "replacement", "2026-12-03T19:01:00Z"); err == nil {
		t.Fatal("released lease was overwritten")
	}
	if err := releaseGateWithHeartbeat(directory, "invalid", "not-a-heartbeat"); err == nil {
		t.Fatal("invalid heartbeat released worker")
	}
	if ready, _ := gateState(directory, "invalid"); ready {
		t.Fatal("invalid lease opened gate")
	}
	if err := releaseGate(directory, "old"); err != nil {
		t.Fatal(err)
	}
	if err := releaseGateWithHeartbeat(directory, "old", heartbeat); err == nil {
		t.Fatal("lease changed after native startup")
	}
}
