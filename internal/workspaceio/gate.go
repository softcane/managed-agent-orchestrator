package workspaceio

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Prepared reports whether this Pod has already been released to native work.
func Prepared(podUID string) (bool, error) {
	return gateState("/tmp", podUID)
}

func gateState(directory, podUID string) (bool, error) {
	if podUID == "" || len(podUID) > 128 || strings.ContainsAny(podUID, "/\\.\x00\r\n ") {
		return false, errors.New("invalid pod identity")
	}
	name := filepath.Join(directory, "mao-ready-"+podUID)
	info, err := os.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len(podUID)) {
		return false, errors.New("startup gate invalid")
	}
	data, err := os.ReadFile(name)
	if err != nil || string(data) != podUID {
		return false, errors.New("startup gate invalid")
	}
	return true, nil
}

func releaseGate(directory, podUID string) error {
	if podUID == "" || len(podUID) > 128 || strings.ContainsAny(podUID, "/\\.\x00\r\n ") {
		return errors.New("invalid pod identity")
	}
	name := filepath.Join(directory, "mao-ready-"+podUID)
	prepared, err := gateState(directory, podUID)
	if err != nil || prepared {
		return err
	}
	file, err := os.CreateTemp(directory, ".mao-gate-")
	if err != nil {
		return errors.New("startup gate unavailable")
	}
	defer os.Remove(file.Name()) //nolint:errcheck // Renamed on success; best-effort failed staging cleanup.
	modeErr := file.Chmod(0400)
	_, writeErr := file.WriteString(podUID)
	syncErr := file.Sync()
	closeErr := file.Close()
	if modeErr != nil || writeErr != nil || syncErr != nil || closeErr != nil {
		return errors.New("startup gate unavailable")
	}
	if os.Rename(file.Name(), name) != nil {
		return errors.New("startup gate unavailable")
	}
	dir, err := os.Open(directory)
	if err != nil {
		return errors.New("startup gate unavailable")
	}
	syncErr = dir.Sync()
	closeErr = dir.Close()
	if syncErr != nil || closeErr != nil {
		return errors.New("startup gate unavailable")
	}
	return nil
}

// ReleaseWithHeartbeat installs the verified lease fence before opening the gate.
func ReleaseWithHeartbeat(podUID, heartbeat string) error {
	return releaseGateWithHeartbeat("/tmp", podUID, heartbeat)
}

func releaseGateWithHeartbeat(directory, podUID, heartbeat string) error {
	if heartbeat == "" {
		return releaseGate(directory, podUID)
	}
	prepared, err := gateState(directory, podUID)
	if err != nil {
		return err
	}
	if len(heartbeat) > 128 {
		return errors.New("invalid lease heartbeat")
	}
	if _, err = time.Parse(time.RFC3339Nano, heartbeat); err != nil {
		return errors.New("invalid lease heartbeat")
	}
	name := filepath.Join(directory, "mao-heartbeat-"+podUID)
	if info, err := os.Lstat(name); err == nil {
		if !info.Mode().IsRegular() {
			return errors.New("lease heartbeat conflict")
		}
		data, readErr := os.ReadFile(name)
		if readErr != nil || string(data) != heartbeat {
			return errors.New("lease heartbeat conflict")
		}
		return releaseGate(directory, podUID)
	} else if !errors.Is(err, os.ErrNotExist) {
		return errors.New("lease heartbeat unavailable")
	}
	if prepared {
		return errors.New("cannot change released worker lease")
	}
	file, err := os.CreateTemp(directory, ".mao-heartbeat-")
	if err != nil {
		return errors.New("lease heartbeat unavailable")
	}
	defer os.Remove(file.Name()) //nolint:errcheck // Best-effort temporary cleanup.
	modeErr := file.Chmod(0400)
	_, writeErr := file.WriteString(heartbeat)
	syncErr := file.Sync()
	closeErr := file.Close()
	if modeErr != nil || writeErr != nil || syncErr != nil || closeErr != nil {
		return errors.New("lease heartbeat unavailable")
	}
	if err = os.Link(file.Name(), name); err != nil && !errors.Is(err, os.ErrExist) {
		return errors.New("lease heartbeat unavailable")
	}
	data, err := os.ReadFile(name)
	if err != nil || string(data) != heartbeat {
		return errors.New("lease heartbeat conflict")
	}
	// releaseGate syncs this directory after publishing the gate, so both files
	// reach durable storage together before the replacement connector can proceed.
	return releaseGate(directory, podUID)
}
