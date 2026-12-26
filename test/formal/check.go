//go:build formal || integration

// Package formal runs the pinned TLC model checker from package tests.
// Each check uses its own working directory, including its own TLC state files.
package formal

import (
	"bufio"
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

//go:embed *.tla
var modules embed.FS

// Check returns the projections emitted by the model during exhaustive search.
// Each PrintT(ToJson(...)) writes a JSON string containing the projected object.
func Check[T comparable](t *testing.T, model, checks string) map[T]bool {
	t.Helper()
	dir := run(t, model, "none", checks, 0, "Model checking completed. No error has been found.")
	data, err := os.ReadFile(filepath.Join(dir, "cases"))
	if err != nil {
		t.Fatal(err)
	}
	rows := make(map[T]bool)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		var raw string
		if err := json.Unmarshal(scanner.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		var row T
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		rows[row] = true
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		t.Fatal("model produced no Go comparison cases")
	}
	t.Logf("%s: %d distinct projections", model, len(rows))
	return rows
}

// Reject checks a deliberately unsafe change or a negated reachability claim.
// A syntax error, timeout or unrelated counterexample must fail the test.
func Reject(t *testing.T, model, fault, invariant string) {
	t.Helper()
	run(t, model, fault, "INVARIANT "+invariant, 12, "Error: Invariant "+invariant+" is violated.")
}

func run(t *testing.T, model, fault, checks string, code int, marker string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, modules); err != nil {
		t.Fatal(err)
	}
	cfg := "SPECIFICATION Spec\nCONSTANT Fault = \"" + fault + "\"\nCHECK_DEADLOCK FALSE\n" + checks + "\n"
	if err := os.WriteFile(filepath.Join(dir, model+".cfg"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "java", "-Xmx512m", "-XX:+UseParallelGC", "-cp", os.Getenv("TLA_JAR"), "tlc2.TLC",
		"-workers", "1", "-fp", "0", "-seed", "123", "-noGenerateSpecTE", "-userFile", "cases", model)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	if cmd.ProcessState.ExitCode() != code || !bytes.Contains(output, []byte(marker)) {
		t.Fatalf("%s (%s), expected %q, got %v\n%s", model, fault, marker, err, output)
	}
	if code != 0 {
		t.Logf("%s (%s): expected counterexample confirmed for %s", model, fault, checks)
		return dir
	}
	for line := range strings.SplitSeq(string(output), "\n") {
		if strings.HasSuffix(line, "0 states left on queue.") && !strings.HasPrefix(line, "Progress(") {
			t.Logf("%s (%s): %s", model, fault, line)
		}
	}
	return dir
}

// RejectProgress requires a liveness counterexample, including a cycle or stutter.
func RejectProgress(t *testing.T, model, fault, property string) {
	t.Helper()
	run(t, model, fault, "PROPERTY "+property, 13, "Error: Temporal property "+property+" was violated.")
}
