//go:build formal

package formal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestFormalRecovery(t *testing.T) {
	paths := Generate(t)
	dir := t.TempDir()
	for name, all := range paths {
		for i, p := range all {
			if len(p) < 4 {
				t.Fatal("truncated schedule")
			}
			// Exercise trace persistence without a provider. The journeys
			// supply their own observations for the same driver interface.
			n := 0
			paths.Run(t, dir, name, i, func(action string) Observation {
				if action != p[n].Action {
					t.Fatal("driver received out-of-order action")
				}
				n++
				return p[n-1].Observation
			})
			raw, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("trace-%s-%d.json", name, i)))
			if err != nil {
				t.Fatal(err)
			}
			want := trace{name, p}
			if err := checkEvidence(raw, want); err != nil {
				t.Fatal(err)
			}
			if checkEvidence(bytes.Replace(raw, []byte(`"polls":`), []byte(`"polls":0,"polls":`), 1), want) == nil {
				t.Fatal("accepted duplicate counter")
			}
			for _, bad := range [][]event{p[:len(p)-1], append(slices.Clone(p), p[0]), slices.Clone(p)} {
				if len(bad) == len(p) {
					bad[0].Creates++
				}
				corrupt, err := json.Marshal(trace{name, bad})
				if err != nil {
					t.Fatal(err)
				}
				if paths.validate(trace{name, bad}) == nil || checkEvidence(corrupt, want) == nil {
					t.Fatalf("%s accepted a corrupt history", name)
				}
			}
			swapped := slices.Clone(p)
			swapped[0], swapped[len(p)-1] = swapped[len(p)-1], swapped[0]
			if paths.validate(trace{name, swapped}) == nil {
				t.Fatalf("%s accepted reordered observations", name)
			}
		}
	}
	Reject(t, "Recovery", "retry", "Safe")
	Reject(t, "Recovery", "followBranch", "Safe")
	Reject(t, "Recovery", "releaseUnknown", "Safe")
}

// TestReplayRecovery reads only the allowlisted trace files in the two
// evidence directories. No provider data, Go fixtures or running cluster.
func TestReplayRecovery(t *testing.T) {
	paths := Generate(t)
	for _, bundle := range []struct {
		variable  string
		scenarios []string
	}{
		{"TEMPORAL_EVIDENCE_DIR", []string{"create", "cancel", "claim"}},
		{"MAO_OPERATIONAL_EVIDENCE", []string{"review", "workspace"}},
	} {
		dir := os.Getenv(bundle.variable)
		if dir == "" {
			t.Fatalf("%s is required", bundle.variable)
		}
		names, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		expected := map[string]trace{}
		for _, scenario := range bundle.scenarios {
			for i, steps := range paths[scenario] {
				expected[fmt.Sprintf("trace-%s-%d.json", scenario, i)] = trace{scenario, steps}
			}
		}
		for _, file := range names {
			if !strings.HasPrefix(file.Name(), "trace-") || !strings.HasSuffix(file.Name(), ".json") {
				continue
			}
			want, ok := expected[file.Name()]
			if !ok || !file.Type().IsRegular() {
				t.Fatal("unexpected recovery trace")
			}
			raw, err := os.ReadFile(filepath.Join(dir, file.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err = checkEvidence(raw, want); err != nil {
				t.Fatalf("%s: %v", file.Name(), err)
			}
			delete(expected, file.Name())
			t.Logf("verified %s (%d observations)", file.Name(), len(want.Events))
		}
		for name := range expected {
			t.Errorf("missing %s", name)
		}
	}
}

// Compare canonical JSON to reject omitted zero counters, duplicate keys,
// unexpected fields and truncated or substituted paths.
func checkEvidence(raw []byte, want trace) error {
	canonical, err := json.Marshal(want)
	if err != nil {
		return err
	}
	var compact bytes.Buffer
	if json.Compact(&compact, raw) != nil || !bytes.Equal(compact.Bytes(), canonical) {
		return errors.New("record does not match the complete generated schedule")
	}
	return nil
}
