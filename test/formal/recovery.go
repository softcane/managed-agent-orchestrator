//go:build formal || integration

package formal

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Observation contains only controlled fixture labels and mutation counts.
// Never include response bodies, session identifiers or credential material.
type Observation struct {
	Result  string `json:"result"`
	Creates int    `json:"creates"`
	Deletes int    `json:"deletes"`
	Polls   int    `json:"polls"`
}

type event struct {
	Action string `json:"action"`
	Observation
}

type trace struct {
	Scenario string  `json:"scenario"`
	Events   []event `json:"events"`
}

// Schedules groups complete fault sequences by scenario.
type Schedules map[string][][]event

// Generate enumerates terminal paths in TLC and gives them stable indices.
func Generate(t *testing.T) Schedules {
	t.Helper()
	type path struct{ Scenario, Steps string }
	rows := Check[path](t, "Recovery", "INVARIANTS Safe Export")
	schedules := make(Schedules)
	for r := range rows {
		var events []event
		if err := json.Unmarshal([]byte(r.Steps), &events); err != nil {
			t.Fatal(err)
		}
		schedules[r.Scenario] = append(schedules[r.Scenario], events)
	}
	want := map[string]int{"create": 2, "claim": 1, "cancel": 1, "review": 2, "workspace": 1}
	if len(schedules) != len(want) {
		t.Fatal("unexpected set of recovery scenarios")
	}
	for name, n := range want {
		paths := schedules[name]
		if len(paths) != n {
			t.Fatalf("%s: TLC returned %d schedules, expected %d", name, len(paths), n)
		}
		byAction := func(a, b []event) int {
			return slices.CompareFunc(a, b, func(x, y event) int { return strings.Compare(x.Action, y.Action) })
		}
		slices.SortFunc(paths, byAction)
		for i, path := range paths {
			if len(path) == 0 || (i > 0 && byAction(paths[i-1], path) == 0) {
				t.Fatalf("%s: empty or ambiguous sequence of actions", name)
			}
		}
	}
	return schedules
}

func (s Schedules) validate(got trace) error {
	for _, path := range s[got.Scenario] {
		if slices.Equal(path, got.Events) {
			return nil
		}
	}
	return fmt.Errorf("no complete TLC path matches %s (%d observations)", got.Scenario, len(got.Events))
}

// Run gives the driver only the requested action. It must determine the
// outcome independently from the application and its external resources.
func (s Schedules) Run(t *testing.T, dir, scenario string, index int, drive func(string) Observation) {
	t.Helper()
	path := s[scenario][index]
	got := trace{Scenario: scenario}
	// Invalidate any previous success before touching the fixture. A failed
	// driver leaves only the last verified prefix for diagnosis.
	save := func() {
		t.Helper()
		raw, err := json.MarshalIndent(got, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("trace-%s-%d.json", scenario, index)
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	save()
	for _, expected := range path {
		observation := drive(expected.Action)
		got.Events = append(got.Events, event{expected.Action, observation})
		if observation != expected.Observation {
			t.Fatalf("%s step %d (%s): observed %+v, TLC expected %+v", scenario, len(got.Events), expected.Action, observation, expected.Observation)
		}
		save()
	}
	if err := s.validate(got); err != nil {
		t.Fatal(err)
	}
	t.Logf("matched %s schedule %d, %d observations", scenario, index, len(got.Events))
}
