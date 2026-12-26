//go:build formal

package temporalstate

import (
	"testing"

	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

func TestFormalPool(t *testing.T) {
	type decision struct {
		Owner                  string
		Rejected, Sequence     int64
		Retired, Grant, Replay bool
	}
	cases := formal.Check[decision](t, "Pool", "INVARIANTS Pinned NoGhost Quarantine Export")
	for row := range cases {
		check := func(seq int64, want bool) {
			t.Helper()
			state := QueueState{Owner: row.Owner, Retired: map[string]bool{"a": row.Retired}, Rejected: map[string]int64{"a": row.Rejected}}
			if got := state.tryPool(PoolRequest{Owner: "a", Sequence: seq}); got != want {
				t.Fatalf("probe %d in %+v: grant=%t", seq, row, got)
			}
		}
		check(row.Sequence, row.Grant)
		if row.Sequence > 2 {
			check(row.Sequence-2, row.Replay)
		}
	}
	for _, tc := range []struct{ fault, invariant string }{
		{"forget", "NoGhost"}, {"skip", "NoGhost"}, {"steal", "Quarantine"}, {"resurrect", "NoGhost"}, {"releaseHeld", "Pinned"},
		{"none", "NoFallback"}, {"none", "NoSecondPass"}, {"none", "NoConcurrent"},
	} {
		formal.Reject(t, "Pool", tc.fault, tc.invariant)
	}
}
