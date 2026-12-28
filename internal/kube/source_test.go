package kube

import (
	"strings"
	"testing"
)

func TestValidNativeID(t *testing.T) {
	for _, id := range []string{"native-id", strings.Repeat("x", 256)} {
		if !validNativeID(id) {
			t.Errorf("rejected valid native ID of length %d", len(id))
		}
	}
	for _, id := range []string{"", "white space", "tab\tcharacter", "nul\x00character", strings.Repeat("x", 257)} {
		if validNativeID(id) {
			t.Errorf("accepted invalid native ID %q", id)
		}
	}
}
