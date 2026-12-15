package main

import (
	"io"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
)

func TestMetadataRequestSizeLimit(t *testing.T) {
	t.Setenv("MAO_POD_UID", "pod-fixture")
	args := []string{"--root", t.TempDir(), "--pod-uid", "pod-fixture"}
	const request = `{"operation":"status"}`
	padded := request + strings.Repeat(" ", workspaceio.MaxBytes-len(request))
	for _, tt := range []struct {
		name string
		body string
		want int
	}{
		{"at limit", padded, 0},
		{"oversized whitespace", padded + " ", 2},
		{"hidden second request", padded + request, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := metadataOperation(t.Context(), args, strings.NewReader(tt.body), io.Discard); got != tt.want {
				t.Fatalf("exit code %d, want %d", got, tt.want)
			}
		})
	}
}
