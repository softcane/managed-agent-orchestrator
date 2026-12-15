package temporalpayload

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
)

func TestEncryptedPayloadSurvivesReopen(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	for _, tt := range []struct {
		name string
		size int
	}{{"inline", 32}, {"external", 256 * 1024}} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			writer, err := New(key, root)
			require.NoError(t, err)
			secret := strings.Repeat("s", tt.size)
			payload, err := writer.ToPayload(secret)
			require.NoError(t, err)
			require.NotContains(t, string(payload.Data), secret)
			require.Less(t, len(payload.Data), 129*1024)
			reader, err := New(key, root)
			require.NoError(t, err)
			var restored string
			require.NoError(t, reader.FromPayload(payload, &restored))
			require.Equal(t, secret, restored)
			wrong, err := New(bytes.Repeat([]byte{8}, 32), root)
			require.NoError(t, err)
			require.Error(t, wrong.FromPayload(payload, &restored))
		})
	}
}

func TestFinalEvidencePublicationIsImmutableAndConcurrent(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{4}, 32)
	a, err := NewArchive(key, root)
	require.NoError(t, err)
	ctx := context.Background()
	name := strings.Repeat("a", 64)
	_, err = a.Lookup(ctx, name)
	require.ErrorIs(t, err, ErrNotFound)
	data := []byte(`{"task_id":"stable","receipt":"original"}`)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := a.Publish(ctx, name, data); err != nil {
				t.Errorf("publish: %v", err)
			}
		})
	}
	wg.Wait()
	require.ErrorIs(t, a.Publish(ctx, name, []byte("changed")), ErrConflict)
	reopened, err := NewArchive(key, root)
	require.NoError(t, err)
	got, err := reopened.Lookup(ctx, name)
	require.NoError(t, err)
	require.Equal(t, data, got)
	info, err := os.Stat(filepath.Join(root, "named", name))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	entries, err := os.ReadDir(filepath.Join(root, "named"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestArchiveRejectsSymlinksAndHonorsCancellation(t *testing.T) {
	root := t.TempDir()
	a, err := NewArchive(bytes.Repeat([]byte{5}, 32), root)
	require.NoError(t, err)
	outside := filepath.Join(t.TempDir(), "private")
	require.NoError(t, os.WriteFile(outside, []byte("private"), 0o600))
	name := strings.Repeat("b", 64)
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "named", name)))
	_, err = a.Lookup(context.Background(), name)
	require.ErrorIs(t, err, ErrUnavailable)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, a.Publish(ctx, name, []byte("data")), context.Canceled)
}

func TestEncryptedPayloadRejectsCorruptionAndTraversal(t *testing.T) {
	root := t.TempDir()
	dc, err := New(bytes.Repeat([]byte{9}, 32), root)
	require.NoError(t, err)
	secret := strings.Repeat("provider-work-secret", 15000)
	payload, err := dc.ToPayload(secret)
	require.NoError(t, err)
	require.Equal(t, blobEncoding, string(payload.Metadata[converter.MetadataEncoding]))
	id := string(payload.Data)
	var restored string
	require.NoError(t, dc.FromPayload(payload, &restored))
	require.Equal(t, secret, restored)

	payload.Data = []byte("../outside")
	require.Error(t, dc.FromPayload(payload, &restored))
	payload.Data = []byte(id)
	object := filepath.Join(root, "objects", id)
	ciphertext, err := os.ReadFile(object)
	require.NoError(t, err)
	require.NotContains(t, string(ciphertext), secret)
	ciphertext[len(ciphertext)-1] ^= 1
	require.NoError(t, os.WriteFile(object, ciphertext, 0o600))
	err = dc.FromPayload(payload, &restored)
	require.Error(t, err)
	require.NotContains(t, err.Error(), root)
	require.NotContains(t, err.Error(), secret)
}

func TestMissingPayloadBlocksReplayInsteadOfClosingTask(t *testing.T) {
	root := t.TempDir()
	dc, err := New(bytes.Repeat([]byte{1}, 32), root)
	require.NoError(t, err)
	p, err := dc.ToPayload(strings.Repeat("large", 50000))
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(filepath.Join(root, "objects")))
	var value string
	err = dc.FromPayload(p, &value)
	var taskFailure *converter.WorkflowTaskFailureError
	require.ErrorAs(t, err, &taskFailure)
}
