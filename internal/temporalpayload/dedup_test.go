package temporalpayload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"

	"github.com/stretchr/testify/require"
)

func TestRepeatedLargePayloadReusesDurableObject(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{9}, 32)
	dc, err := New(key, root)
	require.NoError(t, err)
	value := strings.Repeat("recorded-task-state", 20000)
	first, err := dc.ToPayload(value)
	require.NoError(t, err)
	for range 20 {
		dc, err = New(key, root)
		require.NoError(t, err)
		next, err := dc.ToPayload(value)
		require.NoError(t, err)
		var got string
		require.NoError(t, dc.FromPayload(next, &got))
		require.Equal(t, value, got)
	}
	entries, err := os.ReadDir(filepath.Join(root, "objects"))
	require.NoError(t, err)
	require.Len(t, entries, 1, "unchanged state must not create another durable object")
	var got string
	require.NoError(t, dc.FromPayload(first, &got))
	require.Equal(t, value, got)
}

func TestContentPublicationConcurrentAndKeySeparated(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{9}, 32)
	value := strings.Repeat("secret", 40000)
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			dc, err := New(key, root)
			if err != nil {
				t.Error(err)
				return
			}
			_, err = dc.ToPayload(value)
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	entries, err := os.ReadDir(filepath.Join(root, "objects"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	other, err := New(bytes.Repeat([]byte{8}, 32), root)
	require.NoError(t, err)
	_, err = other.ToPayload(value)
	require.NoError(t, err)
	entries, err = os.ReadDir(filepath.Join(root, "objects"))
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestLegacyOverflowRemainsReadable(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{3}, 32)
	archive, err := NewArchive(key, root)
	require.NoError(t, err)
	value := strings.Repeat("legacy", 30000)
	p, err := converter.GetDefaultDataConverter().ToPayload(value)
	require.NoError(t, err)
	raw, err := proto.Marshal(p)
	require.NoError(t, err)
	id, err := archive.putCiphertext(context.Background(), archive.aead.Seal(nil, nil, raw, []byte(inlineEncoding)))
	require.NoError(t, err)
	dc, err := New(key, root)
	require.NoError(t, err)
	var got string
	require.NoError(t, dc.FromPayload(&commonpb.Payload{Metadata: map[string][]byte{converter.MetadataEncoding: []byte(blobEncoding)}, Data: []byte(id)}, &got))
	require.Equal(t, value, got)
}

func TestContentCorruptionCannotBeOverwrittenByRetry(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{2}, 32)
	dc, err := New(key, root)
	require.NoError(t, err)
	value := strings.Repeat("x", 200000)
	p, err := dc.ToPayload(value)
	require.NoError(t, err)
	name := filepath.Join(root, "objects", string(p.Data))
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	raw[len(raw)-1] ^= 1
	require.NoError(t, os.WriteFile(name, raw, 0600))
	var got string
	require.Error(t, dc.FromPayload(p, &got))
	_, err = dc.ToPayload(value)
	require.Error(t, err)
	after, err := os.ReadFile(name)
	require.NoError(t, err)
	require.Equal(t, raw, after)
}

func TestContentIndexUsesHardLinkAndLegacyWireFormat(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{5}, 32)
	value := strings.Repeat("hard-linked", 30000)
	dc, err := New(key, root)
	require.NoError(t, err)
	payload, err := dc.ToPayload(value)
	require.NoError(t, err)
	require.Equal(t, blobEncoding, string(payload.Metadata[converter.MetadataEncoding]))
	indexes, err := os.ReadDir(filepath.Join(root, "payloads"))
	require.NoError(t, err)
	require.Len(t, indexes, 1)
	indexInfo, err := os.Stat(filepath.Join(root, "payloads", indexes[0].Name()))
	require.NoError(t, err)
	objectInfo, err := os.Stat(filepath.Join(root, "objects", string(payload.Data)))
	require.NoError(t, err)
	require.True(t, os.SameFile(indexInfo, objectInfo))
	archive, err := NewArchive(key, root)
	require.NoError(t, err)
	sealed, err := archive.getCiphertext(context.Background(), string(payload.Data))
	require.NoError(t, err)
	plain, err := archive.aead.Open(nil, nil, sealed, []byte(inlineEncoding))
	require.NoError(t, err)
	var oldPayload commonpb.Payload
	require.NoError(t, proto.Unmarshal(plain, &oldPayload))
	var restored string
	require.NoError(t, converter.GetDefaultDataConverter().FromPayload(&oldPayload, &restored))
	require.Equal(t, value, restored)
}

func TestContentIndexCannotRedirectToAnotherPayload(t *testing.T) {
	root := t.TempDir()
	key := bytes.Repeat([]byte{6}, 32)
	dc, err := New(key, root)
	require.NoError(t, err)
	first := strings.Repeat("first", 50000)
	second := strings.Repeat("second", 50000)
	a, err := dc.ToPayload(first)
	require.NoError(t, err)
	b, err := dc.ToPayload(second)
	require.NoError(t, err)
	archive, err := NewArchive(key, root)
	require.NoError(t, err)
	underlying, err := converter.GetDefaultDataConverter().ToPayload(first)
	require.NoError(t, err)
	plain, err := (proto.MarshalOptions{Deterministic: true}).Marshal(underlying)
	require.NoError(t, err)
	index := filepath.Join(root, "payloads", archive.payloadID(plain))
	require.NoError(t, os.Remove(index))
	require.NoError(t, os.Link(filepath.Join(root, "objects", string(b.Data)), index))
	_, err = dc.ToPayload(first)
	require.Error(t, err)
	// A corrupt reuse index cannot corrupt or erase the historical ciphertext.
	var got string
	require.NoError(t, dc.FromPayload(a, &got))
	require.Equal(t, first, got)
}

// Produce the historical ciphertext-addressed format for compatibility tests only.
func (a *Archive) putCiphertext(ctx context.Context, data []byte) (string, error) {
	digest := sha256.Sum256(data)
	id := hex.EncodeToString(digest[:])
	_, err := a.publish(ctx, "objects", id, data)
	if err != nil {
		return "", err
	}
	return id, nil
}
