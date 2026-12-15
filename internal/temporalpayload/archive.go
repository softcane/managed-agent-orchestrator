// Package temporalpayload encrypts Temporal payloads and stores immutable overflow artifacts.
package temporalpayload

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// Artifact errors deliberately omit local paths, payloads and cryptographic details.
var (
	ErrInvalid     = errors.New("invalid encrypted artifact")
	ErrUnavailable = errors.New("encrypted artifact unavailable")
	ErrNotFound    = errors.New("encrypted artifact not found")
	ErrConflict    = errors.New("immutable artifact conflict")
)

const maxArtifactBytes = 64 << 20

// Archive stores encrypted immutable blobs. It owns no mutable task state.
// All replicas must use the same durable root and key. Files are retained until
// the installation owner retires every history and task that can reference them.
type Archive struct {
	root       string
	aead       cipher.AEAD
	contentKey []byte
}

// NewArchive requires an absolute directory and a 32-byte AES key.
func NewArchive(key []byte, root string) (*Archive, error) {
	if len(key) != 32 || !filepath.IsAbs(root) || filepath.Clean(root) != root || root == "/" {
		return nil, ErrInvalid
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrInvalid
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, ErrUnavailable
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer func() { _ = r.Close() }()
	for _, name := range []string{"objects", "named", "payloads"} {
		if err := r.Mkdir(name, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, ErrUnavailable
		}
		info, err := r.Lstat(name)
		if err != nil || !info.IsDir() {
			return nil, ErrUnavailable
		}
	}
	if err := syncDirectory(r, "."); err != nil {
		return nil, err
	}
	derive := hmac.New(sha256.New, key)
	_, _ = derive.Write([]byte("mao/payload-address/v2"))
	return &Archive{root: root, aead: aead, contentKey: derive.Sum(nil)}, nil
}

// Publish atomically publishes final evidence under a caller-derived SHA-256 name.
// An exact retry succeeds; different content cannot overwrite a published object.
func (a *Archive) Publish(ctx context.Context, name string, data []byte) error {
	if !validID(name) || len(data) > maxArtifactBytes {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sealed := a.aead.Seal(nil, nil, data, []byte("mao/final/v1/"+name))
	written, err := a.publish(ctx, "named", name, sealed)
	if err != nil || written {
		return err
	}
	original, err := a.Lookup(ctx, name)
	if err != nil {
		return err
	}
	if !bytes.Equal(original, data) {
		return ErrConflict
	}
	return nil
}

// Lookup reads a final evidence object after Temporal history retention expires.
func (a *Archive) Lookup(ctx context.Context, name string) ([]byte, error) {
	if !validID(name) {
		return nil, ErrInvalid
	}
	sealed, err := a.read(ctx, "named/"+name)
	if err != nil {
		return nil, err
	}
	data, err := a.aead.Open(nil, nil, sealed, []byte("mao/final/v1/"+name))
	if err != nil {
		return nil, ErrInvalid
	}
	return data, nil
}

func (a *Archive) getCiphertext(ctx context.Context, id string) ([]byte, error) {
	if !validID(id) {
		return nil, ErrInvalid
	}
	data, err := a.read(ctx, "objects/"+id)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != id {
		return nil, ErrInvalid
	}
	return data, nil
}

func (a *Archive) read(ctx context.Context, name string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, err := os.OpenRoot(a.root)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer func() { _ = r.Close() }()
	info, err := r.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxArtifactBytes+int64(a.aead.Overhead()) {
		return nil, ErrUnavailable
	}
	f, err := r.Open(name)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxArtifactBytes+int64(a.aead.Overhead())+1))
	if err != nil || len(data) > maxArtifactBytes+a.aead.Overhead() {
		return nil, ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

func (a *Archive) publish(ctx context.Context, dir, name string, data []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r, err := os.OpenRoot(a.root)
	if err != nil {
		return false, ErrUnavailable
	}
	defer func() { _ = r.Close() }()
	// os.Root has no CreateTemp. Use an unpredictable name with exclusive creation
	// so all file operations stay confined to the opened root.
	tmp := dir + "/.pending-" + rand.Text()
	f, err := r.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return false, ErrUnavailable
	}
	defer func() { _ = r.Remove(tmp) }()
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return false, ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Linking is atomic and cannot replace an existing published object.
	linkErr := r.Link(tmp, dir+"/"+name)
	if linkErr != nil && !errors.Is(linkErr, os.ErrExist) {
		return false, ErrUnavailable
	}
	if err := syncDirectory(r, dir); err != nil {
		return false, err
	}
	return linkErr == nil, nil
}

func syncDirectory(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return ErrUnavailable
	}
	defer func() { _ = dir.Close() }()
	if err := dir.Sync(); err != nil {
		return ErrUnavailable
	}
	return nil
}

func validID(id string) bool {
	if len(id) != sha256.Size*2 {
		return false
	}
	for _, c := range id {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
