package temporalpayload

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
)

// Addresses are keyed so filenames cannot be tested against guessed plaintext.
// Ciphertexts retain random nonces and the original wire format. The index and
// history object are hard links to the same encrypted bytes.
func (a *Archive) payloadID(data []byte) string {
	h := hmac.New(sha256.New, a.contentKey)
	_, _ = h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

func (a *Archive) putPayload(ctx context.Context, data []byte) (string, error) {
	if len(data) > maxArtifactBytes {
		return "", ErrInvalid
	}
	index := "payloads/" + a.payloadID(data)
	sealed, err := a.read(ctx, index)
	if errors.Is(err, ErrNotFound) {
		candidate := a.aead.Seal(nil, nil, data, []byte(inlineEncoding))
		if _, err = a.publish(ctx, "payloads", a.payloadID(data), candidate); err != nil {
			return "", err
		}
		sealed, err = a.read(ctx, index)
	}
	if err != nil {
		return "", err
	}
	original, err := a.aead.Open(nil, nil, sealed, []byte(inlineEncoding))
	if err != nil {
		return "", ErrInvalid
	}
	equal := bytes.Equal(original, data)
	clear(original)
	if !equal {
		return "", ErrConflict
	}
	digest := sha256.Sum256(sealed)
	id := hex.EncodeToString(digest[:])
	if err := ctx.Err(); err != nil {
		return "", err
	}
	r, err := os.OpenRoot(a.root)
	if err != nil {
		return "", ErrUnavailable
	}
	defer func() { _ = r.Close() }()
	if err = r.Link(index, "objects/"+id); err != nil && !errors.Is(err, os.ErrExist) {
		return "", ErrUnavailable
	}
	if err = syncDirectory(r, "objects"); err != nil {
		return "", err
	}
	stored, err := a.getCiphertext(ctx, id)
	if err != nil {
		return "", err
	}
	if !bytes.Equal(stored, sealed) {
		return "", ErrConflict
	}
	return id, nil
}
