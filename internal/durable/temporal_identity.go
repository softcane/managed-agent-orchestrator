package durable

import (
	"crypto/sha256"
	"encoding/hex"
)

// TemporalWorkflowID is the stable execution identity for an admitted task.
// Keep its encoding unchanged: accepted starts and retries depend on this ID.
func TemporalWorkflowID(namespace, taskID string) string {
	digest := sha256.Sum256([]byte(namespace + "\x00" + taskID))
	return "mao-" + hex.EncodeToString(digest[:])
}
