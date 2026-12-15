package task

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"strconv"
)

// HistoryPageStore preserves encrypted provider read progress between activity attempts.
type HistoryPageStore interface {
	LoadHistoryPage(ctx context.Context, namespace, taskID, scan, cursor string) ([]byte, error)
	SaveHistoryPage(ctx context.Context, namespace, taskID, scan, cursor string, page []byte) error
	ClearHistoryScan(ctx context.Context, namespace, taskID, scan string) error
}

// HistoryScan scopes a read-only walk to one execution, operation, and query.
// Each native request must still verify ownership using its current account.
type HistoryScan struct {
	store      HistoryPageStore
	namespace  string
	taskID     string
	rawKey     []string
	completed  *[]HistoryScan
	keepPrefix bool
}

// NewHistoryScan creates an optional continuation for deadline-contract reads.
func NewHistoryScan(store HistoryPageStore, request CreateRequest, scope, operation string, identity ...string) HistoryScan {
	if store == nil {
		return HistoryScan{}
	}
	parent := request.ParentTaskID
	if parent == "" {
		parent = request.TaskID
	}
	key := append([]string{"provider-history-v1", scope, request.TaskID, operation}, identity...)
	return HistoryScan{store: store, namespace: request.Namespace, taskID: parent, rawKey: key}
}

// KeepPrefix retains nonterminal pages of a provider's immutable chronological event history.
// The terminal page is fetched again on every read, including after a restart.
func (s HistoryScan) KeepPrefix() HistoryScan {
	s.keepPrefix = true
	return s
}

// Query scopes the history continuation to the provider path and initial query.
func (s HistoryScan) Query(path, query string) HistoryScan {
	s.rawKey = append(append([]string(nil), s.rawKey...), path, query)
	return s
}

// Load reads a previously fetched page under the exact opaque native cursor.
func (s HistoryScan) Load(ctx context.Context, cursor string, page any) (bool, error) {
	if s.store == nil {
		return false, nil
	}
	data, err := s.store.LoadHistoryPage(ctx, s.namespace, s.taskID, historyDigest(s.rawKey), historyDigest([]string{cursor}))
	if err != nil {
		return false, fmt.Errorf("%w: read provider history progress", ErrUnavailable)
	}
	if data == nil {
		return false, nil
	}
	if json.Unmarshal(data, page) != nil {
		return false, fmt.Errorf("%w: invalid saved provider history page", ErrUnknown)
	}
	return true, nil
}

// Save records a nonterminal page only after the adapter validates it.
func (s HistoryScan) Save(ctx context.Context, cursor string, page any) error {
	if s.store == nil {
		return nil
	}
	data, err := json.Marshal(page)
	if err != nil {
		return fmt.Errorf("%w: encode provider history progress", ErrUnknown)
	}
	if err := s.store.SaveHistoryPage(ctx, s.namespace, s.taskID, historyDigest(s.rawKey), historyDigest([]string{cursor}), data); err != nil {
		return fmt.Errorf("%w: save provider history progress", ErrUnavailable)
	}
	return nil
}

// Complete drops intermediate pages when the adapter reaches authoritative evidence.
func (s HistoryScan) Complete(ctx context.Context) error {
	if s.store == nil || s.keepPrefix {
		return nil
	}
	if s.completed != nil {
		*s.completed = append(*s.completed, s)
		return nil
	}
	return s.clear(ctx)
}

func (s HistoryScan) clear(ctx context.Context) error {
	if err := s.store.ClearHistoryScan(ctx, s.namespace, s.taskID, historyDigest(s.rawKey)); err != nil {
		return fmt.Errorf("%w: clear provider history progress", ErrUnavailable)
	}
	return nil
}

func historyDigest(parts []string) string {
	sum := sha256.New()
	for _, part := range parts {
		writeDigestPart(sum, part)
	}
	return hex.EncodeToString(sum.Sum(nil))
}

func writeDigestPart(sum hash.Hash, part string) {
	_, _ = sum.Write([]byte(strconv.Itoa(len(part))))
	_, _ = sum.Write([]byte{':'})
	_, _ = sum.Write([]byte(part))
}

type historyRequestKey struct{}

// WithHistoryRequest scopes provider inspector calls that only receive a binding.
func WithHistoryRequest(ctx context.Context, request CreateRequest) context.Context {
	return context.WithValue(ctx, historyRequestKey{}, request)
}

// HistoryRequest retrieves the durable execution identity for provider inspectors.
func HistoryRequest(ctx context.Context) CreateRequest {
	request, _ := ctx.Value(historyRequestKey{}).(CreateRequest)
	return request
}

type historyScanKey struct{}

// WithHistoryScan attaches an operation-specific continuation to native pagination.
func WithHistoryScan(ctx context.Context, scan HistoryScan) context.Context {
	if scan.store == nil {
		return ctx
	}
	return context.WithValue(ctx, historyScanKey{}, scan)
}

// HistoryScanForQuery returns the continuation for the original provider query.
func HistoryScanForQuery(ctx context.Context, path, query string) HistoryScan {
	scan, _ := ctx.Value(historyScanKey{}).(HistoryScan)
	scan.completed, _ = ctx.Value(historyOperationKey{}).(*[]HistoryScan)
	return scan.Query(path, query)
}

type historyOperationKey struct{}

// WithHistoryOperation defers cleanup until every query in one operation succeeds.
func WithHistoryOperation(ctx context.Context) (context.Context, func() error) {
	var completed []HistoryScan
	return context.WithValue(ctx, historyOperationKey{}, &completed), func() error {
		for _, scan := range completed {
			if err := scan.clear(ctx); err != nil {
				return err
			}
		}
		return nil
	}
}
