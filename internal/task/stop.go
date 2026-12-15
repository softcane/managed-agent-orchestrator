package task

import (
	"context"
	"errors"
	"time"
)

// RequestStop durably requests cleanup without discarding task evidence.
func (e *Engine) RequestStop(ctx context.Context, namespace, id string) (record Record, err error) {
	release, locked, err := e.store.TryLock(ctx, id)
	if err != nil {
		return Record{}, err
	}
	if !locked {
		return Record{}, ErrUnavailable
	}
	defer func() { err = errors.Join(err, release()) }()
	record, err = e.store.Get(ctx, namespace, id)
	if err != nil || record.StopRequested || record.State == Closed {
		return record, err
	}
	record.StopRequested = true
	record.State = Stopping
	record.UpdatedAt = time.Now().UTC()
	return e.store.Save(ctx, record, record.Revision)
}
