package workflow

import (
	"context"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type fixtureWorkflowStore struct {
	Store
	saves int
	saved Record
}

func (s *fixtureWorkflowStore) Save(_ context.Context, record Record, _ int64) (Record, error) {
	s.saves++
	record.Revision++
	s.saved = record
	return record, nil
}

func (s *fixtureWorkflowStore) Get(_ context.Context, ns, id string) (Record, error) {
	if s.saved.Namespace != ns || s.saved.ID != id {
		return Record{}, task.ErrNotFound
	}
	return s.saved, nil
}

func (*fixtureWorkflowStore) TryLock(context.Context, string) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}

type fixtureExecutionStore struct {
	task.Store
	records map[string]task.Record
}

func (s fixtureExecutionStore) Get(_ context.Context, _, id string) (task.Record, error) {
	r, ok := s.records[id]
	if !ok {
		return task.Record{}, task.ErrNotFound
	}
	return r, nil
}
