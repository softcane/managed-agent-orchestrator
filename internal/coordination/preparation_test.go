package coordination

import (
	"context"
	"encoding/json"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type preparationRecords struct {
	durable.Store
	record durable.Task
}

func (s *preparationRecords) Get(context.Context, string, string) (durable.Task, error) {
	raw, _ := json.Marshal(s.record)
	var result durable.Task
	_ = json.Unmarshal(raw, &result)
	return result, nil
}
func (s *preparationRecords) Save(_ context.Context, next durable.Task, expected int64) (durable.Task, error) {
	if s.record.Revision != expected {
		return durable.Task{}, task.ErrConflict
	}
	if err := durable.ValidateUpdateAt(s.record, next, time.Now()); err != nil {
		return durable.Task{}, err
	}
	next.Revision++
	s.record = next
	return next, nil
}

type preparationGraph struct {
	workflow.Store
	record workflow.Record
}

func (s preparationGraph) Get(context.Context, string, string) (workflow.Record, error) {
	return s.record, nil
}

type preparationExecution struct {
	task.Store
	record task.Record
}

func (s preparationExecution) Get(context.Context, string, string) (task.Record, error) {
	return s.record, nil
}
