package temporalstate

import (
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
)

func TestFinalInspectionArchivePreservesAppliedCleanup(t *testing.T) {
	t.Parallel()
	archive, _ := newClientArchive(t)
	state := finalArchiveFixture()
	ns, id := state.Graph.Namespace, state.Graph.ID
	state.Graph.Workflow.InspectionRetention = true
	state.Receipt.Workflow.InspectionRetention = true
	state.Durable.InspectionRetention = true
	state.Graph.StopRequested = true
	state.Graph.Members = []graph.Member{{
		ID: "worker", ExecutionID: "current", Attempt: 2, Materialized: true, State: task.Closed,
		PriorExecutions: []graph.ExecutionRef{{ID: "previous", Attempt: 1, SessionID: "previous-session"}},
	}}
	member := state.Graph.Members[0]
	prior := member.PriorExecutions[0]
	state.Executions[member.ExecutionID] = task.Record{
		ID: member.ExecutionID, ParentID: id, Namespace: ns, WorkItemID: member.ID,
		Attempt: member.Attempt, State: task.Closed, PurgeRequested: true,
	}
	state.Executions[prior.ID] = task.Record{
		ID: prior.ID, ParentID: id, Namespace: ns, WorkItemID: member.ID,
		Attempt: prior.Attempt, SessionID: prior.SessionID, State: task.Closed, PurgeRequested: true,
	}
	done := time.Date(2026, time.November, 30, 10, 0, 0, 0, time.UTC)
	state.Durable.CleanupRequested = true
	state.Durable.AppliedSequence = 1
	state.Durable.Commands = []durable.Command{{
		Receipt: durable.Receipt{ID: "cleanup-receipt", Namespace: ns, TaskID: id, RequestID: "cleanup-key",
			Kind: "cleanup", Actor: "owner", State: durable.Saved, CreatedAt: done},
		Input: durable.CommandInput{Kind: "cleanup"}, Digest: "cleanup-digest", Sequence: 1,
		State: durable.Applied, DeliveredAt: &done, AppliedAt: &done,
	}}
	temporal := &archiveQueryClient{state: state}
	store := NewClient(temporal, Config{Archive: archive, Namespace: ns})
	if err := store.ArchiveTask(t.Context(), ns, id); err != nil {
		t.Fatalf("verified cleanup did not archive: %v", err)
	}
	temporal.queryErr = errors.New("no poller for pinned version")

	record, err := store.Workflows().Get(t.Context(), ns, id)
	if err != nil || record.State != "closed" || !record.Workflow.InspectionRetention ||
		!reflect.DeepEqual(record.Members, state.Graph.Members) {
		t.Fatalf("archived inspection graph = %+v, %v", record, err)
	}
	commands, err := store.Durable().Get(t.Context(), ns, id)
	if err != nil || !commands.CleanupRequested || commands.AppliedSequence != 1 ||
		!reflect.DeepEqual(commands.Commands, state.Durable.Commands) {
		t.Fatalf("archived cleanup evidence = %+v, %v", commands, err)
	}
	if len(temporal.queries) != 1 || temporal.queries[0].Kind != "state" {
		t.Fatalf("expected the archive capture to be the only worker query, got %v", temporal.queries)
	}
}

type admissionHistoryClient struct {
	archiveQueryClient
	event      *historypb.HistoryEvent
	historyIDs []string
}

func (c *admissionHistoryClient) GetWorkflowHistory(_ context.Context, workflowID, _ string, _ bool, _ enumspb.HistoryEventFilterType) client.HistoryEventIterator {
	c.historyIDs = append(c.historyIDs, workflowID)
	return &startedEventIterator{event: c.event}
}

type startedEventIterator struct{ event *historypb.HistoryEvent }

func (i *startedEventIterator) HasNext() bool { return i.event != nil }

func (i *startedEventIterator) Next() (*historypb.HistoryEvent, error) {
	if !i.HasNext() {
		return nil, io.EOF
	}
	event := i.event
	i.event = nil
	return event, nil
}

func TestAdmissionReplayUsesHistoryWhenArchiveIsMissing(t *testing.T) {
	t.Parallel()
	archive, root := newClientArchive(t)
	dc, err := temporalpayload.New(make([]byte, 32), root)
	if err != nil {
		t.Fatal(err)
	}
	ns, key := archiveTestNamespace, archiveTestKey
	id := TaskID(ns, key)
	initial := New(graph.Record{Namespace: ns, ID: id, ExecutionBackend: durable.Backend, State: "accepted", Text: "original goal"}, "original-digest")
	payloads, err := dc.ToPayloads(struct {
		State *State `json:"state"`
	}{State: initial})
	if err != nil {
		t.Fatal(err)
	}
	temporal := &admissionHistoryClient{
		archiveQueryClient: archiveQueryClient{queryErr: errors.New("no poller for pinned version")},
		event: &historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{Input: payloads},
			},
		},
	}
	store := NewClient(temporal, Config{Archive: archive, Namespace: ns, DataConverter: dc})

	receipt, found, err := store.Workflows().Replay(t.Context(), ns, key, initial.Digest)
	if err != nil || !found || !reflect.DeepEqual(receipt, initial.Receipt) {
		t.Fatalf("admission replay from history = %+v, %t, %v", receipt, found, err)
	}
	if _, _, err := store.Workflows().Replay(t.Context(), ns, key, "conflicting-digest"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("conflicting admission replay from history = %v", err)
	}
	workflowID := durable.TemporalWorkflowID(ns, id)
	if len(temporal.queries) != 0 || !reflect.DeepEqual(temporal.historyIDs, []string{workflowID, workflowID}) {
		t.Fatalf("expected only history reads for the admitted identity, got history %v and queries %v", temporal.historyIDs, temporal.queries)
	}
}
