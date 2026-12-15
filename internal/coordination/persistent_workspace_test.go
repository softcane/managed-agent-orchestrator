package coordination

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type persistentPreparationWorkspace struct {
	Workspace
	records          *preparationRecords
	podID, storageID string
	prepared         bool
	releases         int
	initializations  int
}

func (w *persistentPreparationWorkspace) Prepared(context.Context, task.Record) (string, bool, error) {
	return w.podID, w.prepared, nil
}
func (w *persistentPreparationWorkspace) StorageIdentity(context.Context, task.Record, string) (string, error) {
	return w.storageID, nil
}
func (w *persistentPreparationWorkspace) Initialized(context.Context, task.Record) error {
	w.initializations++
	return nil
}

func (w *persistentPreparationWorkspace) Release(_ context.Context, record task.Record) error {
	if !slices.ContainsFunc(w.records.record.Restorations, func(receipt durable.Restoration) bool {
		return receipt.MemberID == record.WorkItemID && receipt.Attempt == record.Attempt &&
			receipt.WorkspaceID == w.podID && receipt.StorageID == w.storageID
	}) {
		return errors.New("release preceded durable receipt for the active workspace")
	}
	w.releases++
	w.prepared = true
	return nil
}

func TestPersistentPreparationRequiresVerifiedStorageBeforeRelease(t *testing.T) {
	for _, scenario := range []string{"same-pvc", "same-pod-retry", "new-attempt", "different-pvc", "legacy-receipt", "unreconciled-pod", "emptydir"} {
		t.Run(scenario, func(t *testing.T) {
			deadline := time.Now().Add(time.Hour)
			records := &preparationRecords{record: durable.Task{Namespace: "ns", ID: "team", Backend: durable.Backend, Revision: 1,
				ContractVersion: task.DeadlineContract, Deadline: deadline, DesiredState: durable.Running, State: durable.Running,
				WorkItems: []durable.WorkItem{{ID: "worker", Role: "worker", ActiveAttempt: 1, Attempts: []durable.Attempt{{Generation: 1, ExecutionID: "execution"}}}}}}
			service, err := durable.NewService(records)
			if err != nil {
				t.Fatal(err)
			}
			ws := &persistentPreparationWorkspace{records: records, podID: "pod-1", storageID: "pvc-1"}
			if scenario == "emptydir" {
				ws.storageID = ""
			}
			execution := task.Record{Namespace: "ns", ID: "execution", ParentID: "team", WorkItemID: "worker", Attempt: 1}
			tools := Tools{Records: service, Graphs: preparationGraph{record: workflow.Record{ID: "team", Namespace: "ns", Deadline: deadline,
				Repositories: map[string]task.RepositorySnapshot{"repo": {Revision: "saved"}}}},
				Executions: preparationExecution{record: execution}, Workspace: ws}
			if err := tools.PrepareExecution(t.Context(), "ns", "team", "worker", "execution"); err != nil {
				t.Fatal(err)
			}
			ws.prepared = false
			ws.podID = "pod-2"
			switch scenario {
			case "same-pvc":
				execution.WorkspacePod = &task.PodIdentity{Name: "pod", UID: "pod-2", WorkspaceUID: "pvc-1"}
				execution.PodRestarts = []task.FailedPod{{Name: "pod", UID: "pod-1", WorkspaceUID: "pvc-1"}}
				tools.Executions = preparationExecution{record: execution}
			case "same-pod-retry":
				ws.podID = "pod-1"
			case "different-pvc":
				ws.storageID = "pvc-2"
			case "legacy-receipt":
				records.record.Restorations[0].StorageID = ""
			case "new-attempt":
				records.record.WorkItems[0].Attempts[0].Revoked = true
				records.record.WorkItems[0].Attempts = append(records.record.WorkItems[0].Attempts, durable.Attempt{Generation: 2, ExecutionID: "execution-2"})
				records.record.WorkItems[0].ActiveAttempt = 2
				execution.Attempt = 2
				execution.ID = "execution-2"
				tools.Executions = preparationExecution{record: execution}
				ws.storageID = "pvc-2"
			}
			err = tools.PrepareExecution(t.Context(), "ns", "team", "worker", execution.ID)
			switch scenario {
			case "different-pvc", "legacy-receipt", "unreconciled-pod":
				if !errors.Is(err, task.ErrConflict) || ws.initializations != 1 || ws.releases != 1 {
					t.Fatalf("unproven storage was modified or released: %v initializations=%d releases=%d", err, ws.initializations, ws.releases)
				}
			case "emptydir", "new-attempt":
				if err != nil || ws.initializations != 2 || ws.releases != 2 {
					t.Fatalf("new workspace did not restore pinned commit: %v", err)
				}
			default:
				if err != nil || ws.initializations != 2 || ws.releases != 2 {
					t.Fatalf("existing workspace failed preparation: %v initializations=%d", err, ws.initializations)
				}
			}
			if scenario == "same-pvc" {
				ws.podID = "pod-3"
				execution.WorkspacePod = &task.PodIdentity{Name: "pod", UID: "pod-3", WorkspaceUID: "pvc-1"}
				execution.PodRestarts = append(execution.PodRestarts, task.FailedPod{Name: "pod", UID: "pod-2", WorkspaceUID: "pvc-1"})
				tools.Executions = preparationExecution{record: execution}
				ws.prepared = false
				if err := tools.PrepareExecution(t.Context(), "ns", "team", "worker", execution.ID); err != nil {
					t.Fatal(err)
				}
				if ws.initializations != 3 || ws.releases != 3 {
					t.Fatal("second Pod replacement did not prepare and release the workspace")
				}
				for _, receipt := range records.record.Restorations {
					if receipt.StorageID != "pvc-1" {
						t.Fatal("preparation lost persistent storage identity")
					}
				}
			}
		})
	}
}
