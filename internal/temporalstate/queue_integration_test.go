//go:build integration

package temporalstate

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func TestQueueReservationSurvivesRolloverAndWorkerRestart(t *testing.T) {
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("TEMPORAL_ADDRESS required")
	}
	t.Run("original poll", func(t *testing.T) { checkQueueRollover(t, address, false) })
	t.Run("cleanup only", func(t *testing.T) { checkQueueRollover(t, address, true) })
}

func checkQueueRollover(t *testing.T, address string, unpolled bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: address})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	queue := "queue-test-" + rand.Text()
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflowWithOptions(QueueWorkflow, workflow.RegisterOptions{Name: QueueWorkflowName})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { w.Stop() }()
	store := NewClient(c, Config{TaskQueue: queue})
	record := task.Record{ID: "execution-one", Namespace: "team-a", Workflow: task.Workflow{Binding: task.Binding{Provider: "anthropic", EnvironmentID: "environment-" + rand.Text(), Account: "alias-one", Mode: task.OrchestratorManaged}}}
	record.Workflow.Binding = nativeQueueAuthorityFixture(record.Workflow.Binding)
	id := queueID(record)
	defer func() { _ = c.TerminateWorkflow(context.WithoutCancel(ctx), id, "", "test teardown") }()
	if err := store.reserveQueue(ctx, record); err != nil {
		t.Fatal(err)
	}
	first, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	originalRun := first.RawResponse.WorkflowExecutionInfo.Execution.RunId
	command := func(cmd QueueCommand) bool {
		t.Helper()
		h, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: id, UpdateName: "reserve", WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{cmd}})
		if err != nil {
			t.Fatal(err)
		}
		var acquired bool
		if err := h.Get(ctx, &acquired); err != nil {
			t.Fatal(err)
		}
		return acquired
	}
	other := record
	other.Namespace = "team-b"
	other.ID = "execution-two"
	other.Workflow.Binding.Account = "alias-two"
	other.Workflow.Binding.ProfileName = "alternate-profile"
	if queueID(other) != id {
		t.Fatal("profile, account alias or task namespace split the native queue")
	}
	for i := 0; i < 210; i++ {
		if command(QueueCommand{Owner: other.Namespace + "/" + other.ID}) {
			t.Fatal("competing task acquired reserved queue")
		}
	}
	after, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	if after.RawResponse.WorkflowExecutionInfo.Execution.RunId == originalRun {
		t.Fatal("rejected requests failed to roll over history")
	}
	w.Stop()
	w = worker.New(c, queue, worker.Options{})
	w.RegisterWorkflowWithOptions(QueueWorkflow, workflow.RegisterOptions{Name: QueueWorkflowName})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	if command(QueueCommand{Owner: other.Namespace + "/" + other.ID}) {
		t.Fatal("worker restart released unresolved reservation")
	}
	// A new admission with a different native environment can proceed
	// without editing the held execution or freeing its original queue.
	spare := other
	spare.ID = "fresh-admission"
	spare.Workflow.Binding.EnvironmentID = "standby-" + rand.Text()
	spareID := queueID(spare)
	if spareID == id {
		t.Fatal("distinct environment shares the quarantined queue")
	}
	defer func() { _ = c.TerminateWorkflow(context.WithoutCancel(ctx), spareID, "", "test teardown") }()
	if err := store.reserveQueue(ctx, spare); err != nil {
		t.Fatal(err)
	}
	for _, check := range []task.Record{record, spare} {
		value, err := c.QueryWorkflow(ctx, queueID(check), "", "owner")
		if err != nil {
			t.Fatal(err)
		}
		var actual string
		if err := value.Get(&actual); err != nil || actual != check.Namespace+"/"+check.ID {
			t.Fatal("the two environments did not retain independent owners")
		}
	}
	if err := store.releaseQueue(ctx, spare); err != nil {
		t.Fatal(err)
	}
	if command(QueueCommand{Owner: other.Namespace + "/" + other.ID}) {
		t.Fatal("standby cleanup released the original reservation")
	}
	if !command(QueueCommand{Owner: record.Namespace + "/" + record.ID, Release: true}) {
		t.Fatal("owner release rejected")
	}
	if !command(QueueCommand{Owner: other.Namespace + "/" + other.ID}) {
		t.Fatal("new owner could not acquire released queue")
	}
	command(QueueCommand{Owner: record.Namespace + "/" + record.ID, Release: true})
	if command(QueueCommand{Owner: record.Namespace + "/" + record.ID}) {
		t.Fatal("late old release removed the new owner's reservation")
	}
	command(QueueCommand{Owner: other.Namespace + "/" + other.ID, Release: true})

	// Release a settled prior owner with exact native identity. A lost
	// response is retried after reserving the queue for its successor.
	prior := record
	prior.ID, prior.ParentID = "prior-work", "prior-task"
	prior.State, prior.ExecutionBackend = task.Closed, "temporal"
	prior.SessionID = "prior_session"
	prior.Claim = task.Claim{ID: "prior_work", SessionID: prior.SessionID}
	prior.StopRequested, prior.CreateAttempted = true, true
	if unpolled {
		prior.CleanupVerified = true
	} else {
		prior.ClaimAttempted, prior.ClaimAcknowledged = true, true
		prior.ClaimObservation = &task.PollObservation{
			Received: true, HTTPStatus: 200, WorkID: prior.Claim.ID, SessionID: prior.SessionID,
			EnvironmentID: prior.Workflow.Binding.EnvironmentID, State: "starting", SecretPresent: true,
		}
	}
	if err := store.reserveQueue(ctx, prior); err != nil {
		t.Fatal(err)
	}
	proof := queueRetirement(prior)
	if proof == nil || !command(QueueCommand{Owner: proof.owner(), Release: true, Retirement: proof}) {
		t.Fatal("terminal owner's release did not commit")
	}
	next := record
	next.ID, next.ParentID = "next-work", "next-task"
	next.Workflow.Binding.ProfileName, next.Workflow.Binding.ProfileUID, next.Workflow.Binding.ProfileGeneration = "alternate-profile", "other-profile-uid", 2
	next.Workflow.Binding.AgentID, next.Workflow.Binding.AgentVersion = "another-agent", 4
	next.Workflow.Binding.TemplateUID, next.Workflow.Binding.TemplateGeneration, next.Workflow.Binding.WorkingDirectory = "other-template", 2, "/other-workspace"
	if err := store.reserveQueue(ctx, next); err != nil {
		t.Fatal(err)
	}
	different := *proof
	different.WorkID = "wrong_work"
	command(QueueCommand{Owner: proof.owner(), Release: true, Retirement: &different})

	verify := func(request QueueRetirement, want bool) {
		t.Helper()
		value, err := c.QueryWorkflow(ctx, id, "", retirementQuery, request)
		if err != nil {
			t.Fatal(err)
		}
		var found bool
		if err := value.Get(&found); err != nil || found != want {
			t.Fatalf("retirement lookup = %t, %v; want %t", found, err, want)
		}
	}
	request := *proof
	request.ExecutionID, request.ParentID = next.ID, next.ParentID
	request.AuthorityDigest = nativeQueueAuthorityDigest(next.Workflow.Binding)
	verify(request, true)
	for _, change := range []func(*task.Binding){
		func(b *task.Binding) { b.RuntimeScope = strings.Repeat("c", 64) },
		func(b *task.Binding) { b.QueueScope = strings.Repeat("c", 64) },
		func(b *task.Binding) { b.EnvironmentID = "another_environment" },
		func(b *task.Binding) { b.Account = "another-account" },
	} {
		mismatch := request
		binding := next.Workflow.Binding
		change(&binding)
		mismatch.AuthorityDigest = nativeQueueAuthorityDigest(binding)
		verify(mismatch, false)
	}
	for _, change := range []func(*QueueRetirement){
		func(r *QueueRetirement) { r.Namespace = "other" },
		func(r *QueueRetirement) { r.ParentID = prior.ParentID },
		func(r *QueueRetirement) { r.ExecutionID = "not-owner" },
		func(r *QueueRetirement) { r.WorkID = different.WorkID },
		func(r *QueueRetirement) { r.SessionID = "other-session" },
		func(r *QueueRetirement) { r.AuthorityDigest = nativeQueueAuthorityDigest(other.Workflow.Binding) },
	} {
		mismatch := request
		change(&mismatch)
		verify(mismatch, false)
	}

	beforeRollover, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 205; i++ {
		if command(QueueCommand{Owner: "foreign/blocked"}) {
			t.Fatal("foreign owner took successor reservation")
		}
	}
	afterRollover, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	if beforeRollover.RawResponse.WorkflowExecutionInfo.Execution.RunId == afterRollover.RawResponse.WorkflowExecutionInfo.Execution.RunId {
		t.Fatal("queue receipt was not exercised after rollover")
	}
	w.Stop()
	w = worker.New(c, queue, worker.Options{})
	w.RegisterWorkflowWithOptions(QueueWorkflow, workflow.RegisterOptions{Name: QueueWorkflowName})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	verify(request, true)
	command(QueueCommand{Owner: request.owner(), Release: true})
	verify(request, false)
	if command(QueueCommand{Owner: record.Namespace + "/" + record.ID}) {
		t.Fatal("retired owner reacquired after delayed save")
	}
	// Even an execution cancelled before acquiring must never acquire later.
	command(QueueCommand{Owner: "cancelled-before-reserve", Release: true})
	if command(QueueCommand{Owner: "cancelled-before-reserve"}) {
		t.Fatal("late reservation escaped terminal cleanup fence")
	}

}
