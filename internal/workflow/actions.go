package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	kjson "sigs.k8s.io/json"
)

var errAssignmentComplete = errors.New("this one-shot assignment has already submitted its terminal result")

func (e *Engine) callsFor(ctx context.Context, r *Record, selected string) error {
	if r.StopRequested || r.AdmissionHeld {
		return nil
	}

	processed := make(map[string]int, len(r.Actions))
	for i, a := range r.Actions {
		processed[a.ID] = i
	}
	initialMembers := len(r.Members)
	for memberPosition := 0; memberPosition < initialMembers; memberPosition++ {
		if r.StopRequested {
			return nil
		}
		m := r.Members[memberPosition]
		if selected != "" && m.ID != selected {
			continue
		}
		if m.SessionID == "" || m.State == task.Closed || m.State == task.Held || m.StopRequested {
			continue
		}
		if m.ExecutionID == "" || m.Attempt < 1 {
			return task.ErrConflict
		}
		child, err := e.executions.Get(ctx, r.Namespace, m.ExecutionID)
		if err != nil {
			return err
		}
		if !child.RuntimeConnected {
			continue
		}
		calls, err := e.runtime.ListCalls(ctx, requestFor(*r, m), m.SessionID)
		if err != nil {
			if errors.Is(err, task.ErrUnavailable) {
				continue
			}
			index := memberIndex(*r, m.ID)
			r.Members[index].ProtocolHeld = true
			r.Members[index].State = task.Held
			r.Members[index].Reason = "tool_provenance_unverified"
			if err := e.save(ctx, r); err != nil {
				return err
			}
			continue
		}
		if child.RuntimeTerminal && terminalCallsSaved(*r, m, calls, processed) {
			needsRecovery := memberNeedsContinuation(*r, m) || unconfirmedInbound(*r, m.ID)
			// A terminal coordinator cannot acknowledge its final reply.
			// Closure retires that reply without claiming it was delivered.
			final := r.HasCurrentFinalResult() && m.ResultID == r.LatestResultID
			if m.Role != "coordinator" || needsRecovery || final {
				index := memberIndex(*r, m.ID)
				current := &r.Members[index]
				current.StopRequested = true
				current.RecoveryRequested = needsRecovery && claimReplacementSafe(child)
				current.Reason = "terminal_result_cleanup"
				if needsRecovery {
					current.Reason = "attempt_recovery_required"
					if !current.RecoveryRequested {
						current.Reason = "claim_recovery_unverified"
					}
				}
				// A terminal worker cannot usefully stay open for corrections.
				// Persist cleanup intent; native cleanup and queue release still
				// require their ordinary confirmed execution transitions.
				if err := e.save(ctx, r); err != nil {
					return err
				}
				continue
			}
		}
		if child.RuntimeTerminal && len(calls) == 0 && (m.ResultID == "" || memberNeedsContinuation(*r, m)) {
			index := memberIndex(*r, m.ID)
			r.Members[index].StopRequested = true
			r.Members[index].Reason = "attempt_recovery_required"
			r.Members[index].RecoveryRequested = true
			if err := e.save(ctx, r); err != nil {
				return err
			}
			continue
		}
		for _, call := range calls {
			if e.taskTimedOut(*r) {
				return task.ErrConflict
			}
			if call.ID == "" || len(call.Arguments) > 1<<20 {
				index := memberIndex(*r, m.ID)
				r.Members[index].ProtocolHeld = true
				r.Members[index].State = task.Held
				r.Members[index].Reason = "invalid_or_oversized_tool_call"
				if err := e.save(ctx, r); err != nil {
					return err
				}
				break
			}
			id := "action-" + hash([]string{r.ID, m.ExecutionID, call.TurnID, call.ID})[:32]
			if index, exists := processed[id]; exists {
				previous := r.Actions[index].Reply.Call
				if previous.Name != call.Name || !sameArguments(previous.Arguments, call.Arguments) {
					if holdAction(&r.Actions[index], "tool_call_changed") {
						if err := e.save(ctx, r); err != nil {
							return err
						}
					}
				}
				continue
			}

			content, result, effectErr := e.effect(ctx, r, m, id, call)
			if errors.Is(effectErr, task.ErrUnavailable) || errors.Is(effectErr, context.Canceled) || errors.Is(effectErr, context.DeadlineExceeded) {
				return effectErr
			}
			if effectErr != nil {
				content = encode(map[string]string{"error": effectErr.Error()})
			}
			r.Actions = append(r.Actions, Action{ID: id, MemberID: m.ID, ExecutionID: m.ExecutionID, Reply: task.ToolReply{Call: call, Content: content, IsError: effectErr != nil}})

			processed[id] = len(r.Actions) - 1
			if result != nil {
				if err := e.commit(ctx, r, *result); err != nil {
					return err
				}
			} else {
				if err := e.save(ctx, r); err != nil {
					return err
				}
			}
		}
	}
	previousState, previousReason := r.State, r.Reason
	refreshState(r)
	if previousState != r.State || previousReason != r.Reason {
		return e.save(ctx, r)
	}
	return nil
}

func (e *Engine) effect(ctx context.Context, r *Record, m Member, id string, call task.ToolCall) (string, *Result, error) {
	// Assignment IDs survive recovery. Authorize the exact execution against
	// its frozen grants, even for tools that only query the graph.
	index, err := currentMember(*r, m.ID, m.ExecutionID)
	if err != nil {
		return "", nil, err
	}
	m = r.Members[index]
	if !m.permitsTool(call) {
		return "", nil, errDataDenied
	}
	if r.HasCurrentFinalResult() {
		switch call.Name {
		case "workflow_result", "workflow_review", "workflow_delegate", "workflow_plan", "workflow_question":
			return "", nil, errors.New("the task's final result has already been accepted")
		}
	}
	if m.Workflow.CloseAfterResult && m.ResultID != "" && call.Name != "workflow_status" && call.Name != "workflow_read_message" {
		return "", nil, errAssignmentComplete
	}
	if e.Tools == nil {
		return "", nil, errors.New("durable tool permissions are unavailable")
	}
	if err := e.Tools.Validate(ctx, *r, m, call); err != nil {
		return "", nil, errors.New("durable tool permission denied")
	}
	switch call.Name {
	case "workflow_plan", "workflow_question", "workflow_review", "workflow_evidence":
		content, err := e.Tools.HandleTool(ctx, r.Namespace, r.ID, m.ID, m.Attempt, id, call)
		if err != nil {
			if errors.Is(err, task.ErrUnavailable) || errors.Is(err, task.ErrUnknown) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return "", nil, task.ErrUnavailable
			}
			return "", nil, errors.New("durable tool request was not accepted")
		}
		return content, nil, nil
	case "workflow_release":
		return e.releaseMember(r, m, call.Arguments)
	case "workflow_delegate":
		return e.delegate(r, m, id, call.Arguments)
	case "workflow_message":
		return e.message(r, m, id, call.Arguments)
	case "workflow_read_message":
		return readMessage(*r, m, call.Arguments)
	case "workflow_read_result":
		var input struct {
			ResultID string `json:"result_id"`
		}
		if err := decode(call.Arguments, &input); err != nil {
			return "", nil, err
		}
		result, err := e.store.Result(ctx, r.Namespace, r.ID, input.ResultID)
		if err != nil {
			return "", nil, errors.New("result is not available in this task")
		}
		return m.resultView(result)
	case "workflow_status":
		var input struct {
			Offset int `json:"offset"`
		}
		if err := decode(call.Arguments, &input); err != nil {
			return "", nil, err
		}
		if input.Offset < 0 {
			return "", nil, task.ErrInvalid
		}
		return statusPage(*r, m.ID, input.Offset), nil, nil
	case "workflow_result":
		var input resultInput
		if err := decode(call.Arguments, &input); err != nil {
			return "", nil, err
		}
		// Verification resolves references and validates application message IDs.
		// Reject denied IDs before either lookup can reveal their existence.
		if len(input.References) > 0 && !m.Allows("Results") || len(input.RespondingTo) > 0 && !m.Allows("Messages") {
			return "", nil, errDataDenied
		}
		if input.CompleteTask == nil || *input.CompleteTask && m.Role != "coordinator" {
			return "", nil, errors.New("set complete_task explicitly; only the coordinator may set it true")
		}
		if len(r.Repositories) > 0 || len(input.Repositories) > 0 {
			verifier, ok := e.Tools.(resultVerifier)
			if !ok {
				return "", nil, task.ErrConflict
			}
			if err := verifier.VerifyResult(ctx, *r, m, input.Repositories, input.References, *input.CompleteTask && input.Outcome == "success"); err != nil {
				return "", nil, err
			}
		}
		return e.result(r, m, id, input)
	default:
		return "", nil, errors.New("this orchestrator handles workflow tools; other custom functions require their own application handler")
	}
}

func (e *Engine) delegate(r *Record, sender Member, id, args string) (string, *Result, error) {
	var input struct {
		Role         string   `json:"role"`
		Text         string   `json:"text"`
		Dependencies []string `json:"dependencies"`
		Repositories []string `json:"repositories"`
		WorkKey      string   `json:"work_key"`
	}
	if err := decode(args, &input); err != nil {
		return "", nil, err
	}
	if !validText(input.Text) || len(input.WorkKey) > 128 {
		return "", nil, errors.New("assignment input exceeds workflow limits")
	}
	role, ok := findRole(r.Workflow, input.Role)
	if !ok {
		return "", nil, errors.New("role is not declared in this workflow")
	}
	if sender.Role != "coordinator" {
		parent, ok := findRole(r.Workflow, sender.Role)
		if !ok || !slices.Contains(parent.DelegateRoles, input.Role) {
			return "", nil, errors.New("this role is not allowed to delegate to the requested role")
		}
	}
	if sender.Workflow.CloseAfterResult && sender.ResultID != "" {
		return "", nil, errors.New("assignment already finished")
	}

	if err := checkDependencies(*r, role, input.Dependencies); err != nil {
		return "", nil, err
	}
	if err := checkWorkKey(*r, role.Name, input.WorkKey); err != nil {
		return "", nil, err
	}
	binding, frozen := r.FrozenBindings[role.Name]
	if !frozen {
		return "", nil, errors.New("role has no accepted Profile snapshot")
	}

	text := input.Text
	if len(input.Dependencies) > 0 {
		text += "\nExact prerequisite saved result IDs: " + encode(input.Dependencies) + ". Read them using workflow_read_result and cite them in references."
	}
	instructions := role.Instructions + "\nPermitted delegation roles for this member: " + encode(role.DelegateRoles) + "."
	member := memberID(r.ID, id)
	checkouts, err := task.SelectRepositories(r.Repositories, input.Repositories, r.ID, member)
	if err != nil {
		return "", nil, err
	}
	if len(checkouts) > 0 && !task.UsesSandbox(binding) {
		return "", nil, errors.New("repository checkout requires a self-hosted binding")
	}
	if r.WorkBoard != nil {
		if checkout, selected := checkouts[r.WorkBoard.Repository]; selected && checkout.Access == task.RepositoryWrite {
			instructions += "\nThe Git workboard is repos/" + r.WorkBoard.Repository + "/" + r.WorkBoard.Path + ". Commit workboard updates with your assignment changes."
		}
	}
	spec := task.Workflow{Fallback: role.Fallback, Repositories: checkouts, InspectionRetention: r.Workflow.InspectionRetention, Timeout: r.Workflow.Timeout, Name: r.Workflow.Name, UID: r.Workflow.UID, Generation: r.Workflow.Generation, Role: role.Name, Binding: binding, Instructions: instructions, OutputKinds: role.OutputKinds, CloseAfterResult: role.CloseAfterResult}
	assigned := Member{ID: member, ParentMemberID: sender.ID, Role: role.Name, WorkKey: input.WorkKey, Text: text, Workflow: spec, Dependencies: input.Dependencies, Depth: sender.Depth + 1, CreatedAt: e.Now().UTC(), State: task.Accepted}
	assigned.Attempt = 1
	assigned.ExecutionID = executionID(assigned.ID, assigned.Attempt)
	r.Members = append(r.Members, assigned)
	r.WorkRevision++
	r.State = "running"
	return encode(map[string]string{"member_id": assigned.ID, "role": assigned.Role, "work_key": assigned.WorkKey, "acceptance": "committed"}), nil, nil
}

func (e *Engine) message(r *Record, sender Member, id, args string) (string, *Result, error) {
	var input struct {
		MemberID       string `json:"member_id"`
		Text           string `json:"text"`
		InReplyTo      string `json:"in_reply_to"`
		ExpectResponse *bool  `json:"expect_response"`
	}
	if err := decode(args, &input); err != nil {
		return "", nil, err
	}
	if !validText(input.Text) {
		return "", nil, errors.New("message text is empty or too large")
	}
	i := memberIndex(*r, input.MemberID)
	if i < 0 || r.Members[i].State == task.Closed || r.Members[i].StopRequested {
		return "", nil, errors.New("recipient is not an available member of this task")
	}
	if !r.Members[i].Allows("Messages") {
		return "", nil, errDataDenied
	}
	if r.Members[i].Workflow.CloseAfterResult && r.Members[i].ResultID != "" {
		return "", nil, errors.New("recipient has committed its one-shot terminal result")
	}
	if input.MemberID == sender.ID {
		return "", nil, errors.New("send messages to another team member")
	}

	if r.HasCurrentFinalResult() && input.InReplyTo == "" {
		return "", nil, errors.New("the task's final result has already been accepted")
	}
	if input.InReplyTo != "" {
		if err := validateResponses(*r, sender.ID, []string{input.InReplyTo}); err != nil {
			return "", nil, err
		}
		for _, delivery := range r.Deliveries {
			if delivery.ID == input.InReplyTo && delivery.SenderID != input.MemberID {
				return "", nil, errors.New("reply must address the original sender")
			}
		}
	}
	messageID := "message-" + hash([]string{r.ID, id})[:32]
	text := "Message from " + sender.ID + " (" + sender.Role + "):\n" + input.Text
	expect := input.InReplyTo == ""
	if input.ExpectResponse != nil {
		expect = *input.ExpectResponse
	}
	r.Deliveries = append(r.Deliveries, Delivery{
		ID: messageID, SenderID: sender.ID, RecipientID: input.MemberID, RequiresResponse: expect,
		Message: task.Message{ID: messageID, Text: applicationMessageText(messageID, text, expect)},
	})
	if input.InReplyTo != "" {
		respond(r, sender.ID, []string{input.InReplyTo})
	}
	if expect {
		r.Members[i].AwaitingResponse = true
	}
	r.WorkRevision++
	return encode(map[string]string{"message_id": messageID, "acceptance": "committed"}), nil, nil
}

func checkDependencies(r Record, role task.Role, ids []string) error {
	seen := map[string]bool{}
	covered := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			return errors.New("duplicate dependency result")
		}
		seen[id] = true
		ref, ok := resultReference(r, id)
		if !ok || ref.Outcome != "success" {
			return errors.New("dependencies require saved successful results from this task")
		}
		covered[ref.Role] = true
	}
	for _, required := range role.DependsOn {
		if !covered[required] {
			return fmt.Errorf("a saved result from required role %s is missing", required)
		}
	}
	return nil
}

func checkWorkKey(r Record, role, key string) error {
	if key == "" {
		return nil
	}
	for _, work := range r.Workflow.RequiredWork {
		if work.Key == key && work.Role != role {
			return errors.New("work key is declared for another role")
		}
	}
	for _, m := range r.Members {
		if m.WorkKey == key && (m.Outcome == "" || m.Outcome == "success" || m.State != task.Closed) {
			return errors.New("work key is already assigned; message the existing member for corrections")
		}
	}
	return nil
}

func findRole(spec task.Workflow, name string) (task.Role, bool) {
	for _, role := range spec.Roles {
		if role.Name == name {
			return role, true
		}
	}
	return task.Role{}, false
}

func decode(raw string, target any) error {
	if !utf8.ValidString(raw) || len(raw) > 1<<20 || !strings.HasPrefix(strings.TrimSpace(raw), "{") {
		return errors.New("tool arguments must be a bounded JSON object")
	}
	strict, err := kjson.UnmarshalStrict([]byte(raw), target)
	if err != nil || len(strict) != 0 {
		return errors.New("tool arguments contain invalid, duplicate or unsupported fields")
	}
	return nil
}

func encode(value any) string { raw, _ := json.Marshal(value); return string(raw) }
func sameArguments(a, b string) bool {
	if a == b {
		return true
	}
	var left, right any
	if !decodeArguments(a, &left) || !decodeArguments(b, &right) {
		return false
	}
	return hash(left) == hash(right)
}

func decodeArguments(raw string, value *any) bool {
	// Validate duplicates and the complete document before normalizing formatting.
	// Preserve number tokens: float64 would merge distinct large integer inputs.
	var validation any
	strict, err := kjson.UnmarshalStrict([]byte(raw), &validation)
	if err != nil || len(strict) != 0 {
		return false
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(value) == nil
}

func statusPage(r Record, recipientID string, offset int) string {
	type summary struct {
		ID               string     `json:"member_id"`
		Role             string     `json:"role"`
		WorkKey          string     `json:"work_key,omitempty"`
		State            task.State `json:"state"`
		Outcome          string     `json:"outcome,omitempty"`
		ResultID         string     `json:"result_id,omitempty"`
		AwaitingResponse bool       `json:"awaiting_response"`
	}
	type inboxEntry struct {
		MessageID        string `json:"message_id"`
		SenderID         string `json:"sender_id"`
		RequiresResponse bool   `json:"requires_response"`
		Received         bool   `json:"received"`
		Responded        bool   `json:"responded"`
	}
	recipient, found := member(r, recipientID)
	if !found {
		return encode(map[string]string{"error": errDataDenied.Error()})
	}
	inbox := make([]inboxEntry, 0)
	pending := 0
	for _, d := range r.Deliveries {
		if d.RecipientID != recipientID || d.SupersededBy != "" || !recipient.permitsDelivery(d) {
			continue
		}
		received := DeliveryReceived(r, d)
		if !received || d.RequiresResponse && !d.Responded {
			pending++
			inbox = append(inbox, inboxEntry{MessageID: d.ID, SenderID: d.SenderID, RequiresResponse: d.RequiresResponse, Received: received, Responded: d.Responded})
		}
	}
	memberPage, resultPage := r.Members, recipient.VisibleResults(r.Results)
	var nextOffset int

	const pageSize = 64
	maxEntries := max(len(memberPage), len(resultPage), pending)
	memberPage = pageSlice(memberPage, offset, pageSize)
	resultPage = pageSlice(resultPage, offset, pageSize)
	inbox = pageSlice(inbox, offset, pageSize)
	if offset < maxEntries && maxEntries-offset > pageSize {
		nextOffset = offset + pageSize
	}

	members := make([]summary, 0, len(memberPage))
	for _, m := range memberPage {
		if !recipient.Allows("Results") {
			m.ResultID = ""
			m.Outcome = ""
		}
		if !recipient.Allows("Messages") {
			m.AwaitingResponse = false
		}
		if recipient.Checkpoint != nil {
			m.WorkKey = ""
		}
		members = append(members, summary{ID: m.ID, Role: m.Role, WorkKey: m.WorkKey, State: m.State, Outcome: m.Outcome, ResultID: m.ResultID, AwaitingResponse: m.AwaitingResponse})
	}
	return encode(struct {
		Inbox        []inboxEntry    `json:"inbox"`
		TaskID       string          `json:"task_id"`
		State        string          `json:"state"`
		Members      []summary       `json:"members"`
		Results      []ResultRef     `json:"results"`
		RequiredWork []task.WorkItem `json:"required_work"`
		Deadline     time.Time       `json:"deadline"`
		NextOffset   int             `json:"next_offset,omitempty"`
	}{Inbox: inbox, TaskID: r.ID, State: r.State, Members: members, Results: resultPage, RequiredWork: r.Workflow.RequiredWork, Deadline: r.Deadline, NextOffset: nextOffset})
}

func pageSlice[T any](items []T, offset, size int) []T {
	start := min(offset, len(items))
	return items[start : start+min(size, len(items)-start)]
}

// A pending native reply does not mean its tool effect is missing. Cleanup may
// retire such a reply only after closing the execution; changed calls and new
// effects must first pass normal processing and a later verified observation.
func terminalCallsSaved(r Record, m Member, calls []task.ToolCall, processed map[string]int) bool {
	for _, call := range calls {
		if call.ID == "" || len(call.Arguments) > 1<<20 {
			return false
		}
		id := "action-" + hash([]string{r.ID, m.ExecutionID, call.TurnID, call.ID})[:32]
		index, exists := processed[id]
		if !exists {
			return false
		}
		action := r.Actions[index]
		if action.MemberID != m.ID || action.ExecutionID != m.ExecutionID || action.Retired ||
			action.Reply.Call.ID != call.ID || action.Reply.Call.TurnID != call.TurnID || action.Reply.Call.Name != call.Name ||
			action.Reply.Call.Arguments != call.Arguments {
			return false
		}
		if action.Held && action.Reason != "reply_outcome_unknown" && action.Reason != "reply_submission_unconfirmed" && action.Reason != "session_closed_before_reply" {
			return false
		}
	}
	return true
}
