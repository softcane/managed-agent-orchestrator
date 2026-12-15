package workflow

import (
	"errors"
)

func (e *Engine) releaseMember(r *Record, sender Member, args string) (string, *Result, error) {
	var input struct {
		MemberID string `json:"member_id"`
	}
	if err := decode(args, &input); err != nil {
		return "", nil, err
	}
	index := memberIndex(*r, input.MemberID)
	if index < 0 {
		return "", nil, errors.New("member does not belong to this task")
	}
	target := r.Members[index]
	if target.Role == "coordinator" || (sender.Role != "coordinator" && target.ParentMemberID != sender.ID) {
		return "", nil, errors.New("only the coordinator or delegating member can release this worker")
	}
	if target.ResultID == "" || target.AwaitingResponse || unconfirmedInbound(*r, target.ID) || !resultReplied(*r, target.ID) || !memberRepliesConfirmed(*r, target.ID) {
		return "", nil, errors.New("release requires an acknowledged result and no outstanding responses")
	}
	r.Members[index].StopRequested = true
	return encode(map[string]string{"member_id": target.ID, "acceptance": "stop_requested"}), nil, nil
}
