package task

import "context"

// InspectionRuntime stops native execution without deleting the session record.
// Successful verification proves quiescence, never resource deletion.
type InspectionRuntime interface {
	Quiesce(context.Context, CreateRequest, string, Claim) error
	VerifyQuiesced(context.Context, CreateRequest, string, Claim) (bool, error)
}

// RetainedClaimOwner returns the uniquely owned, settled retained predecessor.
// The caller must still verify fresh native quiescence before retiring a receipt.
type RetainedClaimOwner interface {
	RetainedClaimOwner(context.Context, Record, PollObservation) (Record, bool, error)
}
