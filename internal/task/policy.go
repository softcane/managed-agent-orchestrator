package task

import "context"

// ComputeFreezer validates and freezes the exact approved sandbox template.
type ComputeFreezer interface {
	FreezeCompute(context.Context, string, Binding) (Binding, error)
}

// Policy freezes the administrator's durable execution permissions at admission.
// It contains references, never credential values. Storage roots and endpoints
// are private configuration and must not be copied to public task views.
type Policy struct {
	RequireSavedPlan         bool `json:"require_saved_plan"`
	RequireIndependentReview bool `json:"require_independent_review"`
}
