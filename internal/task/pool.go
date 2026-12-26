package task

// EnvironmentPool is an immutable admission snapshot, including the primary.
// Only environment-specific fields vary across the entries.
type EnvironmentPool struct {
	Entries []PoolEntry `json:"entries"`
}

// PoolEntry carries the identities and Secret reference, never a key value.
type PoolEntry struct {
	ID            string          `json:"id"`
	UID           string          `json:"uid"`
	Generation    int64           `json:"generation"`
	CredentialRef SecretReference `json:"credential_ref"`
	RuntimeScope  string          `json:"runtime_scope,omitempty"`
	QueueScope    string          `json:"queue_scope,omitempty"`
}

// PoolEntry captures the environment-specific part of a binding.
func (b Binding) PoolEntry() PoolEntry {
	return PoolEntry{ID: b.EnvironmentID, UID: b.EnvironmentUID, Generation: b.EnvironmentGeneration,
		CredentialRef: b.CredentialRef, RuntimeScope: b.RuntimeScope, QueueScope: b.QueueScope}
}

// WithEnvironment applies a frozen candidate to a copy of the recipe.
func (b Binding) WithEnvironment(e PoolEntry) Binding {
	b.EnvironmentID, b.EnvironmentUID, b.EnvironmentGeneration = e.ID, e.UID, e.Generation
	b.CredentialRef, b.RuntimeScope, b.QueueScope = e.CredentialRef, e.RuntimeScope, e.QueueScope
	return b
}

// ForRuntime uses the actual selected environment for session-scoped operations.
// An unknown projection must fail provider validation instead of using the primary.
func (b Binding) ForRuntime(id string) Binding {
	if b.Pool == nil || id == "" {
		return b
	}
	for _, e := range b.Pool.Entries {
		if e.ID == id {
			return b.WithEnvironment(e)
		}
	}
	return Binding{}
}
