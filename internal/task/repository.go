package task

const (
	// RepositoryRead declares a repository used as a read-only input.
	RepositoryRead = "read"
	// RepositoryWrite declares a repository where the task may push work.
	RepositoryWrite = "write"
)

// RepositoryInput names an existing Git source and its intended task access.
// Actual credential permissions are enforced by the Git server.
type RepositoryInput struct {
	URL           string           `json:"url"`
	Ref           string           `json:"ref"`
	Access        string           `json:"access"`
	CredentialRef *SecretReference `json:"credential_ref,omitempty"`
}

// RepositorySnapshot pins the admitted source without retaining credentials.
type RepositorySnapshot struct {
	URL           string           `json:"url"`
	RequestedRef  string           `json:"requested_ref"`
	Revision      string           `json:"revision"`
	Access        string           `json:"access"`
	CredentialRef *SecretReference `json:"credential_ref,omitempty"`
}

// RepositoryCommit identifies normal Git work reachable through a remote ref.
type RepositoryCommit struct {
	Ref    string `json:"ref"`
	Commit string `json:"commit"`
}

// RepositoryCheckout is the selected repository configuration for one assignment.
// Branch is stable across replacement attempts of the same logical assignment.
type RepositoryCheckout struct {
	URL           string           `json:"url"`
	BaseRef       string           `json:"base_ref"`
	BaseCommit    string           `json:"base_commit"`
	Branch        string           `json:"branch"`
	Access        string           `json:"access"`
	CredentialRef *SecretReference `json:"credential_ref,omitempty"`
}
