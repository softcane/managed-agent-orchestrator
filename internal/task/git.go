package task

import (
	"fmt"
	"regexp"
)

var commitPattern = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)

// IsGitCommit reports whether a value has the full lowercase Git object ID format.
func IsGitCommit(value string) bool { return commitPattern.MatchString(value) }

// WorkBoard points to task coordination files tracked in an attached repository.
type WorkBoard struct {
	Repository string `json:"repository"`
	Path       string `json:"path,omitempty"`
}

// SelectRepositories freezes checkout settings for one member. The branch is
// independent of the execution attempt so fresh sandboxes can resume pushed work.
func SelectRepositories(repositories map[string]RepositorySnapshot, selected []string, taskID, memberID string) (map[string]RepositoryCheckout, error) {
	if len(repositories) > 0 && selected == nil {
		return nil, fmt.Errorf("%w: explicitly select repository aliases or use an empty list", ErrInvalid)
	}
	if len(selected) == 0 {
		return nil, nil
	}
	checkouts := make(map[string]RepositoryCheckout, len(selected))
	for _, alias := range selected {
		repository, found := repositories[alias]
		if _, duplicate := checkouts[alias]; duplicate || !found {
			return nil, fmt.Errorf("%w: unknown or duplicate repository alias", ErrInvalid)
		}
		checkouts[alias] = RepositoryCheckout{
			URL: repository.URL, BaseCommit: repository.Revision, BaseRef: repository.RequestedRef,
			Branch: "tasks/" + taskID + "/" + memberID, Access: repository.Access,
			CredentialRef: repository.CredentialRef,
		}
	}
	return checkouts, nil
}
