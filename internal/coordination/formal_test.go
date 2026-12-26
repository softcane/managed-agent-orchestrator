//go:build formal

package coordination

import (
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

func TestFormalReview(t *testing.T) {
	type decision struct {
		First, Second, Delivery int
		Self, Approved          bool
	}
	rows := formal.Check[decision](t, "Review", "INVARIANT Exact Export")
	if len(rows) != 344 {
		t.Fatalf("expected 43 vote histories per reviewer and delivery, got %d cases", len(rows))
	}
	tools, r, records, app := repoEvidenceFixture(t)
	docs := task.RepositoryCommit{Commit: strings.Repeat("c", 40), Ref: "refs/heads/tasks/team/docs"}
	changed := task.RepositoryCommit{Commit: strings.Repeat("d", 40), Ref: app.Ref}
	remote := tools.Repositories.(remoteEvidence)
	remote[docs], remote[changed] = true, true
	r.Repositories["docs"] = r.Repositories["app"]
	lead := r.Members[2]
	lead.Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {}, "docs": {}}
	sets := map[int]map[string]task.RepositoryCommit{
		1: {"app": app}, 2: {"docs": docs}, 3: {"app": app, "docs": docs}, 4: {"app": changed},
	}
	ids := map[int]string{1: "app", 2: "docs", 3: "both"}
	graph := tools.Graphs.(evidenceGraph)
	for i, id := range ids {
		graph.results[id] = workflow.Result{ID: id, MemberID: "author", Outcome: "success", Repositories: sets[i]}
	}
	for row := range rows {
		reviewer := "auditor"
		if row.Self {
			reviewer = "author"
		}
		records.record.Reviews = nil
		for _, vote := range []int{row.First, row.Second} {
			if vote == 0 {
				continue
			}
			// Codes 1..3 approve a candidate. Codes 4..6 reject it.
			records.record.Reviews = append(records.record.Reviews, durable.Review{
				ResultID: ids[(vote-1)%3+1], AuthorMemberID: "author", MemberID: reviewer, Approved: vote <= 3,
			})
		}
		err := tools.VerifyResult(t.Context(), r, lead, sets[row.Delivery], nil, true)
		if (err == nil) != row.Approved {
			t.Errorf("%+v: Go approved=%t", row, err == nil)
		}
	}
	formal.Reject(t, "Review", "combine", "Exact")
	formal.Reject(t, "Review", "ignoreRejection", "Exact")
	formal.Reject(t, "Review", "self", "Exact")
}
