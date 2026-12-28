package coordination

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestPendingQuestionBlocksPlanningAndDelegation(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"workflow_plan", "workflow_delegate"} {
		t.Run(name, func(t *testing.T) {
			tools, graph, records, _ := repoEvidenceFixture(t)
			lead := graph.Members[2]
			records.record.Questions = []durable.Question{{ID: "question", MemberID: lead.ID, WorkItemIDs: []string{lead.ID}}}
			call := task.ToolCall{Name: name, Arguments: `{}`}
			if err := tools.Validate(t.Context(), graph, lead, call); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("pending question should block %s, got %v", name, err)
			}
			records.record.Questions[0].CommandID = "answer"
			if err := tools.Validate(t.Context(), graph, lead, call); err != nil {
				t.Fatalf("answered question still blocked %s: %v", name, err)
			}
		})
	}
}

func TestEvidenceToolPageSizeAndCursor(t *testing.T) {
	tools, graph, records, _ := repoEvidenceFixture(t)
	graph.Results = nil
	for i := range 8 {
		id := fmt.Sprint(i)
		text := strings.Repeat("<", 8192)
		if i == 6 {
			text = strings.Repeat("&", 48000)
		}
		records.record.Plans = append(records.record.Plans, durable.Plan{ID: id, Text: text})
		records.record.Questions = append(records.record.Questions, durable.Question{ID: id, Text: text})
		records.record.Reviews = append(records.record.Reviews, durable.Review{ID: id, TestReport: text, RequestDigest: "hidden"})
		graph.Results = append(graph.Results, workflow.ResultRef{ID: id, WorkKey: text})
	}
	store := tools.Graphs.(evidenceGraph)
	store.record = graph
	tools.Graphs = store
	for _, kind := range []string{"plans", "questions", "reviews", "results"} {
		t.Run(kind, func(t *testing.T) {
			for offset := 0; offset < 8; {
				reply, err := tools.HandleTool(t.Context(), graph.Namespace, graph.ID, "lead", 1, "read", task.ToolCall{
					Name: "workflow_evidence", Arguments: fmt.Sprintf(`{"kind":%q,"offset":%d,"limit":7}`, kind, offset),
				})
				if err != nil {
					t.Fatal(err)
				}
				var got page[struct {
					ID string `json:"id"`
				}]
				if err := json.Unmarshal([]byte(reply), &got); err != nil {
					t.Fatal(err)
				}
				if len(got.Items) == 0 || len(got.Items) > 7 || strings.Contains(reply, "hidden") {
					t.Fatalf("invalid evidence page at %d", offset)
				}
				if len(reply) > 256<<10 && (offset != 6 || len(got.Items) != 1) {
					t.Fatalf("page at %d has %d bytes", offset, len(reply))
				}
				for _, item := range got.Items {
					if item.ID != fmt.Sprint(offset) {
						t.Fatalf("got item %q at offset %d", item.ID, offset)
					}
					offset++
				}
				if (offset == 8 && got.NextOffset != -1) || (offset < 8 && got.NextOffset != offset) {
					t.Fatalf("unexpected cursor %d after %d items", got.NextOffset, offset)
				}
			}
		})
	}
}

func TestEvidencePageIncludesJSONEnvelope(t *testing.T) {
	items := []string{"first", ""}
	raw, err := json.Marshal(page[string]{Items: items, NextOffset: -1})
	if err != nil {
		t.Fatal(err)
	}
	items[1] = strings.Repeat("x", (256<<10)-len(raw))
	if got, err := boundedEvidencePage(items, 0, 2); err != nil || len(got.Items) != 2 || got.NextOffset != -1 {
		t.Fatal("page at exact size should fit")
	}
	items[1] += "x"
	if got, err := boundedEvidencePage(items, 0, 2); err != nil || len(got.Items) != 1 || got.NextOffset != 1 {
		t.Fatal("page one byte above limit should split")
	}
}
