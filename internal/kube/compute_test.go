package kube

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func testRecord() task.Record {
	template := mediatedTemplateFixture()
	snapshot, _ := json.Marshal(template.Object["spec"])
	return task.Record{ID: "id", Namespace: "research", SessionID: "session", ComputeAttempted: true,
		Claim:    task.Claim{ID: "work", SessionID: "session", Secret: "synthetic-work-secret"},
		Workflow: task.Workflow{Binding: task.Binding{Provider: anthropicProvider, Mode: task.OrchestratorManaged, EnvironmentID: "env", TemplateName: "template", TemplateUID: "template-uid", TemplateGeneration: 1, TemplateSpec: string(snapshot), ContainerName: "worker", CredentialRef: task.SecretReference{Name: "environment-key", Key: "key"}}},
	}
}

func saveObservation(record *task.Record, observation task.SandboxObservation) {
	if observation.SecretUID != "" {
		record.WorkSecretName, record.WorkSecretUID = observation.SecretName, observation.SecretUID
	}
	if observation.NetworkPolicyUID != "" {
		record.NetworkPolicyUID = observation.NetworkPolicyUID
	}
	if observation.UID != "" {
		record.SandboxName, record.SandboxUID = observation.Name, observation.UID
	}
}

func launchCompute(t *testing.T, c *Compute, record *task.Record) {
	t.Helper()
	for range 4 {
		observation, err := c.Ensure(t.Context(), *record)
		if err != nil {
			t.Fatal(err)
		}
		saveObservation(record, observation)
		if record.SandboxUID != "" {
			return
		}
	}
	t.Fatal("compute identity not returned")
}

func TestComputePinsDependenciesAndWaitsForDeletion(t *testing.T) {
	c := testClient(t)
	compute := NewCompute(c)
	record := testRecord()
	secret, err := compute.Ensure(t.Context(), record)
	if err != nil || secret.SecretUID == "" || secret.NetworkPolicyUID != "" || secret.UID != "" {
		t.Fatal("work Secret was not isolated before launch", err)
	}
	replay, err := compute.Ensure(t.Context(), record)
	if err != nil || replay != secret {
		t.Fatal("ambiguous Secret create could not be recovered")
	}
	saveObservation(&record, secret)
	policy, err := compute.Ensure(t.Context(), record)
	if err != nil || policy.NetworkPolicyUID == "" || policy.UID != "" {
		t.Fatal("policy was not pinned before launch", err)
	}
	saveObservation(&record, policy)
	launchCompute(t, compute, &record)
	desired, err := resourcesFor(record)
	if err != nil {
		t.Fatal(err)
	}
	sandbox := blankSandbox()
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(desired.sandbox), sandbox); err != nil {
		t.Fatal(err)
	}
	sandbox.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(0)}}}
	if err := c.Update(t.Context(), sandbox); err != nil {
		t.Fatal(err)
	}
	observation, err := compute.Ensure(t.Context(), record)
	if err != nil || observation.Ready {
		t.Fatal("stale Ready accepted", err)
	}
	sandbox.Object["status"].(map[string]any)["conditions"].([]any)[0].(map[string]any)["observedGeneration"] = sandbox.GetGeneration()
	sandbox.SetFinalizers([]string{"fixture/finalizer"})
	if err := c.Update(t.Context(), sandbox); err != nil {
		t.Fatal(err)
	}
	observation, err = compute.Ensure(t.Context(), record)
	if err != nil || !observation.Ready {
		t.Fatal("current Ready rejected", err)
	}
	for range 2 {
		if done, err := compute.Delete(t.Context(), record); err != nil || done {
			t.Fatal("cleanup bypassed finalization", err)
		}
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(desired.secret), &corev1.Secret{}); err != nil {
		t.Fatal("work Secret removed before compute")
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(desired.policy), &networkingv1.NetworkPolicy{}); err != nil {
		t.Fatal("network policy removed before compute")
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(sandbox), sandbox); err != nil {
		t.Fatal(err)
	}
	sandbox.SetFinalizers(nil)
	if err := c.Update(t.Context(), sandbox); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if done, err := compute.Delete(t.Context(), record); err != nil || done {
			t.Fatal("ordered cleanup failed", err)
		}
	}
	if done, err := compute.Delete(t.Context(), record); err != nil || !done {
		t.Fatal("cleanup not confirmed", err)
	}
}

func TestComputeRejectsLostReplacedAndChangedResources(t *testing.T) {
	for _, kind := range []string{"Sandbox", "NetworkPolicy", "Secret"} {
		for _, mutation := range []string{"missing", "replaced", "foreign"} {
			t.Run(kind+"/"+mutation, func(t *testing.T) {
				c := testClient(t)
				compute := NewCompute(c)
				record := testRecord()
				launchCompute(t, compute, &record)
				desired, err := resourcesFor(record)
				if err != nil {
					t.Fatal(err)
				}
				var obj client.Object
				switch kind {
				case "Sandbox":
					obj = desired.sandbox
				case "NetworkPolicy":
					obj = desired.policy
				case "Secret":
					obj = desired.secret
				}
				if err := c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj); err != nil {
					t.Fatal(err)
				}
				if mutation == "foreign" {
					obj.SetLabels(nil)
					if err := c.Update(t.Context(), obj); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := c.Delete(t.Context(), obj); err != nil {
						t.Fatal(err)
					}
					if mutation == "replaced" {
						obj.SetUID("")
						obj.SetResourceVersion("")
						if err := c.Create(t.Context(), obj); err != nil {
							t.Fatal(err)
						}
					}
				}
				if _, err := compute.Ensure(t.Context(), record); !errors.Is(err, task.ErrConflict) {
					t.Fatalf("lost identity accepted: %v", err)
				}
				if kind == "Sandbox" && mutation != "missing" {
					if _, err := compute.Delete(t.Context(), record); !errors.Is(err, task.ErrConflict) {
						t.Fatalf("foreign compute deletion accepted: %v", err)
					}
				}
			})
		}
	}
}

func TestComputeDeleteWithoutIntent(t *testing.T) {
	record := testRecord()
	record.ComputeAttempted = false
	record.Claim.Secret = ""
	if done, err := NewCompute(nil).Delete(t.Context(), record); err != nil || !done {
		t.Fatal("cleanup required resources before intent")
	}
	record.ComputeAttempted = true
	if done, err := NewCompute(nil).Delete(t.Context(), record); done || !errors.Is(err, task.ErrConflict) {
		t.Fatal("cleanup proceeded without the saved work secret")
	}
}

func testClient(t *testing.T) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := networkingv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var count int
	return fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			count++
			obj.SetUID(types.UID(strconv.Itoa(count)))
			obj.SetGeneration(1)
			return next.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if len(opts) > 0 {
				options := (&client.DeleteOptions{}).ApplyOptions(opts)
				preconditions := options.Preconditions
				if preconditions == nil || preconditions.UID == nil || *preconditions.UID != obj.GetUID() {
					t.Fatal("owned resource deletion lacks the recorded UID precondition")
				}
			}
			return next.Delete(ctx, obj, opts...)
		},
	}).Build()
}

func TestComputeRejectsReplacementAfterSuccessfulCreate(t *testing.T) {
	base, ok := testClient(t).(client.WithWatch)
	if !ok {
		t.Fatal("fixture does not implement the watch client")
	}
	var createdUID types.UID
	wrapped := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			err := next.Create(ctx, obj, opts...)
			if err == nil {
				createdUID = obj.GetUID()
			}
			return err
		},
		Get: func(ctx context.Context, next client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := next.Get(ctx, key, obj, opts...)
			if err == nil && createdUID != "" {
				obj.SetUID("replacement-after-create")
			}
			return err
		},
	})
	if _, err := NewCompute(wrapped).Ensure(t.Context(), testRecord()); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("known successful create identity was replaced: %v", err)
	}
}
