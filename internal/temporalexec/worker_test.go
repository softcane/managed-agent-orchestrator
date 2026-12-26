package temporalexec

import (
	"testing"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func TestSingleBuildRouting(t *testing.T) {
	opts := Options{Deployment: "test", BuildID: "simulator"}
	current := &worker.WorkerDeploymentVersion{DeploymentName: opts.Deployment, BuildID: opts.BuildID}
	other := &worker.WorkerDeploymentVersion{DeploymentName: opts.Deployment, BuildID: "different"}
	for _, test := range []struct {
		name    string
		routing client.WorkerDeploymentRoutingConfig
		want    bool
	}{
		{"initial install", client.WorkerDeploymentRoutingConfig{}, true},
		{"restart", client.WorkerDeploymentRoutingConfig{CurrentVersion: current}, true},
		{"different build", client.WorkerDeploymentRoutingConfig{CurrentVersion: other}, false},
		{"paused ramp", client.WorkerDeploymentRoutingConfig{CurrentVersion: current, RampingVersion: other}, false},
		{"ramp to unversioned", client.WorkerDeploymentRoutingConfig{CurrentVersion: current, RampingVersionPercentage: 10}, false},
		{"ramp before install", client.WorkerDeploymentRoutingConfig{RampingVersion: current}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := singleBuildRouting(test.routing, opts.BuildID); got != test.want {
				t.Fatalf("singleBuildRouting = %v, want %v", got, test.want)
			}
		})
	}
}
