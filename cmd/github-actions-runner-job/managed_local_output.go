package main

import (
	"context"
	"encoding/json"
	"io"

	githubplugin "github.com/GoCodeAlone/workflow-plugin-github"
	"github.com/GoCodeAlone/workflow-plugin-github/internal"
)

const managedLocalOutputContract = "github.runner-local-output.v1"

// Trusted package configuration only. This result means bounded local capture
// completed, never GitHub success. Its managed scope must require the server's
// owned-job verifier before leasing/creating a runner. No task can enable it.
func newManagedLocalOutput(c managedListenerConfig, stdout io.Writer) (agentConfirmedContinuation, error) {
	if c.LocalOutputContract != managedLocalOutputContract || stdout == nil {
		return nil, errManagedListener
	}
	// Local-output mode needs no post-launch reporting transport. Lifecycle
	// readiness/completion remain server observations; the local sink only
	// preserves cancellation checks while this process owns its child.
	if c.Report == nil {
		c.Report = func(ctx context.Context, _ managedListenerStatus) error { return ctx.Err() }
	}
	return newManagedListenerWithCapture(c, func(launch agentConfirmedLaunch) error {
		if len(launch.request.ArtifactPaths) == 0 {
			return errManagedListener
		}
		driver := runnerDriver{req: launch.request, runnerDir: c.RunnerDir}
		artifacts, err := driver.copyWorkloadOutputs(launch.request.ArtifactPaths)
		if err != nil {
			return errManagedListener
		}
		result := internal.EphemeralRunnerJobResult{
			RunnerID: launch.runnerID, RunnerName: launch.spec.RunnerName,
			Labels: append([]string(nil), launch.spec.Labels...), WorkerID: launch.request.WorkerID, TaskID: launch.request.TaskID,
			WorkloadArtifacts: artifacts, CleanupStatus: "server_owned",
			WorkflowVerificationStatus: "server_verification_required",
		}
		if writeProofArtifact(result) != nil {
			return errManagedListener
		}
		output := dynamicProviderOutput{Artifacts: append([]string{proofArtifactName}, artifacts...)}
		if githubplugin.ValidateEphemeralRunnerJobOutput(output) != nil {
			return errManagedListener
		}
		if json.NewEncoder(stdout).Encode(output) != nil {
			return errManagedListener
		}
		return nil
	})
}
