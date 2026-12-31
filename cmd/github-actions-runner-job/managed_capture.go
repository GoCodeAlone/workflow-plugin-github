package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	githubplugin "github.com/GoCodeAlone/workflow-plugin-github/v2"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
)

const managedCaptureFlag = "--managed-capture-worker-v1"

// Internal child input carries local collection metadata only, never JIT or
// credentials. It grants no runner, dispatch or verification authority.
type managedCaptureInput struct {
	RunnerDir string
	Request   internal.EphemeralRunnerJobRequest
	Result    internal.EphemeralRunnerJobResult
}

func runManagedCaptureWorker(input io.Reader) error {
	var in managedCaptureInput
	d := json.NewDecoder(io.LimitReader(input, maxAgentConfirmedRecord+1))
	d.DisallowUnknownFields()
	if decodeExactlyOneJSON(d, &in) != nil || !filepath.IsAbs(in.RunnerDir) || (len(in.Request.ArtifactPaths) == 0 && in.Request.Mode != internal.EphemeralRunnerJobModeAttachToQueued) {
		return errManagedListener
	}
	if len(in.Request.ArtifactPaths) > 0 {
		driver := runnerDriver{req: in.Request, runnerDir: in.RunnerDir}
		artifacts, err := driver.copyWorkloadOutputs(in.Request.ArtifactPaths)
		if err != nil {
			return errManagedListener
		}
		in.Result.WorkloadArtifacts = artifacts
	}
	if writeProofArtifact(in.Result) != nil {
		return errManagedListener
	}
	return nil
}

func captureManagedOutputs(ctx context.Context, c managedListenerConfig, launch agentConfirmedLaunch, stdout io.Writer) error {
	if ctx == nil || ctx.Err() != nil || (len(launch.request.ArtifactPaths) == 0 && launch.request.Mode != internal.EphemeralRunnerJobModeAttachToQueued) {
		return errManagedListener
	}
	cwd, err := os.Getwd()
	if err != nil {
		return errManagedListener
	}
	stage, err := os.MkdirTemp(cwd, ".managed-capture-")
	if err != nil {
		return errManagedListener
	}
	defer os.RemoveAll(stage)
	in := managedCaptureInput{RunnerDir: c.RunnerDir, Request: launch.request, Result: internal.EphemeralRunnerJobResult{
		RunnerID: launch.runnerID, RunnerName: launch.spec.RunnerName, Labels: append([]string(nil), launch.spec.Labels...), WorkerID: launch.request.WorkerID, TaskID: launch.request.TaskID, CleanupStatus: "server_owned", WorkflowVerificationStatus: "server_verification_required",
	}}
	data, err := json.Marshal(in)
	if err != nil || len(data) > maxAgentConfirmedRecord {
		return errManagedListener
	}
	executable, err := os.Executable()
	if err != nil {
		return errManagedListener
	}
	child, err := startCommandWithInput(ctx, executable, stage, bytes.NewReader(data), managedCaptureFlag)
	if err != nil {
		return errManagedListener
	}
	reaped := false
	defer func() {
		child.cancel()
		_ = forceKillRunnerProcessGroup(child.cmd)
		if !reaped {
			_, _ = child.waitAfterCancel(c.ShutdownGrace)
		}
	}()
	select {
	case err = <-child.done:
		reaped = true
	case <-ctx.Done():
		return errManagedListener
	}
	if err != nil || ctx.Err() != nil {
		return errManagedListener
	}
	// Only a complete child result can be promoted. No partial artifacts from a
	// canceled or blocked collector are exposed through the ordinary output.
	names := []string{proofArtifactName}
	output := dynamicProviderOutput{Artifacts: []string{proofArtifactName}}
	if len(launch.request.ArtifactPaths) > 0 {
		// Preserve archive-before-proof promotion order and proof-before-
		// archive output order used by the existing dispatch package.
		names = []string{workloadArtifactArchiveName, proofArtifactName}
		output.Artifacts = append(output.Artifacts, workloadArtifactArchiveName)
	}
	promoted := []string{}
	complete := false
	defer func() {
		if !complete {
			for _, name := range promoted {
				_ = os.Remove(name)
			}
		}
	}()
	for _, name := range names {
		if ctx.Err() != nil {
			return errManagedListener
		}
		// Link is exclusive; never overwrite a worker-created destination.
		if os.Link(filepath.Join(stage, name), name) != nil {
			return errManagedListener
		}
		promoted = append(promoted, name)
	}
	if ctx.Err() != nil || githubplugin.ValidateEphemeralRunnerJobOutput(output) != nil {
		return errManagedListener
	}
	if json.NewEncoder(stdout).Encode(output) != nil || ctx.Err() != nil {
		return errManagedListener
	}
	complete = true
	return nil
}
