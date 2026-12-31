package main

import "github.com/GoCodeAlone/workflow-plugin-github/runnerapi"

// This mode is selected only by an explicit compiled package entry, never
// from task input or by fallback after a legacy/native refusal.
type nativeRunnerProfile uint8

const (
	nativeRunnerLegacy nativeRunnerProfile = iota
	nativeRunnerDarwin
	nativeRunnerWindows
)

func nativeRunnerProfileForDarwin(darwin bool) nativeRunnerProfile {
	if darwin {
		return nativeRunnerDarwin
	}
	return nativeRunnerLegacy
}

func (p nativeRunnerProfile) compiler() (func([]byte) (runnerapi.ManagedQueuedWorkflow, error), string, string, string, bool) {
	switch p {
	case nativeRunnerDarwin:
		return runnerapi.CompileOwnerTrustedDarwinQueuedWorkflowInput, "darwin", "arm64", runnerapi.OwnerTrustedDarwinQueuedWorkflowContractID, true
	case nativeRunnerWindows:
		return runnerapi.CompileOwnerTrustedWindowsQueuedWorkflowInput, "windows", "amd64", runnerapi.OwnerTrustedWindowsQueuedWorkflowContractID, true
	default:
		return nil, "", "", "", false
	}
}
