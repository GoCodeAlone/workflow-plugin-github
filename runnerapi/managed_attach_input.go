package runnerapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const ManagedQueuedWorkflowContractID = "github.runner_provider.managed_attach.v1"

// OwnerTrustedDarwinQueuedWorkflowContractID is a distinct, explicitly
// owner-trusted native execution contract. It grants no intake, installation,
// runner, workspace or execution authority and is not a protected sandbox.
const OwnerTrustedDarwinQueuedWorkflowContractID = "github.runner_provider.owner_trusted_darwin_attach.v1"

// OwnerTrustedWindowsQueuedWorkflowContractID is the distinct owner-trusted
// Windows AMD64 profile. As with Darwin, this compiler grants no authority.
const OwnerTrustedWindowsQueuedWorkflowContractID = "github.runner_provider.owner_trusted_windows_attach.v1"

type managedQueuedProfile uint8

const (
	managedQueuedLinux managedQueuedProfile = iota
	managedQueuedDarwin
	managedQueuedWindows
)

var ErrManagedQueuedWorkflowInput = errors.New("managed queued workflow input refused")

// ManagedQueuedWorkflow binds an already-authorized queued identity to its
// deterministic registration inventory. The compiler does not authorize the
// repository, group, placement, or external side effect; those must be
// independently proven by the server immediately before JIT registration.
type ManagedQueuedWorkflow struct {
	Target        QueuedJobTarget
	Spec          ApprovedWorkflowSpec
	RunnerGroupID int64
	Architecture  string
	RequestDigest string
}

type managedQueuedInput struct {
	Mode                  string   `json:"mode"`
	Environment           string   `json:"environment"`
	OS                    string   `json:"os"`
	Architecture          string   `json:"architecture"`
	WorkerID              string   `json:"worker_id"`
	TaskID                string   `json:"task_id"`
	Organization          string   `json:"organization"`
	Repository            string   `json:"repository"`
	Workflow              string   `json:"workflow"`
	WorkflowPath          string   `json:"workflow_path"`
	Event                 string   `json:"event"`
	Ref                   string   `json:"ref"`
	ExpectedHeadSHA       string   `json:"expected_head_sha"`
	ExpectedRepositoryID  int64    `json:"expected_repository_id"`
	ExpectedRunAttempt    int64    `json:"expected_run_attempt"`
	WorkflowRunID         int64    `json:"workflow_run_id"`
	WorkflowJobID         int64    `json:"workflow_job_id"`
	ExpectedRunnerGroupID int64    `json:"expected_runner_group_id"`
	RunnerGroup           string   `json:"runner_group"`
	RequirePreflight      bool     `json:"require_preflight"`
	RequiredJobLabels     []string `json:"required_job_labels"`
	TimeoutSeconds        int      `json:"timeout_seconds"`
	RequiredRuntimeCaps   []string `json:"required_runtime_caps"`
	ArtifactPaths         []string `json:"artifact_paths"`
}

// CompileManagedQueuedWorkflowInput is shared by the Compute provider and its
// signed worker package, only for the explicit managed-attach contract. Strict
// fields and domain-separated digest do not alter old approved-dispatch hashes.
func CompileManagedQueuedWorkflowInput(raw []byte) (ManagedQueuedWorkflow, error) {
	return compileManagedQueuedWorkflowInput(raw, managedQueuedLinux)
}

// CompileOwnerTrustedDarwinQueuedWorkflowInput accepts only Darwin ARM64,
// main push and explicit self-hosted/macOS/ARM64 job labels. Selection of this
// separate reviewed contract and independent same-repository head observation
// remain the caller's responsibility. Never use this as a fallback.
func CompileOwnerTrustedDarwinQueuedWorkflowInput(raw []byte) (ManagedQueuedWorkflow, error) {
	return compileManagedQueuedWorkflowInput(raw, managedQueuedDarwin)
}

// CompileOwnerTrustedWindowsQueuedWorkflowInput accepts only the explicit
// owner-trusted Windows AMD64 main-push profile. Never use as a fallback.
func CompileOwnerTrustedWindowsQueuedWorkflowInput(raw []byte) (ManagedQueuedWorkflow, error) {
	return compileManagedQueuedWorkflowInput(raw, managedQueuedWindows)
}

func compileManagedQueuedWorkflowInput(raw []byte, profile managedQueuedProfile) (ManagedQueuedWorkflow, error) {
	fail := func() (ManagedQueuedWorkflow, error) { return ManagedQueuedWorkflow{}, ErrManagedQueuedWorkflowInput }
	if len(raw) == 0 || len(raw) > 64<<10 || !utf8.Valid(raw) {
		return fail()
	}
	fields, err := approvedInputObject(raw)
	if err != nil {
		return fail()
	}
	required := []string{"mode", "environment", "os", "architecture", "worker_id", "task_id", "organization", "repository", "workflow", "workflow_path", "event", "ref", "expected_head_sha", "expected_repository_id", "expected_run_attempt", "workflow_run_id", "workflow_job_id", "expected_runner_group_id", "runner_group", "require_preflight", "required_job_labels", "timeout_seconds"}
	allowed := map[string]bool{}
	for _, key := range required {
		allowed[key] = true
		if _, exists := fields[key]; !exists {
			return fail()
		}
	}
	for _, key := range []string{"required_runtime_caps", "artifact_paths"} {
		allowed[key] = true
	}
	for key, value := range fields {
		if !allowed[key] || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return fail()
		}
	}
	var in managedQueuedInput
	if json.Unmarshal(raw, &in) != nil {
		return fail()
	}
	targetOS, osLabel, contractID := "linux", "linux", ManagedQueuedWorkflowContractID
	nativeArch := ""
	switch profile {
	case managedQueuedLinux:
	case managedQueuedDarwin:
		targetOS, osLabel, contractID = "darwin", "macOS", OwnerTrustedDarwinQueuedWorkflowContractID
		nativeArch = "arm64"
	case managedQueuedWindows:
		targetOS, osLabel, contractID = "windows", "Windows", OwnerTrustedWindowsQueuedWorkflowContractID
		nativeArch = "amd64"
	default:
		return fail()
	}
	if nativeArch != "" {
		if in.Architecture != nativeArch || in.Event != "push" || in.Ref != "refs/heads/main" || in.ExpectedHeadSHA == strings.Repeat("0", 40) ||
			!slices.Equal(in.RequiredRuntimeCaps, []string{"github-actions-runner"}) || len(in.ArtifactPaths) != 0 {
			return fail()
		}
	}
	if in.Mode != "attach_to_queued" || in.OS != targetOS || !in.RequirePreflight ||
		!approvedEnvironment.MatchString(in.Environment) || !approvedOrganization.MatchString(in.Organization) ||
		!approvedStringLength(in.WorkerID, 1, 256) || strings.TrimSpace(in.WorkerID) != in.WorkerID ||
		!approvedStringLength(in.TaskID, 1, 256) || strings.TrimSpace(in.TaskID) != in.TaskID ||
		!approvedStringLength(in.RunnerGroup, 1, 100) || strings.TrimSpace(in.RunnerGroup) != in.RunnerGroup ||
		in.ExpectedRunnerGroupID <= 0 || in.TimeoutSeconds <= 0 || in.TimeoutSeconds > 21600 {
		return fail()
	}
	owner, _, _, err := parseRepository(in.Repository)
	if err != nil || !strings.EqualFold(owner, in.Organization) {
		return fail()
	}
	workflowID, err := strconv.ParseInt(in.Workflow, 10, 64)
	if err != nil || workflowID <= 0 || strconv.FormatInt(workflowID, 10) != in.Workflow {
		return fail()
	}
	target := QueuedJobTarget{Repository: in.Repository, RepositoryID: in.ExpectedRepositoryID, WorkflowID: workflowID, WorkflowPath: in.WorkflowPath, Event: in.Event, Ref: in.Ref, HeadSHA: in.ExpectedHeadSHA, RunID: in.WorkflowRunID, Attempt: in.ExpectedRunAttempt, JobID: in.WorkflowJobID, Labels: slices.Clone(in.RequiredJobLabels)}
	if !validQueuedJobTarget(target) {
		return fail()
	}
	if !approvedUniqueStrings(in.ArtifactPaths, 64, 1, 1024) || !approvedUniqueStrings(in.RequiredRuntimeCaps, 64, 1, 128) {
		return fail()
	}
	for _, artifact := range in.ArtifactPaths {
		if !approvedArtifactPath.MatchString(artifact) {
			return fail()
		}
		for _, part := range strings.Split(artifact, "/") {
			if part == "." || part == ".." {
				return fail()
			}
		}
	}
	worker, task := approvedShortID(in.WorkerID), approvedShortID(in.TaskID)
	if worker == "" || task == "" {
		return fail()
	}
	environment := strings.ToLower(in.Environment)
	name := "wfc-" + environment + "-ghp-" + targetOS + "-" + worker + "-" + task
	// Architecture is derived from the qualified execution profile; the
	// worker must compare it to the actual package/runtime architecture.
	var archLabel string
	switch in.Architecture {
	case "amd64":
		archLabel = "X64"
	case "arm64":
		archLabel = "ARM64"
	default:
		return fail()
	}
	labels := []string{"self-hosted", osLabel, name, "wfc-ghp-" + environment, "wfc-ghp-ephemeral", archLabel}
	if !exactRunnerObservationLabels(labels, labels) {
		return fail()
	}
	known := map[string]bool{}
	for _, l := range labels {
		// The per-task name is registration-only, never an input label.
		if l != name {
			known[runnerObservationLabelKey(l)] = true
		}
	}
	selfHosted, nativeOSLabel, nativeArchLabel := false, false, false
	for i, l := range target.Labels {
		key := runnerObservationLabelKey(l)
		if !known[key] {
			return fail()
		}
		switch key {
		case "self-hosted":
			selfHosted = true
		case runnerObservationLabelKey(osLabel):
			nativeOSLabel = true
		case runnerObservationLabelKey(archLabel):
			nativeArchLabel = true
		}
		target.Labels[i] = key
	}
	if !selfHosted || nativeArch != "" && (!nativeOSLabel || !nativeArchLabel) {
		return fail()
	}
	slices.Sort(target.Labels)
	spec := ApprovedWorkflowSpec{WorkerID: in.WorkerID, TaskID: in.TaskID, Organization: in.Organization, RunnerName: name, RunnerGroup: in.RunnerGroup, Labels: labels, ArtifactPaths: slices.Clone(in.ArtifactPaths), TimeoutSeconds: in.TimeoutSeconds, RequiredRuntimeCaps: slices.Clone(in.RequiredRuntimeCaps)}
	compiled := ManagedQueuedWorkflow{Target: target, Spec: spec, RunnerGroupID: in.ExpectedRunnerGroupID, Architecture: in.Architecture}
	identity, err := json.Marshal(compiled)
	if err != nil {
		return fail()
	}
	digest := sha256.Sum256(append([]byte(contractID+"\x00"), identity...))
	compiled.RequestDigest = hex.EncodeToString(digest[:])
	return compiled, nil
}
