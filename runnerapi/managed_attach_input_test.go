package runnerapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

func managedAttachFixture() map[string]any {
	return map[string]any{
		"mode": "attach_to_queued", "environment": "staging", "os": "linux", "architecture": "amd64",
		"worker_id": "worker-one", "task_id": "task-one", "organization": "Example",
		"repository": "Example/Private", "workflow": "20", "workflow_path": ".github/workflows/ci.yml",
		"event": "push", "ref": "refs/heads/main", "expected_head_sha": strings.Repeat("a", 40),
		"expected_repository_id": int64(10), "expected_run_attempt": int64(2), "workflow_run_id": int64(30),
		"workflow_job_id": int64(40), "expected_runner_group_id": int64(50), "runner_group": "approved",
		"require_preflight": true, "required_job_labels": []string{"self-hosted", "Linux", "X64"},
		"timeout_seconds": 120, "required_runtime_caps": []string{"runner-linux"},
	}
}
func TestCompileManagedQueuedWorkflowInput(t *testing.T) {
	raw, _ := json.Marshal(managedAttachFixture())
	got, err := CompileManagedQueuedWorkflowInput(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Target.RunID != 30 || got.Target.Attempt != 2 || got.Target.JobID != 40 || got.Target.WorkflowID != 20 || got.Target.RepositoryID != 10 || got.RunnerGroupID != 50 || got.Architecture != "amd64" || len(got.RequestDigest) != 64 {
		t.Fatalf("incomplete compiled scope: %v", got)
	}
	if _, err := hex.DecodeString(got.RequestDigest); err != nil {
		t.Fatal("nonhex digest")
	}
	if got.Spec.WorkerID != "worker-one" || got.Spec.TaskID != "task-one" || got.Spec.RunnerGroup != "approved" || len(got.Spec.Labels) != 6 || !exactRunnerObservationLabels(got.Target.Labels, []string{"self-hosted", "linux", "x64"}) {
		t.Fatalf("unexpected resolved runner spec: %v", got.Spec)
	}
	// JSON field order and job label case/order are not authority changes.
	other := managedAttachFixture()
	other["required_job_labels"] = []string{"x64", "LINUX", "Self-Hosted"}
	alternate, _ := json.Marshal(other)
	again, err := CompileManagedQueuedWorkflowInput(alternate)
	if err != nil || again.RequestDigest != got.RequestDigest {
		t.Fatalf("noncanonical label identity: %v", err)
	}
	other["workflow_job_id"] = 41
	alternate, _ = json.Marshal(other)
	distinct, err := CompileManagedQueuedWorkflowInput(alternate)
	if err != nil || distinct.RequestDigest == got.RequestDigest {
		t.Fatal("job identity not bound")
	}
	for _, tc := range []struct {
		name, key string
		value     any
	}{
		{"dispatch mode", "mode", "dispatch_then_wait"}, {"dispatch input", "workflow_inputs", map[string]any{"x": "y"}},
		{"unapproved label", "required_job_labels", []string{"self-hosted", "linux", "code-scanning"}},
		{"duplicate derived registration labels", "environment", "Ephemeral"},
		{"registration-only runner name", "required_job_labels", []string{"self-hosted", got.Spec.RunnerName}},
		{"wrong architecture label", "required_job_labels", []string{"self-hosted", "linux", "ARM64"}},
		{"duplicate label", "required_job_labels", []string{"self-hosted", "SELF-HOSTED"}},
		{"empty labels", "required_job_labels", []string{}}, {"foreign repo", "repository", "Other/Private"},
		{"pull request target event", "event", "pull_request_target"}, {"tag ref", "ref", "refs/tags/v1"},
		{"zero attempt", "expected_run_attempt", 0}, {"zero group", "expected_runner_group_id", 0},
		{"malformed numeric workflow", "workflow", "020"}, {"invalid workflow path", "workflow_path", ".github/workflows/../other.yml"},
		{"unsafe artifact", "artifact_paths", []string{"../x"}}, {"unknown key", "token", "never"},
		{"null", "timeout_seconds", nil}, {"unapproved preflight", "require_preflight", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := managedAttachFixture()
			in[tc.key] = tc.value
			raw, _ := json.Marshal(in)
			if _, err := CompileManagedQueuedWorkflowInput(raw); err == nil {
				t.Fatal("accepted invalid managed attach")
			}
		})
	}
	duplicate := append(bytes.Clone(raw[:len(raw)-1]), []byte(`,"workflow_job_id":40}`)...)
	if _, err := CompileManagedQueuedWorkflowInput(duplicate); err == nil {
		t.Fatal("duplicate key accepted")
	}
}
