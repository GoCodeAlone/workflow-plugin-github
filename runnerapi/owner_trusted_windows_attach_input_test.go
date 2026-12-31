package runnerapi

import (
	"encoding/json"
	"strings"
	"testing"
)

func ownerTrustedWindowsFixture() map[string]any {
	in := managedAttachFixture()
	in["os"] = "windows"
	in["architecture"] = "amd64"
	in["required_job_labels"] = []string{"self-hosted", "Windows", "X64"}
	in["required_runtime_caps"] = []string{"github-actions-runner"}
	return in
}

func TestCompileOwnerTrustedWindowsQueuedWorkflowInput(t *testing.T) {
	in := ownerTrustedWindowsFixture()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Architecture != "amd64" || got.Target.Event != "push" || got.Target.Ref != "refs/heads/main" ||
		got.Target.RepositoryID != 10 || got.Target.WorkflowID != 20 || got.Target.RunID != 30 || got.Target.Attempt != 2 || got.Target.JobID != 40 ||
		got.RunnerGroupID != 50 || len(got.RequestDigest) != 64 ||
		!strings.Contains(got.Spec.RunnerName, "-ghp-windows-") ||
		!exactRunnerObservationLabels(got.Target.Labels, []string{"self-hosted", "windows", "x64"}) ||
		!exactRunnerObservationLabels(got.Spec.Labels, []string{"self-hosted", "Windows", "X64", got.Spec.RunnerName, "wfc-ghp-staging", "wfc-ghp-ephemeral"}) {
		t.Fatalf("incomplete native compiler identity: %v", got)
	}
	if _, err := CompileManagedQueuedWorkflowInput(raw); err == nil {
		t.Fatal("legacy protected compiler accepted a native request")
	}
	if _, err := CompileOwnerTrustedDarwinQueuedWorkflowInput(raw); err == nil {
		t.Fatal("Darwin profile accepted a Windows native request")
	}
	darwinRaw, _ := json.Marshal(ownerTrustedDarwinFixture())
	if _, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(darwinRaw); err == nil {
		t.Fatal("Windows profile accepted a Darwin native request")
	}
	in["required_job_labels"] = []string{"X64", "WINDOWS", "Self-Hosted"}
	raw, _ = json.Marshal(in)
	again, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(raw)
	if err != nil || again.RequestDigest != got.RequestDigest {
		t.Fatal("noncanonical native label identity")
	}
	in["expected_head_sha"] = strings.Repeat("b", 40)
	raw, _ = json.Marshal(in)
	other, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(raw)
	if err != nil || other.RequestDigest == got.RequestDigest {
		t.Fatal("head identity not bound")
	}
	for _, c := range []struct {
		name, key string
		value     any
	}{
		{"linux", "os", "linux"},
		{"wrong_arch", "architecture", "arm64"},
		{"os_alias", "os", "Windows"},
		{"linux_label", "required_job_labels", []string{"self-hosted", "linux", "X64"}},
		{"missing_os_label", "required_job_labels", []string{"self-hosted", "X64"}},
		{"missing_arch_label", "required_job_labels", []string{"self-hosted", "Windows"}},
		{"missing_self_hosted", "required_job_labels", []string{"Windows", "X64"}},
		{"foreign_label", "required_job_labels", []string{"self-hosted", "Windows", "X64", "code-scanning"}},
		{"duplicate_label", "required_job_labels", []string{"self-hosted", "Windows", "WINDOWS", "X64"}},
		{"pull_request", "event", "pull_request"},
		{"pull_request_target", "event", "pull_request_target"},
		{"dispatch", "event", "workflow_dispatch"},
		{"other_branch", "ref", "refs/heads/feature"},
		{"tag", "ref", "refs/tags/v1"},
		{"foreign_repository", "repository", "Other/Private"},
		{"null_head_oid", "expected_head_sha", strings.Repeat("0", 40)},
		{"missing_repository_id", "expected_repository_id", 0},
		{"no_preflight", "require_preflight", false},
		{"unqualified_runtime", "required_runtime_caps", []string{"docker"}},
		{"local_artifact_proof", "artifact_paths", []string{"result.json"}},
		{"caller_tier", "execution_security_tier", "trusted-native"},
		{"null_os", "os", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := ownerTrustedWindowsFixture()
			in[c.key] = c.value
			raw, _ := json.Marshal(in)
			if _, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(raw); err == nil {
				t.Fatal("accepted invalid native request")
			}
		})
	}
	t.Run("legacy_linux", func(t *testing.T) {
		raw, _ := json.Marshal(managedAttachFixture())
		legacy, err := CompileManagedQueuedWorkflowInput(raw)
		if err != nil || !strings.Contains(legacy.Spec.RunnerName, "-ghp-linux-") {
			t.Fatal("legacy managed compiler no longer accepts Linux")
		}
		if _, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(raw); err == nil {
			t.Fatal("native compiler accepted legacy Linux request")
		}
	})
	t.Run("duplicate_os", func(t *testing.T) {
		raw, _ := json.Marshal(ownerTrustedWindowsFixture())
		raw = append(raw[:len(raw)-1], []byte(`,"os":"windows"}`)...)
		if _, err := CompileOwnerTrustedWindowsQueuedWorkflowInput(raw); err == nil {
			t.Fatal("duplicate OS accepted")
		}
	})
}
