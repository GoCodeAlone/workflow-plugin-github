package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/GoCodeAlone/workflow-plugin-github/v2/providercontract"
)

func approvedContractEnvelope(t *testing.T, contractID string, approved, attach bool) dynamicProviderEnvelope {
	t.Helper()
	input := map[string]any{"mode": "dispatch_then_wait", "environment": "stg", "os": "linux", "worker_id": "worker", "task_id": "task", "organization": "fixture", "repository": "fixture/repo", "workflow": "pilot.yml", "ref": "refs/heads/main", "runner_group": "fixture", "require_preflight": true}
	if approved {
		input["dispatch_contract"] = "github.runner_dispatch.approved-head.v1"
		input["approved_dispatch_head_sha"] = strings.Repeat("a", 40)
	}
	if attach {
		input["mode"] = "attach_to_queued"
		input["expected_head_sha"] = strings.Repeat("a", 40)
		input["workflow_run_id"] = 7
		input["workflow_job_id"] = 8
		input["expected_run_attempt"] = 1
		input["expected_runner_group_id"] = 5
		input["expected_repository_id"] = 9
	}
	raw, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	config, err := json.Marshal(map[string]string{"plugin_id": "workflow-plugin-github", "provider_id": "github-runner", "contract_id": contractID, "version": "v0.0.0", "config_ref": "config://fixture/runner", "config_digest": "sha256:" + strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	return dynamicProviderEnvelope{ProtocolVersion: computeProtocolVersion, TaskID: "task", LeaseID: "lease", ProviderConfig: config, Operation: providerOperation, Input: raw}
}

func TestApprovedDispatchContractInputPairing(t *testing.T) {
	for _, tc := range []struct {
		name, contract         string
		approved, attach, want bool
	}{
		{"v1-ordinary", providercontract.GitHubRunnerContractID, false, false, true},
		{"v1-strict-attach", providercontract.GitHubRunnerContractID, false, true, true},
		{"approved-exact", providercontract.GitHubRunnerApprovedDispatchContractID, true, false, true},
		{"v1-refuses-approved", providercontract.GitHubRunnerContractID, true, false, false},
		{"approved-refuses-ordinary", providercontract.GitHubRunnerApprovedDispatchContractID, false, false, false},
		{"approved-refuses-attach", providercontract.GitHubRunnerApprovedDispatchContractID, false, true, false},
		{"unknown-contract", "github.runner_provider.unknown.v1", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			envelope := approvedContractEnvelope(t, tc.contract, tc.approved, tc.attach)
			err := envelope.validate()
			if (err == nil) != tc.want {
				t.Fatalf("valid=%t want=%t: %v", err == nil, tc.want, err)
			}
			if tc.want {
				if _, err := decodeEphemeralRunnerRequest(envelope.Input); err != nil {
					t.Fatal(err)
				}
				return
			}
			// Exercise the real entry point. Empty sidecar config would fail with
			// an environment error and write a proof if execution setup were reached.
			t.Chdir(t.TempDir())
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_URL", "")
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_TOKEN", "")
			raw, err := json.Marshal(envelope)
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err = runParsedContext(t.Context(), false, bytes.NewReader(raw), &out)
			if err == nil || strings.Contains(err.Error(), "COMPUTE_GITHUB_RUNNER_PROVIDER") || out.Len() != 0 {
				t.Fatalf("boundary error=%v output=%q", err, out.String())
			}
			if _, err := os.Stat(proofArtifactName); !os.IsNotExist(err) {
				t.Fatalf("execution wrote proof: %v", err)
			}
		})
	}
}
