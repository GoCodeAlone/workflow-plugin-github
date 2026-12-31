package main

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	compute "github.com/GoCodeAlone/workflow-plugin-compute-core/protocol"
	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
	githubplugin "github.com/GoCodeAlone/workflow-plugin-github/v2"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/providercontract"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

func TestManagedAttachV2DisabledContract(t *testing.T) {
	const v2 = "github.runner_provider.managed_attach.v2"
	const managed = providercontract.GitHubRunnerManagedAttachContractID
	const legacy = providercontract.GitHubRunnerContractID
	const approved = providercontract.GitHubRunnerApprovedDispatchContractID

	t.Run("catalog_absent", func(t *testing.T) {
		catalog, err := providercontract.LoadCatalog(os.DirFS("../.."))
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]bool{legacy: true, approved: true, managed: true}
		for _, ref := range catalog.Contracts {
			if !want[ref.ID] {
				t.Fatalf("unexpected registered contract %q", ref.ID)
			}
			delete(want, ref.ID)
		}
		if len(want) != 0 {
			t.Fatalf("missing registered contracts: %v", want)
		}
	})

	// Synthetic pair from runnerapi.TestManagedJobLeafV2FixedDigestDomains.
	// The root module still consumes the released V1 compiler.
	labels := []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}
	input := map[string]any{
		"mode": "attach_to_queued", "environment": "staging", "os": "linux", "architecture": "amd64",
		"worker_id": "worker", "task_id": "task", "organization": "Example", "repository": "Example/Private",
		"workflow": "20", "workflow_path": ".github/workflows/ci.yml", "event": "push", "ref": "refs/heads/main",
		"expected_head_sha": strings.Repeat("a", 40), "expected_repository_id": 10, "expected_run_attempt": 2,
		"workflow_run_id": 30, "workflow_job_id": 40, "expected_runner_group_id": 50, "runner_group": "approved",
		"require_preflight": true, "required_job_labels": labels, "timeout_seconds": 120,
		"required_runtime_caps": []string{"runner-linux"},
	}
	v1Input, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	input["routing_version"] = "v2"
	input["job_slot"] = "build"
	input["workflow_blob_sha256"] = strings.Repeat("b", 64)
	input["required_job_labels"] = append(labels, "wfc-job-v2-10-30-2-build")
	v2Input, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}

	validate := githubplugin.ValidateEphemeralRunnerJobInputForContract
	for _, tc := range []struct{ name, id string }{
		{"legacy_valid", legacy},
		{"approved_valid", approved},
		{"managed_v1_valid", managed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := approvedContractEnvelope(t, tc.id, tc.id == approved, false)
			cfg, err := decodeProviderConfig(env.ProviderConfig)
			if err != nil || cfg.ContractID != tc.id {
				t.Fatalf("decoded contract %q: %v", cfg.ContractID, err)
			}
			if tc.id == managed {
				env.Input = v1Input
			}
			if err := validate(cfg.ContractID, env.Input); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("v2_config_unsupported", func(t *testing.T) {
		env := approvedContractEnvelope(t, v2, false, false)
		cfg, err := decodeProviderConfig(env.ProviderConfig)
		if cfg != (compute.ProviderConfig{}) || err == nil || !strings.Contains(err.Error(), "an explicitly supported contract") {
			t.Fatalf("expected unsupported V2 config, got contract %q and error %v", cfg.ContractID, err)
		}
	})
	for _, tc := range []struct {
		name string
		raw  json.RawMessage
	}{
		{"v2_selector_v1_input", v1Input},
		{"v2_selector_v2_input", v2Input},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validate(v2, tc.raw); err == nil || err.Error() != "unsupported runner provider contract" {
				t.Fatalf("expected unsupported V2 selector, got %v", err)
			}
		})
	}

	for _, tc := range []struct{ name, id string }{
		{"legacy_rejects_v2", legacy},
		{"approved_rejects_v2", approved},
		{"managed_v1_rejects_v2", managed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validate(tc.id, v2Input)
			if tc.id == managed {
				if !errors.Is(err, runnerapi.ErrManagedQueuedWorkflowInput) {
					t.Fatalf("expected managed input refusal, got %v", err)
				}
				return
			}
			var invalid *jsonschema.ValidationError
			if !errors.As(err, &invalid) {
				t.Fatalf("expected schema rejection, got %v", err)
			}
		})
	}
}
