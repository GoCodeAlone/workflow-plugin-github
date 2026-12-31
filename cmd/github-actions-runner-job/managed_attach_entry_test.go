package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
	githubplugin "github.com/GoCodeAlone/workflow-plugin-github/v2"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
)

func TestManagedAttachActualEntry(t *testing.T) {
	raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"proof_only", "artifact", "missing_artifact", "exit_error", "required_docker", "missing_capability", "runner_unavailable", "wrong_arch", "wrong_ack", "wrong_digest", "both_digests_wrong", "target_drift", "wrong_contract", "no_record", "record_without_package"} {
		t.Run(mode, func(t *testing.T) {
			var env map[string]any
			if json.Unmarshal(raw, &env) != nil {
				t.Fatal("fixture")
			}
			arch := runtime.GOARCH
			if mode == "wrong_arch" {
				if arch == "amd64" {
					arch = "arm64"
				} else {
					arch = "amd64"
				}
			}
			archLabel := map[string]string{"amd64": "X64", "arm64": "ARM64"}[arch]
			if archLabel == "" {
				t.Fatal("unsupported native fixture architecture")
			}
			input := map[string]any{
				"mode": "attach_to_queued", "environment": "staging", "os": "linux", "architecture": arch,
				"worker_id": "worker-one", "task_id": "task-one", "organization": "Example", "repository": "Example/Private",
				"workflow": "20", "workflow_path": ".github/workflows/ci.yml", "event": "push", "ref": "refs/heads/main",
				"expected_head_sha": strings.Repeat("a", 40), "expected_repository_id": 10, "expected_run_attempt": 2,
				"workflow_run_id": 30, "workflow_job_id": 40, "expected_runner_group_id": 50, "runner_group": "approved",
				"require_preflight": true, "required_job_labels": []string{"self-hosted", "Linux", archLabel},
				"timeout_seconds": 120, "required_runtime_caps": []string{"github-actions-runner"},
			}
			if mode == "artifact" || mode == "missing_artifact" {
				input["artifact_paths"] = []string{"result.txt"}
			}
			if mode == "required_docker" {
				input["required_runtime_caps"] = []string{"docker"}
			}
			if mode == "missing_capability" {
				input["required_runtime_caps"] = []string{"never-available"}
			}
			encoded, _ := json.Marshal(input)
			compiled, err := runnerapi.CompileManagedQueuedWorkflowInput(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "proof_only" || mode == "artifact" {
				if err := githubplugin.ValidateEphemeralRunnerJobInputForContract(runnerapi.ManagedQueuedWorkflowContractID, encoded); err != nil {
					t.Errorf("compiled managed input rejected by selected contract: %v", err)
				}
				for _, other := range []string{"github.runner_provider.v1", "github.runner_provider.approved_dispatch.v1"} {
					if githubplugin.ValidateEphemeralRunnerJobInputForContract(other, encoded) == nil {
						t.Fatal("managed identity accepted in older contract")
					}
				}
			}
			if mode == "proof_only" {
				// A schema decoder must not round valid int64 IDs to float64.
				boundary := make(map[string]any, len(input))
				for k, v := range input {
					boundary[k] = v
				}
				boundary["workflow_job_id"] = int64(math.MaxInt64)
				boundary["workflow_path"] = ".github/workflows/.yml"
				rawBoundary, _ := json.Marshal(boundary)
				if _, err := runnerapi.CompileManagedQueuedWorkflowInput(rawBoundary); err != nil {
					t.Fatal(err)
				}
				if err := githubplugin.ValidateEphemeralRunnerJobInputForContract(runnerapi.ManagedQueuedWorkflowContractID, rawBoundary); err != nil {
					t.Fatalf("schema diverged from shared compiler: %v", err)
				}
			}
			env["input"] = input
			env["task_id"] = compiled.Spec.TaskID
			env["lease_id"] = "lease-" + compiled.Spec.TaskID
			env["provider_config"].(map[string]any)["contract_id"] = runnerapi.ManagedQueuedWorkflowContractID
			record := env["server_managed_handoff"].(map[string]any)
			binding := record["binding"].(map[string]any)
			handoff := record["handoff"].(map[string]any)
			ack := record["ack"].(map[string]any)
			record["lease_expires_at"] = time.Now().Add(time.Minute).Format(time.RFC3339Nano)
			record["ack_deadline"] = time.Now().Add(30 * time.Second).Format(time.RFC3339Nano)
			for _, obj := range []map[string]any{binding, handoff, ack} {
				obj["lease_id"] = env["lease_id"]
			}
			for _, obj := range []map[string]any{binding, handoff} {
				obj["task_id"] = env["task_id"]
				obj["runner_name"] = compiled.Spec.RunnerName
				obj["request_digest"] = compiled.RequestDigest
			}
			binding["worker_id"] = compiled.Spec.WorkerID
			binding["provider_config"] = env["provider_config"]
			switch mode {
			case "wrong_ack":
				ack["revision"] = 4
			case "wrong_digest":
				handoff["request_digest"] = strings.Repeat("b", 64)
			case "both_digests_wrong":
				handoff["request_digest"] = strings.Repeat("b", 64)
				binding["request_digest"] = handoff["request_digest"]
			case "target_drift":
				input["workflow_job_id"] = 41
			case "wrong_contract":
				env["provider_config"].(map[string]any)["contract_id"] = "github.runner_provider.v1"
			case "no_record":
				delete(env, "server_managed_handoff")
			}
			rawEntry, _ := json.Marshal(env)
			// Parser/receipt custody remains portable. Actual package execution
			// is Linux-only; on other native platforms it must refuse before JIT.
			var parsed dynamicProviderEnvelope
			if json.Unmarshal(rawEntry, &parsed) != nil {
				t.Fatal("fixture envelope")
			}
			launch, parseErr := parseAgentConfirmed(parsed, time.Now())
			validRecord := mode != "wrong_arch" && mode != "wrong_ack" && mode != "wrong_digest" && mode != "both_digests_wrong" && mode != "target_drift" && mode != "wrong_contract" && mode != "no_record"
			if (parseErr == nil) != validRecord {
				t.Fatalf("parser custody: %v", parseErr)
			}
			if validRecord && (launch.request.Mode != internal.EphemeralRunnerJobModeAttachToQueued || launch.request.WorkflowRunID != 0 || launch.request.WorkflowJobID != 0 || !slices.Equal(launch.spec.Labels, compiled.Spec.Labels)) {
				t.Fatal("parsed launch inferred external assignment or changed labels")
			}
			dir := t.TempDir()
			dir, err = filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir)
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_TOKEN", "synthetic-provider-do-not-use")
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_URL", "http://127.0.0.1:1")
			script := "#!/bin/sh\n[ \"$1\" = --jitconfig ] && [ \"$2\" = synthetic-transient-jit ] || exit 2\n[ -z \"${COMPUTE_GITHUB_RUNNER_PROVIDER_TOKEN:-}\" ] || exit 3\n: > runner-invoked\n"
			if mode == "artifact" {
				script += "/bin/mkdir -p _work/Private/Private\nprintf 'synthetic output\\n' > _work/Private/Private/result.txt\n"
			}
			if mode == "exit_error" {
				script += "exit 7\n"
			} else {
				script += "exit 0\n"
			}
			if err := os.WriteFile(filepath.Join(dir, "run.sh"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(dir, "bin"), 0700); err != nil {
				t.Fatal(err)
			}
			if mode != "runner_unavailable" {
				if err := os.WriteFile(filepath.Join(dir, "bin", "Runner.Listener"), []byte("#!/bin/sh\n[ \"$1\" = --version ]\n"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			docker := "#!/bin/sh\n: > \"${0%/*}/docker-probed\"\n[ \"$1\" = info ]\n"
			if err = os.WriteFile(filepath.Join(dir, "docker"), []byte(docker), 0700); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256([]byte(script))
			args := []string{"--managed-package-v1", "--package-runner-directory=" + dir, "--package-runner-sha256=" + hex.EncodeToString(sum[:]), "--package-component-ref=" + binding["component_ref"].(string), "--package-component-digest=" + binding["component_digest"].(string), "--package-output-contract=" + managedLocalOutputContract}
			t.Chdir(t.TempDir())
			var stdout, stderr bytes.Buffer
			if mode == "no_record" || mode == "record_without_package" {
				err = runWithIOContext(t.Context(), nil, bytes.NewReader(rawEntry), &stdout, &stderr)
				if !errors.Is(err, errAgentConfirmedRecord) {
					t.Errorf("managed attach missing record not refused at owned boundary: %v", err)
				}
			} else {
				err = runWithIOContext(t.Context(), args, bytes.NewReader(rawEntry), &stdout, &stderr)
			}
			_, probeErr := os.Stat(filepath.Join(dir, "docker-probed"))
			if (probeErr == nil) != (runtime.GOOS == "linux" && mode == "required_docker") {
				t.Errorf("unrequested or missing Docker probe: %v", probeErr)
			}
			success := mode == "proof_only" || mode == "artifact" || mode == "required_docker"
			_, invokedErr := os.Stat(filepath.Join(dir, "runner-invoked"))
			invoked := invokedErr == nil
			if want := runtime.GOOS == "linux" && (success || mode == "missing_artifact" || mode == "exit_error"); invoked != want {
				t.Errorf("JIT execution observed=%v, want %v, err=%v", invoked, want, err)
			}
			if runtime.GOOS != "linux" {
				if err == nil || stdout.Len() != 0 || invoked {
					t.Fatal("non-Linux package did not refuse before JIT/output")
				}
				for _, name := range []string{proofArtifactName, workloadArtifactArchiveName} {
					if _, e := os.Stat(name); !os.IsNotExist(e) {
						t.Fatal("non-Linux package published artifact")
					}
				}
				// Exercise the same owned local capture child with synthetic
				// files on portable hosts; actual listener/capability/JIT
				// success is asserted only by the Linux package-entry test.
				if success {
					if mode == "artifact" {
						outputDir := filepath.Join(dir, "_work", "Private", "Private")
						if e := os.MkdirAll(outputDir, 0700); e != nil {
							t.Fatal(e)
						}
						if e := os.WriteFile(filepath.Join(outputDir, "result.txt"), []byte("synthetic output\n"), 0600); e != nil {
							t.Fatal(e)
						}
					}
					captureCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					err = captureManagedOutputs(captureCtx, managedListenerConfig{RunnerDir: dir, ShutdownGrace: 100 * time.Millisecond}, launch, &stdout)
					cancel()
				}
			}
			if !success {
				if err == nil || stdout.Len() != 0 {
					t.Fatal("failed managed attach published success")
				}
				for _, name := range []string{proofArtifactName, workloadArtifactArchiveName} {
					if _, e := os.Stat(name); !os.IsNotExist(e) {
						t.Fatal("failed managed attach published artifact")
					}
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				var out dynamicProviderOutput
				want := []string{proofArtifactName}
				if mode == "artifact" {
					want = append(want, workloadArtifactArchiveName)
				}
				if json.Unmarshal(stdout.Bytes(), &out) != nil || !slices.Equal(out.Artifacts, want) {
					t.Fatal("incorrect managed attach output")
				}
				if mode != "artifact" {
					if _, e := os.Stat(workloadArtifactArchiveName); !os.IsNotExist(e) {
						t.Fatal("proof-only attach fabricated archive")
					}
				}
				proof, err := os.ReadFile(proofArtifactName)
				if err != nil {
					t.Fatal(err)
				}
				var result internal.EphemeralRunnerJobResult
				if json.Unmarshal(proof, &result) != nil || result.TaskID != compiled.Spec.TaskID || result.WorkerID != compiled.Spec.WorkerID || result.RunnerID != 42 || result.RunnerName != compiled.Spec.RunnerName ||
					!slices.Equal(result.Labels, compiled.Spec.Labels) || result.WorkflowRunID != 0 || result.WorkflowJobID != 0 || result.WorkflowJobStatus != "" ||
					result.WorkflowVerificationStatus != "server_verification_required" || result.CleanupStatus != "server_owned" || !slices.Equal(result.WorkloadArtifacts, want[1:]) {
					t.Fatal("local output lost custody or claimed requested GitHub job")
				}
				if bytes.Contains(proof, []byte("synthetic-transient-jit")) || stderr.Len() != 0 {
					t.Fatal("local output leaked credential")
				}
			}
			matches, _ := filepath.Glob(".managed-capture-*")
			if len(matches) != 0 {
				t.Fatal("retained capture staging directory")
			}
		})
	}
}
