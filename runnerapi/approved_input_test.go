package runnerapi

import (
	"encoding/json"
	"strings"
	"testing"
)

// Complete synthetic request. The numeric workflow-ID shape matches the pilot;
// these values are not a receipt for any current staging approval.
const approvedInputFixture = `{
 "mode":"dispatch_then_wait",
 "environment":"staging",
 "os":"linux",
 "worker_id":"worker1",
 "task_id":"task1",
 "organization":"Example",
 "repository":"Example/Private",
 "workflow":"435025276",
 "ref":"refs/heads/main",
 "runner_group":"synthetic-pilot",
 "require_preflight":true,
 "dispatch_contract":"github.runner_dispatch.approved-head.v1",
 "approved_dispatch_head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
 "workflow_inputs":{"custom":"kept","runner_profile":"manual",
   "allow_github_hosted_fallback":"true","runner_labels_json":"unapproved"},
 "artifact_paths":["outputs/result.json"],
 "timeout_seconds":180,
 "required_runtime_caps":["github-actions-runner"]
}`

func TestCompileApprovedWorkflowInput(t *testing.T) {
	target, spec, err := CompileApprovedWorkflowInput(
		[]byte(approvedInputFixture), ".github/workflows/pilot.yml",
	)
	if err != nil {
		t.Fatal(err)
	}
	if target.Workflow != "435025276" ||
		spec.RunnerName != "wfc-staging-ghp-linux-worker1-task1" ||
		target.Inputs["custom"] != "kept" ||
		target.Inputs["runner_profile"] != "provider" ||
		target.Inputs["allow_github_hosted_fallback"] != "false" {
		t.Fatal("approved mapping changed")
	}
	labels, _ := json.Marshal(spec.Labels)
	if target.Inputs["runner_labels_json"] != string(labels) {
		t.Fatal("unapproved labels escaped")
	}
	if len(spec.ArtifactPaths) != 1 || spec.ArtifactPaths[0] != "outputs/result.json" ||
		spec.TimeoutSeconds != 180 || len(spec.RequiredRuntimeCaps) != 1 ||
		spec.RequiredRuntimeCaps[0] != "github-actions-runner" {
		t.Fatal("worker constraints dropped from the compiled spec")
	}
	if _, exists := target.Inputs["artifact_paths"]; exists {
		t.Fatal("runtime fields forwarded as workflow inputs")
	}
}

func TestCompileApprovedWorkflowInputRefusals(t *testing.T) {
	for _, tc := range []struct{ name, old, replacement string }{
		{"missing_environment", `"environment":"staging",`, ""},
		{"wrong_os", `"os":"linux"`, `"os":"windows"`},
		{"missing_task", `"task_id":"task1",`, ""},
		{"false_preflight", `"require_preflight":true`, `"require_preflight":false`},
		{"null_preflight", `"require_preflight":true`, `"require_preflight":null`},
		{"timeout", `"timeout_seconds":180`, `"timeout_seconds":21601`},
		{"artifact_parent", `"outputs/result.json"`, `"../result.json"`},
		{"artifact_absolute", `"outputs/result.json"`, `"/result.json"`},
		{"artifact_duplicate", `["outputs/result.json"]`, `["a","a"]`},
		{"cap_duplicate", `["github-actions-runner"]`, `["a","a"]`},
		{"attach_field", `"mode":"dispatch_then_wait",`,
			`"mode":"dispatch_then_wait","workflow_run_id":1,`},
		{"alias", `"task_id":"task1"`, `"Task_ID":"task1"`},
		{"duplicate", `"task_id":"task1"`, `"task_id":"task1","task_id":"other"`},
		{"nested_duplicate", `"custom":"kept"`, `"custom":"one","custom":"two"`},
		{"input_alias", `"custom":"kept"`, `"Custom":"kept"`},
		{"input_null", `"custom":"kept"`, `"custom":null`},
		{"organization", `"organization":"Example"`, `"organization":"Different"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(approvedInputFixture, tc.old, tc.replacement, 1)
			if raw == approvedInputFixture {
				t.Fatal("mutation did not apply")
			}
			if _, _, err := CompileApprovedWorkflowInput(
				[]byte(raw), ".github/workflows/pilot.yml",
			); err == nil {
				t.Fatal("invalid input accepted")
			}
		})
	}
	if _, _, err := CompileApprovedWorkflowInput(
		[]byte(approvedInputFixture+`{}`), ".github/workflows/pilot.yml",
	); err == nil {
		t.Fatal("trailing document accepted")
	}
}

func TestCompileApprovedWorkflowInputIDCharacterLimit(t *testing.T) {
	for _, n := range []int{255, 256} {
		raw := strings.Replace(approvedInputFixture, "worker1", "w"+strings.Repeat("é", n), 1)
		_, _, err := CompileApprovedWorkflowInput([]byte(raw), ".github/workflows/pilot.yml")
		if (err == nil) != (n == 255) {
			t.Fatalf("unexpected result for %d characters", 1+n)
		}
	}
}
