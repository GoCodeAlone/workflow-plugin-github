package githubplugin

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestStrictPilotInputContract(t *testing.T) {
	for _, name := range []string{"allowed", "legacy", "missing_sha", "missing_attempt", "branch", "sha_ref", "dispatch"} {
		t.Run(name, func(t *testing.T) {
			in := map[string]any{"mode": "attach_to_queued", "environment": "stg", "os": "linux", "worker_id": "synthetic-worker", "task_id": "synthetic-task", "organization": "Owner", "repository": "Owner/repo", "workflow": "pilot.yml", "ref": "refs/heads/main", "runner_group": "pilot", "require_preflight": true, "workflow_run_id": 11, "workflow_job_id": 22, "expected_head_sha": strings.Repeat("a", 40), "expected_run_attempt": 1, "expected_runner_group_id": 12, "expected_repository_id": 99}
			switch name {
			case "legacy":
				delete(in, "expected_runner_group_id")
				delete(in, "expected_repository_id")
				delete(in, "expected_head_sha")
				delete(in, "expected_run_attempt")
				in["ref"] = "main"
			case "missing_sha":
				delete(in, "expected_head_sha")
			case "missing_attempt":
				delete(in, "expected_run_attempt")
			case "branch":
				in["ref"] = "main"
			case "sha_ref":
				in["ref"] = strings.Repeat("a", 40)
			case "dispatch":
				in["mode"] = "dispatch_then_wait"
			}
			b, _ := json.Marshal(in)
			err := ValidateEphemeralRunnerJobInput(b)
			if (err == nil) != (name == "allowed" || name == "legacy") {
				t.Fatalf("err=%v", err)
			}
		})
	}
}
