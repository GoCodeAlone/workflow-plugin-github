package githubplugin

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestApprovedDispatchInputSchema(t *testing.T) {
	base := map[string]any{"mode": "dispatch_then_wait", "environment": "stg", "os": "linux", "worker_id": "fixture-worker", "task_id": "fixture-task", "organization": "fixture", "repository": "fixture/repo", "workflow": "pilot.yml", "ref": "refs/heads/main", "runner_group": "fixture", "require_preflight": true}
	check := func(v map[string]any, want bool) {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateEphemeralRunnerJobInput(raw); (err == nil) != want {
			t.Fatalf("accept=%t want=%t err=%v", err == nil, want, err)
		}
	}
	check(base, true)
	base["dispatch_contract"] = "github.runner_dispatch.approved-head.v1"
	base["approved_dispatch_head_sha"] = strings.Repeat("a", 40)
	check(base, true)
	for _, key := range []string{"dispatch_contract", "approved_dispatch_head_sha"} {
		for _, bad := range []any{nil, "", false, 17} {
			t.Run(key, func(t *testing.T) {
				v := make(map[string]any, len(base))
				for k, x := range base {
					v[k] = x
				}
				v[key] = bad
				check(v, false)
			})
		}
		v := make(map[string]any, len(base))
		for k, x := range base {
			v[k] = x
		}
		delete(v, key)
		check(v, false)
	}
	base["expected_head_sha"] = strings.Repeat("a", 40)
	check(base, false)
	delete(base, "dispatch_contract")
	delete(base, "approved_dispatch_head_sha")
	base["mode"] = "attach_to_queued"
	base["expected_run_attempt"] = 1
	base["expected_runner_group_id"] = 5
	base["expected_repository_id"] = 9
	base["workflow_run_id"] = 7
	base["workflow_job_id"] = 8
	check(base, true)
}
