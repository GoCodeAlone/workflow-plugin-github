package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type managedCreateTransport func(*http.Request) (*http.Response, error)

func (f managedCreateTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestManagedQueuedCreate(t *testing.T) {
	raw, _ := json.Marshal(managedAttachFixture())
	policy := ManagedRunnerGroupPolicy{Organization: "Example", GroupID: 50, GroupName: "approved", Repositories: []ManagedRunnerRepository{
		{Repository: "Example/Private", RepositoryID: 10, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 20, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main"}}},
		{Repository: "Example/Other", RepositoryID: 11, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 21, Path: ".github/workflows/check.yml", Ref: "refs/heads/main"}}},
	}}
	b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "ref"}
	compiled, _ := CompileManagedQueuedWorkflowInput(raw)
	for _, mode := range []string{"ok", "public_group", "extra_workflow", "extra_repo", "missing_scope", "wrong_job", "wrong_workflow_metadata", "wrong_other_workflow_metadata", "incomplete_inventory", "unknown_permission", "policy_drift_after_verify", "lost_reply", "duplicate_jit", "trailing_jit", "oversize_jit", "missing_jit"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			verifiedOnce := false
			resolve := func(_ context.Context, got InstallationBinding) (InstallationCredential, error) {
				if got != b {
					return InstallationCredential{}, errors.New("wrong binding")
				}
				c, _ := NewInstallationCredential(b, "Example", "synthetic", time.Now().Add(time.Minute))
				ids := []int64{10, 11}
				if mode == "missing_scope" {
					ids = []int64{10}
				}
				c.scope = &installationCredentialScope{repositoryIDs: ids, actionsRead: true}
				return c, nil
			}
			repo := func(id int64, name string) map[string]any {
				return map[string]any{"id": id, "full_name": name, "private": true, "fork": false, "owner": map[string]any{"id": int64(2)}}
			}
			rt := managedCreateTransport(func(r *http.Request) (*http.Response, error) {
				path := r.URL.Path
				if r.Method == http.MethodPost {
					if path != "/orgs/Example/actions/runners/generate-jitconfig" {
						t.Fatal("unexpected mutation", path)
					}
					calls++
					var request struct {
						Name    string   `json:"name"`
						GroupID int64    `json:"runner_group_id"`
						Labels  []string `json:"labels"`
					}
					if json.NewDecoder(r.Body).Decode(&request) != nil || request.Name != compiled.Spec.RunnerName || request.GroupID != 50 || !exactRunnerObservationLabels(compiled.Spec.Labels, request.Labels) {
						t.Fatal("wrong JIT identity")
					}
					if mode == "lost_reply" {
						return nil, io.ErrUnexpectedEOF
					}
					body := `{"runner":{"id":999,"name":"` + compiled.Spec.RunnerName + `"},"encoded_jit_config":"synthetic"}`
					switch mode {
					case "duplicate_jit":
						body = strings.TrimSuffix(body, "}") + `,"ENCODED_JIT_CONFIG":"other"}`
					case "trailing_jit":
						body += "{}"
					case "oversize_jit":
						body = strings.Repeat(" ", maxApprovedDispatchResponseBytes+1) + body
					case "missing_jit":
						body = `{"runner":{"id":999,"name":"` + compiled.Spec.RunnerName + `"}}`
					}
					return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
				}
				var value any
				switch strings.Replace(path, "/orgs/example/", "/orgs/Example/", 1) {
				case "/orgs/Example/actions/runner-groups/50":
					workflows := []string{"Example/Private/.github/workflows/ci.yml@refs/heads/main", "Example/Other/.github/workflows/check.yml@refs/heads/main"}
					if mode == "extra_workflow" || (mode == "policy_drift_after_verify" && verifiedOnce) {
						workflows = append(workflows, "Example/Private/.github/workflows/unsafe.yml@refs/heads/main")
					}
					value = map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": mode == "public_group", "restricted_to_workflows": true, "selected_workflows": workflows}
				case "/orgs/Example/actions/runner-groups/50/repositories":
					repositories := []any{repo(10, "Example/Private"), repo(11, "Example/Other")}
					if mode == "extra_repo" {
						repositories = append(repositories, repo(12, "Example/Extra"))
					}
					value = map[string]any{"total_count": len(repositories), "repositories": repositories}
				case "/repos/Example/Private/actions/runs/30":
					value = map[string]any{"id": 30, "repository": repo(10, "Example/Private"), "head_repository": repo(10, "Example/Private"), "workflow_id": 20, "event": "push", "run_attempt": 2, "path": ".github/workflows/ci.yml", "head_branch": "main", "head_sha": strings.Repeat("a", 40), "status": "in_progress", "conclusion": nil}
				case "/repos/Example/Private/actions/runs/30/attempts/2/jobs":
					id := 40
					if mode == "wrong_job" {
						id = 41
					}
					value = map[string]any{"total_count": 1, "jobs": []any{map[string]any{"id": id, "run_id": 30, "head_sha": strings.Repeat("a", 40), "head_branch": "main", "status": "queued", "conclusion": nil, "labels": []string{"self-hosted", "linux", "X64"}, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil}}}
				case "/orgs/Example/actions/permissions":
					enabled := "all"
					if mode == "unknown_permission" {
						enabled = "unexpected"
					}
					value = map[string]any{"enabled_repositories": enabled}
				case "/repos/Example/Private/actions/permissions":
					value = map[string]any{"enabled": true}
				case "/orgs/Example/actions/permissions/self-hosted-runners":
					value = map[string]any{"enabled_repositories": "all"}
				case "/repos/Example/Private/actions/workflows/20", "/repos/example/private/actions/workflows/20":
					id := 20
					if mode == "wrong_workflow_metadata" {
						id = 21
					}
					value = map[string]any{"id": id, "path": ".github/workflows/ci.yml", "state": "active"}
				case "/repos/example/other/actions/workflows/21", "/repos/Example/Other/actions/workflows/21":
					id := 21
					if mode == "wrong_other_workflow_metadata" {
						id = 99
					}
					value = map[string]any{"id": id, "path": ".github/workflows/check.yml", "state": "active"}
				case "/repos/Example/Private/git/ref/heads/main":
					value = map[string]any{"ref": "refs/heads/main", "object": map[string]any{"type": "commit", "sha": strings.Repeat("a", 40)}}
				case "/orgs/Example/actions/runner-groups":
					value = map[string]any{"runner_groups": []any{map[string]any{"id": 50, "name": "approved", "restricted_to_workflows": true, "selected_workflows": []string{"Example/Private/.github/workflows/ci.yml@refs/heads/main", "Example/Other/.github/workflows/check.yml@refs/heads/main"}}}}
				case "/orgs/Example/actions/runners":
					total := 0
					if mode == "incomplete_inventory" {
						total = 1
					}
					value = map[string]any{"total_count": total, "runners": []any{}}
				default:
					t.Fatalf("unexpected read %s", path)
				}
				p, _ := json.Marshal(value)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(p))), Header: http.Header{}}, nil
			})
			c, err := NewManagedQueuedCreate(b, raw, policy, resolve, rt)
			if err != nil {
				t.Fatal(err)
			}
			// Read-only verification does not create anything.
			verified, err := c.Verify(context.Background())
			if calls != 0 {
				t.Fatal("read-only observation mutated")
			}
			creates := mode == "ok" || mode == "lost_reply" || strings.HasSuffix(mode, "_jit")
			valid := creates || mode == "policy_drift_after_verify"
			if valid && (err != nil || verified.Compiled.RequestDigest != compiled.RequestDigest || len(verified.PolicyDigest) != 64) {
				t.Fatalf("valid verify failed %v", err)
			}
			if !valid && err == nil {
				t.Fatal("invalid group/demand accepted")
			}
			verifiedOnce = true
			result, err := c.Create(context.Background())
			switch mode {
			case "ok":
				if err != nil || result.RunnerID != 999 || calls != 1 {
					t.Fatalf("valid create: %v calls %d", err, calls)
				}
			case "lost_reply", "duplicate_jit", "trailing_jit", "oversize_jit", "missing_jit":
				if !errors.Is(err, ErrApprovedCreateUnknown) || calls != 1 || result.EncodedJITConfig != "" {
					t.Fatalf("unknown not preserved: %v", err)
				}
			default:
				if err == nil || calls != 0 {
					t.Fatal("refused operation mutated")
				}
			}
			c.Create(context.Background())
			if creates && calls != 1 {
				t.Fatal("repeat creation")
			}
		})
	}
}
