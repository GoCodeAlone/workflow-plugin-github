package runnerapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRunnerGroupNonoccupancyStrictReadOnly(t *testing.T) {
	const groupPath = "/orgs/example/actions/runner-groups"
	const orgRunners = "/orgs/example/actions/runners"
	const members = groupPath + "/50/runners"
	const repos = groupPath + "/50/repositories"
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "fixture"}
	for _, name := range []string{"empty-positive", "unrelated-runner-positive", "org-name-alias", "org-label-alias",
		"group-member", "partial-org", "partial-group", "missing-visible", "wrong-group", "wrong-workflow", "wrong-repository",
		"default-group", "inherited-group", "duplicate-runner", "pagination", "redirect", "rate-limit", "cancel",
		"wrong-credential-binding", "wrong-repository-scope", "write-credential", "unproved-readonly", "duplicate-alias", "missing-alias-list"} {
		t.Run(name, func(t *testing.T) {
			scope := RunnerGroupNonoccupancyScope{Organization: "example", GroupID: 50, GroupName: "approved",
				Repository: "example/private", RepositoryID: 10, WorkflowID: 20, WorkflowPath: ".github/workflows/ci.yml",
				Ref: "refs/heads/main", RunnerAliases: []string{"old-runner", "old-marker"}}
			credential := InstallationCredential{binding: binding, organization: "example", token: "fixture-read-token",
				expires: time.Now().Add(time.Minute), scope: &installationCredentialScope{repositoryIDs: []int64{10}, actionsRead: true, contentsRead: true, runnersRead: true, allGrantsRead: true}}
			switch name {
			case "wrong-credential-binding":
				credential.binding.Generation++
			case "wrong-repository-scope":
				credential.scope.repositoryIDs = []int64{10, 11}
			case "write-credential":
				credential.scope.runnersWrite = true
			case "unproved-readonly":
				credential.scope.allGrantsRead = false
			case "duplicate-alias":
				scope.RunnerAliases = []string{"old-runner", "OLD-RUNNER"}
			case "missing-alias-list":
				scope.RunnerAliases = nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			group := func() map[string]any {
				row := map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false,
					"restricted_to_workflows": true, "selected_workflows": []string{"example/private/.github/workflows/ci.yml@refs/heads/main"},
					"default": false, "inherited": false}
				switch name {
				case "wrong-group":
					row["id"] = 51
				case "default-group":
					row["default"] = true
				case "inherited-group":
					row["inherited"] = true
				}
				return row
			}
			repository := func() map[string]any {
				row := map[string]any{"id": 10, "full_name": "example/private", "private": true, "fork": false, "owner": map[string]any{"id": 2}}
				if name == "wrong-repository" {
					row["id"] = 11
				}
				return row
			}
			runner := func(id int64, runnerName, label string) map[string]any {
				return map[string]any{"id": id, "name": runnerName, "status": "offline", "busy": false,
					"labels": []map[string]any{{"id": 1, "name": label, "type": "custom"}}}
			}
			page := func(key string, rows []map[string]any) map[string]any {
				if rows == nil {
					rows = []map[string]any{}
				}
				return map[string]any{"total_count": len(rows), key: rows}
			}
			expectedRequests := []string{"/repos/example/private", "/repos/example/private/actions/workflows/20", groupPath,
				groupPath, repos, orgRunners, members}
			calls := 0
			resolverCalls := 0
			resolve := func(_ context.Context, got InstallationBinding) (InstallationCredential, error) {
				resolverCalls++
				if got != binding {
					t.Fatal("wrong installation binding")
				}
				return credential, nil
			}
			transport := observationRoundTripper(func(req *http.Request) (*http.Response, error) {
				if calls >= len(expectedRequests) || req.URL.Path != expectedRequests[calls] || req.Method != http.MethodGet ||
					req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.Body != nil ||
					req.Header.Get("Authorization") != "Bearer fixture-read-token" || req.Header.Get("Accept") != "application/vnd.github+json" ||
					req.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("unexpected provider request")
				}
				calls++
				q := req.URL.Query()
				if calls <= 2 {
					if len(q) != 0 {
						t.Fatal("unexpected exact resource query")
					}
				} else {
					want := 2
					if calls == 4 {
						want++
						if q.Get("visible_to_repository") != "example/private" || len(q["visible_to_repository"]) != 1 {
							t.Fatal("wrong visible scope")
						}
					}
					if len(q) != want || q.Get("per_page") != "100" || q.Get("page") != "1" || len(q["per_page"]) != 1 || len(q["page"]) != 1 {
						t.Fatal("wrong inventory query")
					}
				}
				var body any
				header := http.Header{}
				status := http.StatusOK
				switch calls {
				case 1:
					body = repository()
				case 2:
					wf := map[string]any{"id": 20, "path": ".github/workflows/ci.yml", "state": "active"}
					if name == "wrong-workflow" {
						wf["path"] = ".github/workflows/foreign.yml"
					}
					body = wf
				case 3, 4:
					rows := []map[string]any{group()}
					if name == "missing-visible" && calls == 4 {
						rows = nil
					}
					body = page("runner_groups", rows)
				case 5:
					body = page("repositories", []map[string]any{repository()})
				case 6:
					var rows []map[string]any
					switch name {
					case "unrelated-runner-positive", "group-member":
						rows = append(rows, runner(11, "other", "other"))
					case "org-name-alias":
						rows = append(rows, runner(11, "OLD-RUNNER", "other"))
					case "org-label-alias":
						rows = append(rows, runner(11, "other", "OLD-MARKER"))
					case "duplicate-runner":
						rows = append(rows, runner(11, "other", "other"), runner(11, "other2", "other2"))
					}
					inv := page("runners", rows)
					if name == "partial-org" {
						inv["total_count"] = 1
					}
					if name == "pagination" {
						header.Set("Link", "<https://api.github.com/next>; rel=next")
					}
					if name == "redirect" {
						status = http.StatusFound
						header.Set("Location", "https://foreign.invalid/")
					}
					if name == "rate-limit" {
						status = http.StatusTooManyRequests
					}
					if name == "cancel" {
						cancel()
					}
					body = inv
				case 7:
					var rows []map[string]any
					if name == "group-member" {
						rows = append(rows, runner(11, "other", "other"))
					}
					inv := page("runners", rows)
					if name == "partial-group" {
						inv["total_count"] = 1
					}
					body = inv
				}
				data, err := json.Marshal(body)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(string(data))), ContentLength: int64(len(data))}, nil
			})
			got, err := ObserveRunnerGroupNonoccupancy(ctx, binding, scope, resolve, transport)
			positive := name == "empty-positive" || name == "unrelated-runner-positive"
			if positive {
				if err != nil || len(got.ScopeSHA256) != 64 || got.ObservedFrom.IsZero() || got.ObservedAt.Before(got.ObservedFrom) ||
					calls != len(expectedRequests) || resolverCalls != 1 {
					t.Fatalf("complete read-only absence was not established: %v", err)
				}
			} else if err == nil || got != (RunnerGroupNonoccupancy{}) {
				t.Fatal("unknown, occupied, or foreign scope accepted")
			}
			if (name == "wrong-credential-binding" || name == "wrong-repository-scope" || name == "write-credential" || name == "unproved-readonly" ||
				name == "duplicate-alias" || name == "missing-alias-list") && calls != 0 {
				t.Fatal("invalid scope triggered provider request")
			}
		})
	}
}
