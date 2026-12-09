package internal

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type strictPilotTransport func(*http.Request) (*http.Response, error)

func (f strictPilotTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestStrictPilotBranchAndRevision(t *testing.T) {
	const sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, tc := range []struct {
		name, ref, branch, typ, actual, workflow, group string
		ok                                              bool
	}{
		{"allowed", "refs/heads/main", "refs/heads/main", "commit", sha, "pilot.yml", "pilot", true},
		{"drift", "refs/heads/main", "refs/heads/main", "commit", strings.Repeat("b", 40), "pilot.yml", "pilot", false},
		{"wrong_ref_response", "refs/heads/main", "refs/heads/other", "commit", sha, "pilot.yml", "pilot", false},
		{"tag_object", "refs/heads/main", "refs/heads/main", "tag", sha, "pilot.yml", "pilot", false},
		{"sha_is_not_authorization", sha, "refs/heads/main", "commit", sha, "pilot.yml", "pilot", false},
		{"missing_ref", "", "refs/heads/main", "commit", sha, "pilot.yml", "pilot", false},
		{"short_branch", "main", "refs/heads/main", "commit", sha, "pilot.yml", "pilot", false},
		{"wrong_workflow", "refs/heads/main", "refs/heads/main", "commit", sha, "other.yml", "pilot", false},
		{"wrong_group", "refs/heads/main", "refs/heads/main", "commit", sha, "pilot.yml", "other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := 0
			client := &httpGitHubRunnerClient{baseURL: "https://fixture.invalid", httpClient: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method != "GET" {
					writes++
					t.Fatal("unexpected mutation")
				}
				body := `{}`
				switch r.URL.Path {
				case "/repos/owner/repo":
					body = `{"id":99,"full_name":"owner/repo","private":true}`
				case "/orgs/owner/actions/runner-groups/12":
					body = `{"id":12,"name":"pilot","visibility":"selected","allows_public_repositories":false,"restricted_to_workflows":true,"selected_workflows":["owner/repo/.github/workflows/pilot.yml@refs/heads/main"]}`
				case "/orgs/owner/actions/runner-groups/12/repositories":
					body = `{"total_count":1,"repositories":[{"id":99,"full_name":"owner/repo","private":true}]}`

				case "/orgs/owner/actions/permissions", "/orgs/owner/actions/permissions/self-hosted-runners":
					body = `{"enabled_repositories":"all"}`
				case "/repos/owner/repo/actions/permissions":
					body = `{"enabled":true}`
				case "/repos/owner/repo/actions/workflows/" + tc.workflow:
					body = `{"id":42,"path":".github/workflows/pilot.yml","state":"active"}`
				case "/repos/owner/repo/git/ref/heads/main":
					body = `{"ref":"` + tc.branch + `","object":{"type":"` + tc.typ + `","sha":"` + tc.actual + `"}}`
				case "/orgs/owner/actions/runner-groups":
					body = `{"runner_groups":[{"id":12,"name":"pilot","restricted_to_workflows":true,"selected_workflows":["owner/repo/.github/workflows/pilot.yml@refs/heads/main"]}]}`
				case "/orgs/owner/actions/runners":
					body = `{"runners":[]}`
				default:
					t.Fatalf("unexpected read %s", r.URL.Path)
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}
			out, err := client.PreflightOrg(context.Background(), GitHubRunnerProviderPreflightRequest{Organization: "owner", Repository: "owner/repo", Workflow: tc.workflow, Ref: tc.ref, ExpectedHeadSHA: sha, ExpectedRunnerGroupID: 12, ExpectedRepositoryID: 99, RunnerGroup: tc.group}, "synthetic")
			accepted := err == nil && out.ActionsEnabled && out.SelfHostedAllowed && out.RunnerGroupID == 12 && out.ResolvedRefSHA == sha
			{
				module, e := newGitHubRunnerProviderModule("strict", map[string]any{"token": "synthetic", "provider_token": "synthetic-provider", "organizations": []any{"owner"}, "repositories": []any{"owner/repo"}, "runner_groups": []any{"pilot", "other"}}, client)
				if e != nil {
					t.Fatal(e)
				}
				body, _ := json.Marshal(map[string]any{"repository": "owner/repo", "workflow": tc.workflow, "ref": tc.ref, "expected_head_sha": sha, "expected_runner_group_id": 12, "expected_repository_id": 99, "runner_name": "wfc-stg-ghp-linux-worker-task", "runner_group": tc.group, "labels": []string{"self-hosted", "linux", "wfc-stg-ghp-linux-worker-task", "wfc-ghp-stg", "wfc-ghp-ephemeral"}})
				endpoint := "/jitconfig"
				if tc.ok {
					endpoint = "/preflight"
				}
				request := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/orgs/owner/runners"+endpoint, strings.NewReader(string(body)))
				request.Header.Set("Authorization", "Bearer synthetic-provider")
				response := httptest.NewRecorder()
				module.HTTPHandler().ServeHTTP(response, request)
				if tc.ok && response.Code != http.StatusOK {
					t.Fatalf("preflight handler status=%d", response.Code)
				}
				if response.Code == http.StatusCreated {
					t.Fatal("invalid strict JIT accepted")
				}
			}

			if accepted != tc.ok || writes != 0 {
				t.Fatalf("accepted=%t err=%v writes=%d", accepted, err, writes)
			}
		})
	}
}

func TestStrictPilotExactGroupPolicy(t *testing.T) {
	for _, name := range []string{"allowed", "extra_workflow", "recreated_group", "public_repo", "extra_repo", "wrong_repo_id", "missing_private", "workflow_case"} {
		t.Run(name, func(t *testing.T) {
			req := GitHubRunnerProviderPreflightRequest{Organization: "owner", Repository: "owner/repo", Workflow: "pilot.yml", Ref: "refs/heads/main", ExpectedHeadSHA: strings.Repeat("a", 40), ExpectedRunnerGroupID: 12, ExpectedRepositoryID: 99, RunnerGroup: "pilot"}
			client := &httpGitHubRunnerClient{baseURL: "https://fixture.invalid", httpClient: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method != "GET" {
					t.Fatal("mutation")
				}
				repo := map[string]any{"id": 99, "full_name": "owner/repo", "private": true}
				if name == "public_repo" {
					repo["private"] = false
				}
				if name == "wrong_repo_id" {
					repo["id"] = 100
				}
				if name == "missing_private" {
					delete(repo, "private")
				}
				group := map[string]any{"id": 12, "name": "pilot", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": []string{"owner/repo/.github/workflows/pilot.yml@refs/heads/main"}}
				if name == "extra_workflow" {
					group["selected_workflows"] = []string{"owner/repo/.github/workflows/pilot.yml@refs/heads/main", "owner/repo/.github/workflows/other.yml@refs/heads/main"}
				}
				if name == "recreated_group" {
					group["id"] = 13
				}
				if name == "workflow_case" {
					group["selected_workflows"] = []string{"owner/repo/.github/workflows/Pilot.yml@refs/heads/main"}
				}
				var out any
				switch r.URL.Path {
				case "/repos/owner/repo":
					out = repo
				case "/orgs/owner/actions/runner-groups/12":
					out = group
				case "/orgs/owner/actions/runner-groups/12/repositories":
					repos := []any{repo}
					if name == "extra_repo" {
						repos = append(repos, repo)
					}
					out = map[string]any{"total_count": len(repos), "repositories": repos}
				default:
					t.Fatal("unexpected path")
				}
				b, _ := json.Marshal(out)
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(b)))}, nil
			})}}
			if err := client.verifyStrictPilotGroup(context.Background(), req, "synthetic"); (err == nil) != (name == "allowed") {
				t.Fatalf("err=%v", err)
			}
		})
	}
}
func TestStrictPilotAttemptReadback(t *testing.T) {
	for _, name := range []string{"allowed", "missing_run", "duplicate", "incomplete", "pagination"} {
		t.Run(name, func(t *testing.T) {
			client := &httpGitHubRunnerClient{baseURL: "https://fixture.invalid", httpClient: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method != "GET" || r.URL.Path != "/repos/owner/repo/actions/runs/11/attempts/2/jobs" {
					t.Fatal("not exact attempt")
				}
				j := GitHubWorkflowJob{ID: 22, RunID: 11, Status: "queued"}
				if name == "missing_run" {
					j.RunID = 0
				}
				jobs := []GitHubWorkflowJob{j}
				if name == "duplicate" {
					jobs = append(jobs, j)
				}
				total := len(jobs)
				if name == "incomplete" {
					total++
				}
				h := make(http.Header)
				if name == "pagination" {
					h.Set("Link", "synthetic")
				}
				b, _ := json.Marshal(map[string]any{"total_count": total, "jobs": jobs})
				return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
			})}}
			_, err := client.ListWorkflowRunAttemptJobs(context.Background(), "owner", "repo", 11, 2, "synthetic")
			if (err == nil) != (name == "allowed") {
				t.Fatalf("err=%v", err)
			}
		})
	}
}
func TestStrictPilotArgumentAdapterPreservesTuple(t *testing.T) {
	args := map[string]any{"organization": "owner", "ref": "refs/heads/main", "expected_head_sha": strings.Repeat("a", 40), "expected_runner_group_id": 12, "expected_repository_id": 99, "expected_run_attempt": 2, "workflow_run_id": 11, "workflow_job_id": 22}
	req, err := ephemeralRunnerJobRequestFromArgs(args)
	if err != nil || req.ExpectedHeadSHA != args["expected_head_sha"] || req.ExpectedRunnerGroupID != 12 || req.ExpectedRepositoryID != 99 || req.ExpectedRunAttempt != 2 || req.WorkflowRunID != 11 || req.WorkflowJobID != 22 {
		t.Fatalf("tuple lost: %+v %v", req, err)
	}
}

func TestStrictPilotAttemptHandler(t *testing.T) {
	for _, attempt := range []string{"2", "0", "-1", "bad", "2&expected_run_attempt=3", ""} {
		t.Run(attempt, func(t *testing.T) {
			calls := 0
			client := &httpGitHubRunnerClient{baseURL: "https://fixture.invalid", httpClient: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "GET" || r.URL.Path != "/repos/owner/repo/actions/runs/11/attempts/2/jobs" {
					t.Fatal("incorrect upstream route")
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"total_count":1,"jobs":[{"id":22,"run_id":11,"status":"queued"}]}`))}, nil
			})}}
			module, err := newGitHubRunnerProviderModule("strict", map[string]any{"token": "synthetic", "provider_token": "synthetic-provider", "organizations": []any{"owner"}, "repositories": []any{"owner/repo"}, "runner_groups": []any{"pilot"}}, client)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("GET", "https://fixture.invalid/v1/actions/repos/owner/repo/actions/runs/11/jobs?expected_run_attempt="+attempt, nil)
			req.Header.Set("Authorization", "Bearer synthetic-provider")
			w := httptest.NewRecorder()
			module.HTTPHandler().ServeHTTP(w, req)
			if attempt == "2" {
				if w.Code != 200 || calls != 1 {
					t.Fatalf("status=%d calls=%d", w.Code, calls)
				}
			} else if w.Code == 200 || calls != 0 {
				t.Fatalf("invalid attempt admitted: status=%d calls=%d", w.Code, calls)
			}
		})
	}
}
