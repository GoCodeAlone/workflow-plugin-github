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

type strictCreateTransport func(*http.Request) (*http.Response, error)

func (f strictCreateTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestStrictApprovedCreateActualClient(t *testing.T) {
	for _, mode := range []string{"success", "repository", "group", "head", "ref", "cancel", "workflow_id", "workflow_path", "late_workflow_drift", "account", "lost", "redirect", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			sha := strings.Repeat("a", 40)
			name := "wfc-test-ghp-linux-one"
			path := ".github/workflows/github-compute-go-pilot.yml"
			binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			target := GitHubRunnerProviderPreflightRequest{Organization: "Example", Repository: "Example/Private", Workflow: "435025276", Ref: "refs/heads/main", RunnerName: name, RunnerGroup: "synthetic", Labels: []string{"self-hosted", "linux", name, "wfc-ghp-test", "wfc-ghp-ephemeral"}, DispatchContract: ApprovedDispatchContractV1, ApprovedDispatchHeadSHA: sha, ExpectedHeadSHA: sha, ExpectedRunnerGroupID: 23, ExpectedRepositoryID: 10}
			posts, gets, workflowReads := 0, 0, 0
			createCtx, cancelCreate := context.WithCancel(t.Context())
			defer cancelCreate()
			transport := strictCreateTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-only" {
					t.Fatal("wrong fixed origin/custody")
				}
				if _, ok := r.Context().Deadline(); !ok {
					t.Fatal("unbounded request")
				}
				status := 200
				var body any
				if r.Method == "POST" {
					posts++
					if r.URL.Path != "/orgs/Example/actions/runners/generate-jitconfig" {
						t.Fatal("unexpected mutation")
					}
					var in struct {
						RunnerGroupID int64    `json:"runner_group_id"`
						Name          string   `json:"name"`
						Labels        []string `json:"labels"`
					}
					if json.NewDecoder(r.Body).Decode(&in) != nil || in.RunnerGroupID != 23 || in.Name != name || strings.Join(in.Labels, ",") != strings.Join([]string{"self-hosted", "linux", name, "wfc-ghp-test", "wfc-ghp-ephemeral"}, ",") {
						t.Fatal("unpinned JIT request")
					}
					if mode == "cancel" {
						cancelCreate()
					}
					if mode == "lost" {
						return nil, errors.New("synthetic lost response")
					}
					status = 201
					body = map[string]any{"runner": map[string]any{"id": 42, "name": name}, "encoded_jit_config": "synthetic-jit"}
				} else if r.Method == "GET" {
					gets++
					switch r.URL.Path {
					case "/repos/Example/Private":
						id := 10
						if mode == "repository" {
							id = 11
						}
						body = map[string]any{"id": id, "full_name": "Example/Private", "private": true}
					case "/orgs/Example/actions/runner-groups/23":
						id := 23
						if mode == "group" {
							id = 24
						}
						body = map[string]any{"id": id, "name": "synthetic", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": []string{"Example/Private/" + path + "@refs/heads/main"}}
					case "/orgs/Example/actions/runner-groups/23/repositories":
						body = map[string]any{"total_count": 1, "repositories": []any{map[string]any{"id": 10, "full_name": "Example/Private", "private": true}}}
					case "/orgs/Example/actions/permissions", "/orgs/Example/actions/permissions/self-hosted-runners":
						body = map[string]any{"enabled_repositories": "all"}
					case "/repos/Example/Private/actions/permissions":
						body = map[string]any{"enabled": true}
					case "/repos/Example/Private/actions/workflows/435025276", "/repos/Example/Private/actions/workflows/github-compute-go-pilot.yml":
						workflowReads++
						id := 435025276
						p := path
						if mode == "workflow_id" {
							id++
						}
						if mode == "workflow_path" || (mode == "late_workflow_drift" && workflowReads > 1) {
							p = ".github/workflows/other.yml"
						}
						body = map[string]any{"id": id, "path": p, "state": "active"}
						if mode == "redirect" {
							status = 302
						}
						if mode == "duplicate" {
							return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"id":435025276,"id":1,"path":"` + path + `","state":"active"}`)), Request: r}, nil
						}
					case "/repos/Example/Private/git/ref/heads/main":
						got := sha
						if mode == "head" {
							got = strings.Repeat("b", 40)
						}
						ref := "refs/heads/main"
						if mode == "ref" {
							ref = "refs/heads/other"
						}
						body = map[string]any{"ref": ref, "object": map[string]any{"type": "commit", "sha": got}}
					case "/orgs/Example/actions/runner-groups":
						body = map[string]any{"runner_groups": []any{map[string]any{"id": 23, "name": "synthetic", "restricted_to_workflows": true, "selected_workflows": []string{"Example/Private/" + path + "@refs/heads/main"}}}}
					case "/orgs/Example/actions/runners":
						body = map[string]any{"total_count": 0, "runners": []any{}}
					default:
						t.Fatalf("unexpected GET %s", r.URL.Path)
					}
				} else {
					t.Fatal("unexpected method")
				}
				raw, _ := json.Marshal(body)
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(raw))), Request: r}, nil
			})
			resolver := func(context.Context, InstallationBinding) (InstallationCredential, error) {
				b := binding
				if mode == "account" {
					b.AccountID++
				}
				return NewInstallationCredential(b, "Example", "synthetic-only", time.Now().Add(time.Minute))
			}
			c, err := NewStrictApprovedCreate(binding, target, path, resolver, transport)
			if err != nil {
				t.Fatal(err)
			}
			target.Labels[0] = "mutated"
			out, err := c.Create(createCtx)
			if mode == "success" {
				if err != nil || posts != 1 || out.RunnerID != 42 || out.EncodedJITConfig != "synthetic-jit" {
					t.Fatalf("success failed %v %+v", err, out)
				}
			} else if mode == "lost" || mode == "cancel" {
				if !errors.Is(err, ErrApprovedCreateUnknown) || posts != 1 || out.EncodedJITConfig != "" {
					t.Fatal("lost response replayable")
				}
			} else if err == nil || posts != 0 {
				t.Fatalf("refusal reached create %v %d", err, posts)
			}
			before := gets + posts
			if _, err = c.Create(t.Context()); err == nil || gets+posts != before {
				t.Fatal("single use retried")
			}
		})
	}
}

func TestStrictApprovedCreateConstructorRefusesIncompletePins(t *testing.T) {
	binding := InstallationBinding{1, 2, 3, 1, "synthetic"}
	sha := strings.Repeat("a", 40)
	target := GitHubRunnerProviderPreflightRequest{Organization: "Example", Repository: "Example/Private", Workflow: "435025276", Ref: "refs/heads/main", RunnerName: "wfc-test-ghp-linux-one", RunnerGroup: "synthetic", Labels: []string{"self-hosted", "linux", "wfc-test-ghp-linux-one", "wfc-ghp-test", "wfc-ghp-ephemeral"}, DispatchContract: ApprovedDispatchContractV1, ApprovedDispatchHeadSHA: sha, ExpectedHeadSHA: sha, ExpectedRunnerGroupID: 23, ExpectedRepositoryID: 10}
	resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
		t.Fatal("constructor resolved credential")
		return InstallationCredential{}, nil
	}
	transport := strictCreateTransport(func(*http.Request) (*http.Response, error) { t.Fatal("constructor called HTTP"); return nil, nil })
	for _, mode := range []string{"repository", "group", "head", "approved_head", "workflow", "noncanonical_id", "path", "contract", "ref"} {
		t.Run(mode, func(t *testing.T) {
			req := target
			path := ".github/workflows/github-compute-go-pilot.yml"
			switch mode {
			case "repository":
				req.ExpectedRepositoryID = 0
			case "group":
				req.ExpectedRunnerGroupID = 0
			case "head":
				req.ExpectedHeadSHA = ""
			case "approved_head":
				req.ApprovedDispatchHeadSHA = strings.Repeat("b", 40)
			case "workflow":
				req.Workflow = "pilot.yml"
			case "noncanonical_id":
				req.Workflow = "0435025276"
			case "path":
				path = ".github/workflows/../pilot.yml"
			case "contract":
				req.DispatchContract = ""
			case "ref":
				req.Ref = "refs/heads/other"
			}
			if c, err := NewStrictApprovedCreate(binding, req, path, resolve, transport); err == nil || c != nil {
				t.Fatal("incomplete pins accepted")
			}
		})
	}
	// The existing public constructor continues to reject the mixed request.
	if c, err := NewApprovedCreate(binding, target, resolve, transport); err == nil || c != nil {
		t.Fatal("legacy mixed-field refusal changed")
	}
}
