package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestManagedCompatibleCensus(t *testing.T) {
	raw, err := json.Marshal(managedAttachFixture())
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := CompileManagedQueuedWorkflowInput(raw)
	if err != nil {
		t.Fatal(err)
	}
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "ref"}
	for _, tc := range []struct {
		name        string
		primary     string
		sibling     string
		siblingLast bool
		control     string
		want        ManagedCompatibleDisposition
		count       int
		wantErr     error
	}{
		{"complete_zero", "", "", false, "", ManagedCompatibleEmpty, 0, nil},
		{"selected_second_scope", "exact", "", false, "", ManagedCompatibleSelected, 1, nil},
		{"selected_first_scope", "exact", "", true, "", ManagedCompatibleSelected, 1, nil},
		{"subset_only", "", "subset", false, "", ManagedCompatibleOther, 1, nil},
		{"other_exact_only", "", "exact", false, "", ManagedCompatibleOther, 1, nil},
		{"selected_and_sibling_subset", "exact", "subset", true, "", ManagedCompatibleAmbiguous, 2, nil},
		{"selected_and_sibling_name", "exact", "runner-name", true, "", ManagedCompatibleAmbiguous, 2, nil},
		{"selected_and_sibling_exact", "exact", "exact", true, "", ManagedCompatibleAmbiguous, 2, nil},
		{"partial_sibling_after_selected", "exact", "partial", true, "", "", 0, ErrQueuedDemandIncomplete},
		{"rate_limited_sibling_after_selected", "exact", "rate-limit", true, "", "", 0, ErrQueuedDemandRateLimited},
		{"uncertain_sibling_after_selected", "exact", "unknown-branch", true, "", "", 0, ErrQueuedDemandUncertain},
		{"duplicate_job_across_scopes", "exact", "duplicate-job", true, "", "", 0, ErrQueuedDemandUncertain},
		{"whole_group_run_bound", "many-empty", "many-empty", true, "", "", 0, ErrQueuedDemandIncomplete},
		{"changed_group_after_scan", "exact", "", true, "group-drift", "", 0, ErrQueuedDemandUncertain},
		{"wrong_workflow_metadata", "exact", "", true, "workflow-drift", "", 0, ErrQueuedDemandUncertain},
		{"credential_missing_repo", "exact", "", true, "bad-credential", "", 0, ErrQueuedDemandUnavailable},
		{"same_workflow_multiple_refs", "exact", "", true, "multiple-refs", "", 0, ErrQueuedDemandUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			siblingName := "Other"
			if tc.siblingLast {
				siblingName = "Zother"
			}
			type fixtureScope struct {
				name                   string
				id, workflow, run, job int64
				path, mode             string
			}
			primary := fixtureScope{"Private", 10, 20, 30, 40, ".github/workflows/ci.yml", tc.primary}
			sibling := fixtureScope{siblingName, 11, 21, 31, 41, ".github/workflows/check.yml", tc.sibling}
			scopes := []fixtureScope{primary, sibling}
			policy := ManagedRunnerGroupPolicy{Organization: "Example", GroupID: 50, GroupName: "approved"}
			for _, s := range scopes {
				policy.Repositories = append(policy.Repositories, ManagedRunnerRepository{Repository: "Example/" + s.name, RepositoryID: s.id,
					Workflows: []ManagedRunnerWorkflow{{WorkflowID: s.workflow, Path: s.path, Ref: "refs/heads/main"}}})
			}
			if tc.control == "multiple-refs" {
				policy.Repositories[0].Workflows = append(policy.Repositories[0].Workflows,
					ManagedRunnerWorkflow{WorkflowID: 20, Path: primary.path, Ref: "refs/heads/other"})
			}

			resolveCalls, groupReads, calls := 0, 0, 0
			listReads := map[int64]int{}
			resolve := func(_ context.Context, got InstallationBinding) (InstallationCredential, error) {
				resolveCalls++
				if got != binding {
					t.Fatal("wrong binding")
				}
				c, err := NewInstallationCredential(binding, "Example", "synthetic", time.Now().Add(time.Minute))
				if err != nil {
					t.Fatal(err)
				}
				ids := []int64{10, 11}
				if tc.control == "bad-credential" {
					ids = []int64{10}
				}
				c.scope = &installationCredentialScope{repositoryIDs: ids, actionsRead: true}
				return c, nil
			}
			repo := func(s fixtureScope) map[string]any {
				return map[string]any{"id": s.id, "full_name": "Example/" + s.name, "private": true, "fork": false, "owner": map[string]any{"id": binding.AccountID}}
			}
			run := func(s fixtureScope, id int64) map[string]any {
				branch := "main"
				if s.mode == "unknown-branch" {
					branch = "other"
				}
				return map[string]any{"id": id, "repository": repo(s), "head_repository": repo(s), "workflow_id": s.workflow, "event": "push", "run_attempt": 2, "path": s.path, "head_branch": branch, "head_sha": strings.Repeat("a", 40), "status": "in_progress", "conclusion": nil}
			}
			response := func(value any, status int) *http.Response {
				raw, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(raw)))}
			}
			transport := managedCreateTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodGet || r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic" || r.Body != nil {
					t.Fatal("census invoked a mutation or foreign transport")
				}
				path := strings.ToLower(r.URL.Path)
				switch path {
				case "/orgs/example/actions/runner-groups/50":
					groupReads++
					workflows := []string{"Example/Private/.github/workflows/ci.yml@refs/heads/main", "Example/" + siblingName + "/.github/workflows/check.yml@refs/heads/main"}
					if tc.control == "group-drift" && groupReads > 1 {
						workflows = append(workflows, "Example/Private/.github/workflows/foreign.yml@refs/heads/main")
					}
					return response(map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": workflows}, http.StatusOK), nil
				case "/orgs/example/actions/runner-groups/50/repositories":
					return response(map[string]any{"total_count": 2, "repositories": []any{repo(primary), repo(sibling)}}, http.StatusOK), nil
				}
				for _, s := range scopes {
					base := "/repos/example/" + strings.ToLower(s.name) + "/actions"
					workflowPath := fmt.Sprintf("%s/workflows/%d", base, s.workflow)
					if path == workflowPath {
						id := s.workflow
						if tc.control == "workflow-drift" && s.id == 11 {
							id++
						}
						return response(map[string]any{"id": id, "path": s.path, "state": "active"}, http.StatusOK), nil
					}
					if path == workflowPath+"/runs" {
						listReads[s.id]++
						q := r.URL.Query()
						if len(q) != 2 || q.Get("per_page") != "20" || (q.Get("status") != "queued" && q.Get("status") != "in_progress" && q.Get("status") != "requested" && q.Get("status") != "waiting" && q.Get("status") != "pending") {
							t.Fatal("group census hid runs behind desired branch or event")
						}
						rows := []any{}
						if q.Get("status") == "in_progress" && s.mode != "" {
							if s.mode == "rate-limit" {
								return response(map[string]any{}, http.StatusTooManyRequests), nil
							}
							if s.mode == "many-empty" {
								for i := int64(0); i < 11; i++ {
									rows = append(rows, run(s, s.run*100+i))
								}
							} else {
								rows = append(rows, run(s, s.run))
							}
						}
						return response(map[string]any{"total_count": len(rows), "workflow_runs": rows}, http.StatusOK), nil
					}
					prefix := base + "/runs/"
					if !strings.HasPrefix(path, prefix) {
						continue
					}
					suffix := strings.TrimPrefix(path, prefix)
					runID, rest, _ := strings.Cut(suffix, "/")
					id, err := strconv.ParseInt(runID, 10, 64)
					if err != nil || (s.mode != "many-empty" && id != s.run) || (s.mode == "many-empty" && (id < s.run*100 || id >= s.run*100+11)) {
						t.Fatal("unexpected run identity")
					}
					if rest == "" {
						return response(run(s, id), http.StatusOK), nil
					}
					if rest != "attempts/2/jobs" || r.URL.RawQuery != "per_page=100" {
						t.Fatal("non-exact attempt jobs read")
					}
					jobs := []any{}
					if s.mode != "many-empty" {
						labels, jobID := compiled.Target.Labels, s.job
						switch s.mode {
						case "subset", "partial":
							labels = []string{"self-hosted"}
						case "runner-name":
							labels = []string{compiled.Spec.RunnerName}
						case "duplicate-job":
							jobID = primary.job
						}
						jobs = append(jobs, map[string]any{"id": jobID, "run_id": id, "run_attempt": 2, "head_sha": strings.Repeat("a", 40), "head_branch": "main", "status": "queued", "conclusion": nil, "labels": labels, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil})
					}
					total := len(jobs)
					if s.mode == "partial" {
						total++
					}
					return response(map[string]any{"total_count": total, "jobs": jobs}, http.StatusOK), nil
				}
				t.Fatalf("unexpected provider read %s", path)
				return nil, errors.New("unexpected provider read")
			})
			c, err := NewManagedQueuedCreate(binding, raw, policy, resolve, transport)
			if err != nil {
				t.Fatalf("invalid fixture setup: %v", err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			got, err := c.CensusCompatible(ctx)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("census error=%v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				if !reflect.DeepEqual(got, ManagedCompatibleCensus{}) {
					t.Fatalf("partial census was returned: %+v", got)
				}
				if tc.control == "bad-credential" && (resolveCalls != 1 || calls != 0) {
					t.Fatal("bad credential reached provider")
				}
				if tc.control == "multiple-refs" && (resolveCalls != 0 || calls != 0) {
					t.Fatal("overlapping workflow refs reached provider")
				}
				return
			}
			if got.Disposition != tc.want || got.CompatibleCount != tc.count || got.ScopeCount != 2 ||
				got.PolicyDigest != c.policyDigest || got.RequestDigest != compiled.RequestDigest ||
				got.ObservedFrom.IsZero() || got.ObservedAt.Before(got.ObservedFrom) || resolveCalls != 1 ||
				listReads[10] != 5 || listReads[11] != 5 || groupReads != 2 {
				t.Fatalf("incomplete or wrong group census: %+v scopes=%v groups=%d resolve=%d", got, listReads, groupReads, resolveCalls)
			}
		})
	}
}
