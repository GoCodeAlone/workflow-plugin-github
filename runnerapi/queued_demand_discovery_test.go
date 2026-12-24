package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestQueuedDemandDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"push", nil}, {"dispatch", nil}, {"label_case", nil}, {"other_job", nil},
		{"empty", ErrQueuedDemandAbsent}, {"no_jobs", ErrQueuedDemandAbsent},
		{"labels", ErrQueuedDemandAbsent}, {"assigned", ErrQueuedDemandAbsent}, {"partial_assignment", ErrQueuedDemandUncertain},
		{"completed_job", ErrQueuedDemandAbsent}, {"waiting_job", ErrQueuedDemandAbsent},
		{"multiple", ErrQueuedDemandAmbiguous}, {"multiple_runs", ErrQueuedDemandAmbiguous},
		{"partial_runs", ErrQueuedDemandIncomplete}, {"partial_jobs", ErrQueuedDemandIncomplete},
		{"pagination_runs", ErrQueuedDemandIncomplete}, {"pagination_jobs", ErrQueuedDemandIncomplete}, {"later_partial_jobs", ErrQueuedDemandIncomplete}, {"later_rate_limit", ErrQueuedDemandRateLimited},
		{"run_count_limit", ErrQueuedDemandIncomplete}, {"run_count_null", ErrQueuedDemandUncertain},
		{"duplicate_run", ErrQueuedDemandUncertain}, {"duplicate_job", ErrQueuedDemandUncertain},
		{"repository", ErrQueuedDemandUncertain}, {"owner", ErrQueuedDemandUncertain},
		{"fork", ErrQueuedDemandUncertain}, {"public", ErrQueuedDemandUncertain},
		{"workflow", ErrQueuedDemandUncertain}, {"event", ErrQueuedDemandUncertain},
		{"branch", ErrQueuedDemandUncertain}, {"path", ErrQueuedDemandUncertain},
		{"run_id", ErrQueuedDemandUncertain}, {"attempt", ErrQueuedDemandUncertain},
		{"head", ErrQueuedDemandUncertain}, {"job_attempt", ErrQueuedDemandUncertain},
		{"job_branch", ErrQueuedDemandUncertain}, {"job_head", ErrQueuedDemandUncertain},
		{"job_run", ErrQueuedDemandUncertain}, {"assignment_missing", ErrQueuedDemandUncertain},
		{"labels_duplicate", ErrQueuedDemandUncertain}, {"unknown_job_state", ErrQueuedDemandUncertain},
		{"canceled_during_read", ErrQueuedDemandUncertain}, {"changed_attempt", ErrQueuedDemandUncertain},
		{"wrong_returned_scope", ErrQueuedDemandUnavailable}, {"rate_limit", ErrQueuedDemandRateLimited},
		{"rate_limit_403", ErrQueuedDemandRateLimited}, {"server_error", ErrQueuedDemandUnavailable},
		{"redirect", ErrQueuedDemandUnavailable}, {"trailing", ErrQueuedDemandUncertain},
		{"cancel", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := queuedTarget()
			if tc.name == "dispatch" {
				target.Event = "workflow_dispatch"
			}
			binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			scope := QueuedDemandScope{Repository: target.Repository, RepositoryID: target.RepositoryID, Workflow: ManagedRunnerWorkflow{WorkflowID: target.WorkflowID, Path: target.WorkflowPath, Ref: target.Ref}, Labels: target.Labels}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo := func() map[string]any {
				return map[string]any{"id": target.RepositoryID, "full_name": target.Repository, "private": true, "fork": false, "owner": map[string]any{"id": binding.AccountID}}
			}
			run := func(id int64) map[string]any {
				return map[string]any{"id": id, "repository": repo(), "head_repository": repo(), "workflow_id": target.WorkflowID, "event": target.Event, "run_attempt": target.Attempt, "path": target.WorkflowPath, "head_branch": "release/one", "head_sha": target.HeadSHA, "status": "in_progress", "conclusion": nil}
			}
			job := func(runID, jobID int64) map[string]any {
				return map[string]any{"id": jobID, "run_id": runID, "run_attempt": target.Attempt, "head_sha": target.HeadSHA, "head_branch": "release/one", "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": []string{"self-hosted", "linux", "X64"}}
			}
			mutateRun := func(m map[string]any) {
				switch tc.name {
				case "repository":
					m["repository"].(map[string]any)["id"] = 11
				case "owner":
					m["head_repository"].(map[string]any)["owner"] = map[string]any{"id": 4}
				case "fork":
					m["head_repository"].(map[string]any)["fork"] = true
				case "public":
					m["repository"].(map[string]any)["private"] = false
				case "workflow":
					m["workflow_id"] = 21
				case "event":
					m["event"] = "pull_request_target"
				case "branch":
					m["head_branch"] = "other"
				case "path":
					m["path"] = ".github/workflows/other.yml"
				case "head":
					m["head_sha"] = "invalid"
				case "run_id":
					m["id"] = 0
				case "attempt":
					m["run_attempt"] = 0
				}
			}
			runReads := map[int64]int{}
			listReads := 0
			permissions := map[string]string{"actions": "read"}
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("noncanonical API boundary")
				}
				deadline, ok := r.Context().Deadline()
				if !ok || time.Until(deadline) > 30*time.Second {
					t.Fatal("unbounded request")
				}
				status := http.StatusOK
				header := make(http.Header)
				var value any
				switch r.URL.Path {
				case "/app/installations/3":
					if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("unexpected resolver request")
					}
					value = map[string]any{"id": 3, "app_id": 1, "target_id": 2, "target_type": "Organization", "suspended_at": nil, "account": map[string]any{"id": 2, "login": "Example", "type": "Organization"}}
				case "/app/installations/3/access_tokens":
					if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("unexpected resolver grant")
					}
					var req struct {
						RepositoryIDs []int64           `json:"repository_ids"`
						Permissions   map[string]string `json:"permissions"`
					}
					if json.NewDecoder(r.Body).Decode(&req) != nil || !reflect.DeepEqual(req.RepositoryIDs, []int64{target.RepositoryID}) || !reflect.DeepEqual(req.Permissions, permissions) {
						t.Fatal("bad installation scope")
					}
					id := target.RepositoryID
					if tc.name == "wrong_returned_scope" {
						id++
					}
					status = http.StatusCreated
					value = map[string]any{"token": "synthetic-token", "expires_at": time.Now().Add(time.Minute), "repository_selection": "selected", "repositories": []any{map[string]any{"id": id}}, "permissions": permissions}
				case "/repos/Example/repo/actions/workflows/20/runs":
					listReads++
					q := r.URL.Query()
					if q.Get("branch") != "release/one" || (q.Get("event") != "push" && q.Get("event") != "workflow_dispatch") || (q.Get("status") != "queued" && q.Get("status") != "in_progress") || q.Get("per_page") != "20" || len(q) != 4 {
						t.Fatalf("unexpected query %s", r.URL.RawQuery)
					}
					rows := []any{}
					if q.Get("event") == target.Event && q.Get("status") == "in_progress" && tc.name != "empty" {
						m := run(target.RunID)
						mutateRun(m)
						rows = append(rows, m)
						if tc.name == "multiple_runs" || tc.name == "later_partial_jobs" || tc.name == "later_rate_limit" {
							rows = append(rows, run(31))
						}
						if tc.name == "duplicate_run" {
							rows = append(rows, m)
						}
					}
					total := any(len(rows))
					switch tc.name {
					case "partial_runs":
						total = len(rows) + 1
					case "run_count_limit":
						total = 21
					case "run_count_null":
						total = nil
					case "pagination_runs":
						header.Set("Link", "<https://api.github.com/next>; rel=\"next\"")
					case "rate_limit":
						status = http.StatusTooManyRequests
					case "rate_limit_403":
						status = http.StatusForbidden
						header.Set("X-RateLimit-Remaining", "0")
					case "server_error":
						status = http.StatusServiceUnavailable
					case "redirect":
						status = http.StatusFound
						header.Set("Location", "https://untrusted.invalid/")
					case "cancel":
						cancel()
					}
					value = map[string]any{"total_count": total, "workflow_runs": rows}
				case "/repos/Example/repo/actions/runs/30", "/repos/Example/repo/actions/runs/31":
					id := int64(30)
					if strings.HasSuffix(r.URL.Path, "/31") {
						id = 31
					}
					runReads[id]++
					m := run(id)
					if runReads[id] >= 2 {
						if tc.name == "changed_attempt" {
							m["run_attempt"] = 3
						}
						if tc.name == "canceled_during_read" {
							m["status"], m["conclusion"] = "completed", "cancelled"
						}
					}
					value = m
				case "/repos/Example/repo/actions/runs/30/attempts/2/jobs", "/repos/Example/repo/actions/runs/31/attempts/2/jobs":
					id, jid := int64(30), int64(40)
					if strings.Contains(r.URL.Path, "/31/") {
						id, jid = 31, 42
					}
					if r.URL.RawQuery != "per_page=100" {
						t.Fatal("not exact attempt")
					}
					j := job(id, jid)
					switch tc.name {
					case "label_case":
						j["labels"] = []string{"X64", "LINUX", "Self-Hosted"}
					case "labels":
						j["labels"] = []string{"ubuntu-latest"}
					case "labels_duplicate":
						j["labels"] = []string{"self-hosted", "SELF-HOSTED", "linux"}
					case "partial_assignment":
						j["runner_id"] = 99
					case "assigned":
						j["runner_id"], j["runner_group_id"], j["runner_name"], j["runner_group_name"] = 99, 12, "runner", "group"
					case "completed_job":
						j["status"], j["conclusion"] = "completed", "cancelled"
					case "waiting_job":
						j["status"] = "waiting"
					case "unknown_job_state":
						j["status"] = "unknown"
					case "job_attempt":
						j["run_attempt"] = 3
					case "job_branch":
						j["head_branch"] = "other"
					case "job_head":
						j["head_sha"] = strings.Repeat("b", 40)
					case "job_run":
						j["run_id"] = 99
					case "assignment_missing":
						delete(j, "runner_id")
					}
					jobs := []any{j}
					switch tc.name {
					case "no_jobs":
						jobs = []any{}
					case "multiple":
						jobs = append(jobs, job(id, 41))
					case "other_job":
						k := job(id, 41)
						k["labels"] = []string{"ubuntu-latest"}
						jobs = append(jobs, k)
					case "duplicate_job":
						jobs = append(jobs, j)
					}
					total := len(jobs)
					if tc.name == "partial_jobs" || (tc.name == "later_partial_jobs" && id == 31) {
						total++
					}
					if tc.name == "pagination_jobs" {
						header.Set("Link", "<https://api.github.com/next>; rel=\"next\"")
					}
					if tc.name == "later_rate_limit" && id == 31 {
						status = http.StatusTooManyRequests
					}
					value = map[string]any{"total_count": total, "jobs": jobs}
				default:
					t.Fatalf("unexpected remote request %s %s", r.Method, r.URL.Path)
				}
				if strings.HasPrefix(r.URL.Path, "/repos/") && (r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer synthetic-token" || r.Body != nil) {
					t.Fatal("not a scoped read-only GET")
				}
				raw, _ := json.Marshal(value)
				if tc.name == "trailing" && strings.Contains(r.URL.Path, "/workflows/") {
					raw = append(raw, []byte(" {}")...)
				}
				return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(binding, "Example", []int64{target.RepositoryID}, permissions, func(context.Context) (string, error) { return "synthetic-jwt", nil }, transport)
			if err != nil {
				t.Fatal(err)
			}
			discovery, err := NewQueuedDemandDiscovery(binding, scope, resolve, transport)
			if err != nil {
				t.Fatal(err)
			}
			// The constructor owns the profile; caller mutation cannot retarget discovery.
			scope.Labels[0] = "mutated"
			got, err := discovery.Discover(ctx)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want=%v", err, tc.want)
			}
			if tc.want != nil {
				if !reflect.DeepEqual(got, QueuedJobObservation{}) {
					t.Fatal("partial observation returned")
				}
				return
			}
			if got.Target.RunID != 30 || got.Target.Attempt != 2 || got.Target.JobID != 40 || got.Target.Event != target.Event || got.Target.HeadSHA != target.HeadSHA || got.ObservedAt.IsZero() || !reflect.DeepEqual(got.Target.Labels, []string{"linux", "self-hosted", "x64"}) {
				t.Fatalf("wrong observation %#v", got)
			}
			if listReads != 4 || runReads[30] < 2 {
				t.Fatalf("incomplete run observations lists=%d run=%v", listReads, runReads)
			}
		})
	}
}

func TestQueuedDemandDiscoveryRefusesInvalidTrustedScope(t *testing.T) {
	target := queuedTarget()
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
		t.Fatal("invalid scope resolved credentials")
		return InstallationCredential{}, nil
	}
	transport := attemptJobTestTransport(func(*http.Request) (*http.Response, error) { t.Fatal("invalid scope performed I/O"); return nil, nil })
	for _, tweak := range []func(*QueuedDemandScope){
		func(s *QueuedDemandScope) { s.RepositoryID = 0 },
		func(s *QueuedDemandScope) { s.Repository = "https://example.invalid/foo" },
		func(s *QueuedDemandScope) { s.Workflow.WorkflowID = 0 },
		func(s *QueuedDemandScope) { s.Workflow.Path = "../bad.yml" },
		func(s *QueuedDemandScope) { s.Workflow.Ref = "refs/tags/v1" },
		func(s *QueuedDemandScope) { s.Labels = []string{"linux"} },
		func(s *QueuedDemandScope) { s.Labels = []string{"self-hosted", "SELF-HOSTED"} },
	} {
		s := QueuedDemandScope{Repository: target.Repository, RepositoryID: target.RepositoryID, Workflow: ManagedRunnerWorkflow{WorkflowID: target.WorkflowID, Path: target.WorkflowPath, Ref: target.Ref}, Labels: target.Labels}
		tweak(&s)
		if _, err := NewQueuedDemandDiscovery(binding, s, resolve, transport); err == nil {
			t.Fatal("invalid scope accepted")
		}
	}
}
