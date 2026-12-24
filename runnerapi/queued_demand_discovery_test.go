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
		{"compatible_subset", ErrQueuedDemandAmbiguous},
		{"compatible_single", nil}, {"compatible_extra", ErrQueuedDemandAmbiguous}, {"compatible_unique_name", ErrQueuedDemandAmbiguous},
		{"compatible_assigned", nil}, {"compatible_partial_subset", ErrQueuedDemandUncertain},
		{"compatible_waiting_job", ErrQueuedDemandUncertain}, {"compatible_inprogress_unassigned", ErrQueuedDemandUncertain},
		{"compatible_inprogress_assigned", nil}, {"compatible_completed_unassigned", nil},
		{"compatible_invalid_input", ErrQueuedDemandUncertain}, {"compatible_input_scope", ErrQueuedDemandUncertain},
		{"compatible_rate_limit", ErrQueuedDemandRateLimited}, {"compatible_cancel", context.Canceled},
		{"compatible_other_run", ErrQueuedDemandAmbiguous}, {"compatible_wrong_event", ErrQueuedDemandUncertain},
		{"compatible_wrong_branch", ErrQueuedDemandUncertain}, {"compatible_waiting_run", ErrQueuedDemandUncertain},
		{"compatible_pagination_runs", ErrQueuedDemandIncomplete}, {"compatible_pagination_jobs", ErrQueuedDemandIncomplete},
		{"compatible_only_subset", ErrQueuedDemandAbsent}, {"compatible_target_changed", ErrQueuedDemandUncertain},
		{"compatible_group_only", ErrQueuedDemandUncertain}, {"compatible_legacy_subset", nil},
		{"compatible_nonascii", ErrQueuedDemandUncertain}, {"compatible_control", ErrQueuedDemandUncertain},
		{"compatible_nonascii_waiting", ErrQueuedDemandUncertain}, {"compatible_nonascii_completed", nil},
		{"compatible_legacy_nonascii", nil},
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
			census := strings.HasPrefix(tc.name, "compatible_") && !strings.HasPrefix(tc.name, "compatible_legacy_")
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
					if census {
						if len(q) != 2 || q.Get("per_page") != "20" || (q.Get("status") != "queued" && q.Get("status") != "in_progress" && q.Get("status") != "requested" && q.Get("status") != "waiting" && q.Get("status") != "pending") {
							t.Fatalf("unexpected census query %s", r.URL.RawQuery)
						}
					} else if q.Get("branch") != "release/one" || (q.Get("event") != "push" && q.Get("event") != "workflow_dispatch") || (q.Get("status") != "queued" && q.Get("status") != "in_progress") || q.Get("per_page") != "20" || len(q) != 4 {
						t.Fatalf("unexpected query %s", r.URL.RawQuery)
					}
					rows := []any{}
					if (census || q.Get("event") == target.Event) && q.Get("status") == "in_progress" && tc.name != "empty" {
						m := run(target.RunID)
						mutateRun(m)
						if tc.name == "compatible_wrong_event" {
							m["event"] = "schedule"
						}
						if tc.name == "compatible_wrong_branch" {
							m["head_branch"] = "other"
						}
						rows = append(rows, m)
						if tc.name == "multiple_runs" || tc.name == "later_partial_jobs" || tc.name == "later_rate_limit" || tc.name == "compatible_other_run" {
							rows = append(rows, run(31))
						}
						if tc.name == "duplicate_run" {
							rows = append(rows, m)
						}
					}
					if tc.name == "compatible_waiting_run" && q.Get("status") == "waiting" {
						m := run(31)
						m["status"] = "waiting"
						rows = append(rows, m)
					}
					total := any(len(rows))
					switch tc.name {
					case "partial_runs":
						total = len(rows) + 1
					case "run_count_limit":
						total = 21
					case "run_count_null":
						total = nil
					case "pagination_runs", "compatible_pagination_runs":
						header.Set("Link", "<https://api.github.com/next>; rel=\"next\"")
					case "rate_limit", "compatible_rate_limit":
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
					case "compatible_nonascii", "compatible_control", "compatible_nonascii_waiting", "compatible_nonascii_completed", "compatible_legacy_nonascii", "compatible_subset", "compatible_legacy_subset", "compatible_extra", "compatible_unique_name", "compatible_assigned", "compatible_partial_subset", "compatible_group_only", "compatible_waiting_job", "compatible_inprogress_unassigned", "compatible_inprogress_assigned", "compatible_completed_unassigned":
						k := job(id, 41)
						k["labels"] = []string{"self-hosted"}
						if tc.name == "compatible_extra" {
							k["labels"] = []string{"wfc-ghp-stg"}
						}
						if tc.name == "compatible_unique_name" {
							compiled, err := CompileManagedQueuedWorkflowInput(compatibleDiscoveryInput(t, target))
							if err != nil {
								t.Fatal(err)
							}
							k["labels"] = []string{compiled.Spec.RunnerName}
						}
						if tc.name == "compatible_assigned" || tc.name == "compatible_inprogress_assigned" {
							k["runner_id"], k["runner_group_id"], k["runner_name"], k["runner_group_name"] = 99, 12, "runner", "group"
						}
						if tc.name == "compatible_partial_subset" {
							k["runner_id"] = 99
						}
						if tc.name == "compatible_group_only" {
							k["labels"] = []string{}
						}
						switch tc.name {
						case "compatible_nonascii", "compatible_legacy_nonascii":
							k["labels"] = []string{"ſelf-hosted"}
						case "compatible_control":
							k["labels"] = []string{"unrelated", "self\x1f-hosted"}
						case "compatible_nonascii_waiting":
							k["labels"], k["status"] = []string{"ſelf-hosted"}, "waiting"
						case "compatible_nonascii_completed":
							k["labels"], k["status"], k["conclusion"] = []string{"ſelf-hosted"}, "completed", "cancelled"
						case "compatible_waiting_job":
							k["status"] = "waiting"
						case "compatible_inprogress_unassigned", "compatible_inprogress_assigned":
							k["status"] = "in_progress"
						case "compatible_completed_unassigned":
							k["status"], k["conclusion"] = "completed", "cancelled"
						}
						jobs = append(jobs, k)
					case "compatible_only_subset":
						j["labels"] = []string{"self-hosted"}
					case "compatible_target_changed":
						j["id"] = int64(43)
					case "compatible_other_run":
						if id == 31 {
							j["labels"] = []string{"self-hosted"}
						}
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
					if tc.name == "pagination_jobs" || tc.name == "compatible_pagination_jobs" {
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
			var raw []byte
			if census {
				raw = compatibleDiscoveryInput(t, target)
				if tc.name == "compatible_invalid_input" {
					raw = []byte("{}")
				}
				if tc.name == "compatible_input_scope" {
					raw = []byte(strings.Replace(string(raw), target.WorkflowPath, ".github/workflows/other.yml", 1))
				}
			}
			scope.Labels[0] = "mutated"
			var got QueuedJobObservation
			if tc.name == "compatible_cancel" {
				cancel()
			}
			if census {
				got, err = discovery.VerifySingleCompatible(ctx, raw)
			} else {
				got, err = discovery.Discover(ctx)
			}
			if (tc.name == "compatible_invalid_input" || tc.name == "compatible_input_scope" || tc.name == "compatible_cancel") && listReads != 0 {
				t.Fatal("invalid or canceled input accessed provider")
			}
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
			wantLists := 4
			if census {
				wantLists = 5
			}
			if listReads != wantLists || runReads[30] < 2 {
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

func compatibleDiscoveryInput(t *testing.T, target QueuedJobTarget) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"mode": "attach_to_queued", "environment": "stg", "os": "linux", "architecture": "amd64", "worker_id": "worker", "task_id": "task",
		"organization": "Example", "repository": target.Repository, "workflow": "20", "workflow_path": target.WorkflowPath, "event": target.Event, "ref": target.Ref,
		"expected_head_sha": target.HeadSHA, "expected_repository_id": target.RepositoryID, "expected_run_attempt": target.Attempt,
		"workflow_run_id": target.RunID, "workflow_job_id": target.JobID, "expected_runner_group_id": 50, "runner_group": "managed",
		"require_preflight": true, "required_job_labels": []string{"self-hosted", "linux", "X64"}, "timeout_seconds": 120,
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
