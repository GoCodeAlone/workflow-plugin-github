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

func TestHistoricalAttemptJobObserver(t *testing.T) {
	for _, tc := range []struct {
		name               string
		want               error
		terminal, assigned bool
	}{
		{"terminal_unassigned", nil, true, false}, {"terminal_run_cancelled", nil, true, false}, {"terminal_zero", nil, true, false}, {"terminal_skipped", nil, true, false},
		{"queued", nil, false, false}, {"waiting", nil, false, false}, {"assigned_other", nil, true, true},
		{"assigned_running", nil, false, true}, {"assigned_queued", nil, false, true}, {"failed_run", nil, true, true},
		{"dispatch", nil, true, false}, {"nullable_branch", nil, true, false}, {"omitted_attempt", nil, true, false},
		{"label_case", nil, true, false}, {"sibling_other", nil, true, false},
		{"missing_job", ErrRunnerObservationRefused, false, false}, {"duplicate_job", ErrRunnerObservationRefused, false, false}, {"sibling_wrong_attempt", ErrRunnerObservationRefused, false, false},
		{"wrong_repo", ErrRunnerObservationRefused, false, false}, {"wrong_head_repo", ErrRunnerObservationRefused, false, false},
		{"wrong_owner", ErrRunnerObservationRefused, false, false}, {"public", ErrRunnerObservationRefused, false, false},
		{"fork", ErrRunnerObservationRefused, false, false}, {"missing_private", ErrRunnerObservationRefused, false, false},
		{"wrong_workflow", ErrRunnerObservationRefused, false, false}, {"wrong_event", ErrRunnerObservationRefused, false, false},
		{"wrong_path", ErrRunnerObservationRefused, false, false}, {"wrong_ref", ErrRunnerObservationRefused, false, false},
		{"wrong_sha", ErrRunnerObservationRefused, false, false}, {"wrong_run", ErrRunnerObservationRefused, false, false},
		{"wrong_attempt", ErrRunnerObservationRefused, false, false}, {"changed_attempt", ErrRunnerObservationRefused, false, false},
		{"changed_run_state", ErrRunnerObservationRefused, false, false}, {"unknown_run_state", ErrRunnerObservationRefused, false, false},
		{"wrong_job_run", ErrRunnerObservationRefused, false, false}, {"wrong_job_attempt", ErrRunnerObservationRefused, false, false},
		{"wrong_job_sha", ErrRunnerObservationRefused, false, false}, {"wrong_job_ref", ErrRunnerObservationRefused, false, false},
		{"wrong_labels", ErrRunnerObservationRefused, false, false}, {"duplicate_labels", ErrRunnerObservationRefused, false, false},
		{"unknown_job_state", ErrRunnerObservationRefused, false, false}, {"inconsistent_run", ErrRunnerObservationRefused, false, false},
		{"partial_id", ErrRunnerObservationRefused, false, false}, {"partial_name", ErrRunnerObservationRefused, false, false},
		{"missing_assignment", ErrRunnerObservationRefused, false, false}, {"negative_id", ErrRunnerObservationRefused, false, false},
		{"invalid_name", ErrRunnerObservationRefused, false, false}, {"unassigned_success", ErrRunnerObservationRefused, false, false},
		{"unassigned_running", ErrRunnerObservationRefused, false, false},
		{"pagination", ErrQueuedDemandIncomplete, false, false}, {"partial", ErrQueuedDemandIncomplete, false, false},
		{"late_error", ErrQueuedDemandUnavailable, false, false}, {"rate_limit", ErrQueuedDemandRateLimited, false, false},
		{"transport_error", ErrQueuedDemandUnavailable, false, false}, {"wrong_scope", ErrQueuedDemandUnavailable, false, false},
		{"cancel", context.Canceled, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := queuedTarget()
			if tc.name == "dispatch" {
				target.Event = "workflow_dispatch"
			}
			binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo := func() map[string]any {
				return map[string]any{"id": target.RepositoryID, "full_name": target.Repository, "private": true, "fork": false, "owner": map[string]any{"id": binding.AccountID}}
			}
			run := map[string]any{"id": target.RunID, "repository": repo(), "head_repository": repo(), "workflow_id": target.WorkflowID, "event": target.Event, "run_attempt": target.Attempt, "path": target.WorkflowPath + "@" + target.Ref, "head_branch": "release/one", "head_sha": target.HeadSHA, "status": "in_progress", "conclusion": nil}
			job := map[string]any{"id": target.JobID, "run_id": target.RunID, "run_attempt": target.Attempt, "head_sha": target.HeadSHA, "head_branch": "release/one", "status": "completed", "conclusion": "cancelled", "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": append([]string(nil), target.Labels...)}
			assign := func() {
				job["runner_id"], job["runner_group_id"], job["runner_name"], job["runner_group_name"] = 77, 88, "other-ephemeral", "other-group"
			}
			switch tc.name {
			case "terminal_run_cancelled":
				run["status"], run["conclusion"] = "completed", "cancelled"
			case "terminal_zero":
				job["runner_id"], job["runner_group_id"], job["runner_name"], job["runner_group_name"] = 0, 0, "", ""
			case "terminal_skipped":
				job["conclusion"] = "skipped"
			case "queued":
				job["status"], job["conclusion"] = "queued", nil
			case "waiting":
				job["status"], job["conclusion"] = "waiting", nil
			case "assigned_other":
				assign()
				job["conclusion"] = "success"
			case "assigned_running":
				assign()
				job["status"], job["conclusion"] = "in_progress", nil
			case "assigned_queued":
				assign()
				job["status"], job["conclusion"] = "queued", nil
			case "failed_run":
				assign()
				job["conclusion"] = "success"
				run["status"], run["conclusion"] = "completed", "failure"
			case "nullable_branch":
				job["head_branch"] = nil
			case "omitted_attempt":
				delete(job, "run_attempt")
			case "label_case":
				job["labels"] = []string{"X64", "LINUX", "Self-Hosted"}
			case "wrong_repo":
				run["repository"].(map[string]any)["id"] = 11
			case "wrong_head_repo":
				run["head_repository"].(map[string]any)["id"] = 11
			case "wrong_owner":
				run["head_repository"].(map[string]any)["owner"] = map[string]any{"id": 4}
			case "public":
				run["repository"].(map[string]any)["private"] = false
			case "fork":
				run["head_repository"].(map[string]any)["fork"] = true
			case "missing_private":
				delete(run["repository"].(map[string]any), "private")
			case "wrong_workflow":
				run["workflow_id"] = 21
			case "wrong_event":
				run["event"] = "pull_request_target"
			case "wrong_path":
				run["path"] = ".github/workflows/other.yml"
			case "wrong_ref":
				run["head_branch"] = "other"
			case "wrong_sha":
				run["head_sha"] = strings.Repeat("b", 40)
			case "wrong_run":
				run["id"] = 31
			case "wrong_attempt":
				run["run_attempt"] = 3
			case "unknown_run_state":
				run["status"] = "unknown"
			case "wrong_job_run":
				job["run_id"] = 31
			case "wrong_job_attempt":
				job["run_attempt"] = 3
			case "wrong_job_sha":
				job["head_sha"] = strings.Repeat("b", 40)
			case "wrong_job_ref":
				job["head_branch"] = "other"
			case "wrong_labels":
				job["labels"] = []string{"self-hosted", "linux", "extra"}
			case "duplicate_labels":
				job["labels"] = []string{"self-hosted", "SELF-HOSTED", "linux"}
			case "unknown_job_state":
				job["status"] = "unknown"
			case "inconsistent_run":
				run["status"], run["conclusion"] = "completed", "cancelled"
				job["status"], job["conclusion"] = "queued", nil
			case "partial_id":
				job["runner_id"] = 77
			case "partial_name":
				assign()
				job["runner_group_name"] = ""
			case "missing_assignment":
				delete(job, "runner_group_id")
			case "negative_id":
				assign()
				job["runner_id"] = -1
			case "invalid_name":
				assign()
				job["runner_name"] = " bad\n"
			case "unassigned_success":
				job["conclusion"] = "success"
			case "unassigned_running":
				job["status"], job["conclusion"] = "in_progress", nil
			}
			permissions := map[string]string{"actions": "read"}
			runReads, jobReads := 0, 0
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("noncanonical API request")
				}
				if dl, ok := r.Context().Deadline(); !ok || time.Until(dl) > 30*time.Second {
					t.Fatal("unbounded request")
				}
				status := http.StatusOK
				header := make(http.Header)
				var value any
				switch r.URL.Path {
				case "/app/installations/3":
					if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("noncanonical install request")
					}
					value = map[string]any{"id": 3, "app_id": 1, "target_id": 2, "target_type": "Organization", "suspended_at": nil, "account": map[string]any{"id": 2, "login": "Example", "type": "Organization"}}
				case "/app/installations/3/access_tokens":
					if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("noncanonical scoped token request")
					}
					var grant struct {
						RepositoryIDs []int64           `json:"repository_ids"`
						Permissions   map[string]string `json:"permissions"`
					}
					if json.NewDecoder(r.Body).Decode(&grant) != nil || !reflect.DeepEqual(grant.RepositoryIDs, []int64{target.RepositoryID}) || !reflect.DeepEqual(grant.Permissions, permissions) {
						t.Fatal("bad scope")
					}
					id := target.RepositoryID
					if tc.name == "wrong_scope" {
						id++
					}
					status = http.StatusCreated
					value = map[string]any{"token": "synthetic-token", "expires_at": time.Now().Add(time.Minute), "repository_selection": "selected", "repositories": []any{map[string]any{"id": id}}, "permissions": permissions}
				case "/repos/Example/repo/actions/runs/30/attempts/2":
					runReads++
					if r.URL.RawQuery != "" {
						t.Fatal("unexpected query")
					}
					if runReads == 2 {
						switch tc.name {
						case "changed_attempt":
							run["run_attempt"] = 3
						case "changed_run_state":
							run["status"], run["conclusion"] = "completed", "cancelled"
						case "late_error":
							status = http.StatusServiceUnavailable
						}
					}
					value = run
				case "/repos/Example/repo/actions/runs/30/attempts/2/jobs":
					jobReads++
					if r.URL.RawQuery != "per_page=100" {
						t.Fatal("unexpected job query")
					}
					rows := []any{job}
					switch tc.name {
					case "missing_job":
						rows = []any{}
					case "duplicate_job":
						rows = append(rows, job)
					case "sibling_wrong_attempt":
						rows = append(rows, map[string]any{"id": 41, "run_id": 30, "run_attempt": 3})
					case "sibling_other":
						rows = append(rows, map[string]any{"id": 41, "run_id": 30, "run_attempt": 2})
					case "pagination":
						header.Set("Link", "<https://api.github.com/next>; rel=\"next\"")
					case "rate_limit":
						status = http.StatusTooManyRequests
					case "transport_error":
						return nil, errors.New("synthetic transport details must not leak")
					case "cancel":
						cancel()
					}
					n := len(rows)
					if tc.name == "partial" {
						n++
					}
					value = map[string]any{"total_count": n, "jobs": rows}
				default:
					t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				if strings.HasPrefix(r.URL.Path, "/repos/") && (r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer synthetic-token" || r.Body != nil) {
					t.Fatal("historical observer must use scoped reads only")
				}
				body, _ := json.Marshal(value)
				return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(binding, "Example", []int64{target.RepositoryID}, permissions, func(context.Context) (string, error) { return "synthetic-jwt", nil }, transport)
			if err != nil {
				t.Fatal(err)
			}
			observer, err := NewHistoricalAttemptJobObserver(binding, target, resolve, transport)
			if err != nil {
				t.Fatal(err)
			}
			originalLabels := append([]string(nil), target.Labels...)
			target.Labels[0] = "mutated"
			observed, err := observer.Observe(ctx)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want %v", err, tc.want)
			}
			if tc.want != nil {
				if !reflect.DeepEqual(observed, HistoricalAttemptJobObservation{}) {
					t.Fatal("nonzero refusal evidence")
				}
				return
			}
			if observed.Target.RunID != 30 || observed.Target.Attempt != 2 || observed.Target.JobID != 40 || !reflect.DeepEqual(observed.Target.Labels, originalLabels) || observed.Terminal != tc.terminal || (observed.Assignment != nil) != tc.assigned || observed.ObservedAt.IsZero() {
				t.Fatalf("wrong observation %#v", observed)
			}
			if observed.JobStatus != job["status"] || observed.RunStatus != run["status"] || observed.JobConclusion != stringField(job["conclusion"]) || observed.RunConclusion != stringField(run["conclusion"]) {
				t.Fatal("status was not actual external state")
			}
			if tc.assigned && (*observed.Assignment != (ObservedRunnerAssignment{RunnerID: 77, RunnerGroupID: 88, RunnerName: "other-ephemeral", RunnerGroupName: "other-group"})) {
				t.Fatalf("wrong assignment %#v", observed.Assignment)
			}
			if runReads != 2 || jobReads != 1 {
				t.Fatalf("history read count: run=%d jobs=%d", runReads, jobReads)
			}
		})
	}
}

func stringField(v any) string { s, _ := v.(string); return s }
