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

// A single transport contract exercises the exported observer and real
// installation resolver, not separate mocked identity and state predicates.
func TestManagedAttemptJobObserver(t *testing.T) {
	for _, mode := range []string{
		"success_active_run", "success_failed_run", "failure", "cancelled", "dispatch", "running", "queued", "unassigned_cancelled", "label_case", "branch_null", "attempt_omitted",
		"wrong_repo", "wrong_head_repo", "wrong_owner", "wrong_repo_name", "public", "fork", "missing_private", "null_fork", "wrong_event", "wrong_workflow", "wrong_path", "wrong_ref", "wrong_sha", "wrong_run", "wrong_attempt", "unknown_run_state", "bad_run_conclusion",
		"missing_job", "wrong_job_run", "wrong_job_attempt", "wrong_job_ref", "wrong_job_sha", "unknown_job_state", "bad_job_conclusion", "active_job_completed_run", "completed_job_queued_run",
		"wrong_runner", "wrong_runner_name", "wrong_group", "wrong_group_name", "missing_runner", "missing_group_name", "missing_branch", "partial_assignment", "unassigned_success", "unassigned_running", "sibling_runner_id", "sibling_runner_name", "sibling_missing_runner", "sibling_partial_assignment", "sibling_negative_runner", "sibling_name_case", "duplicate_job", "duplicate_labels", "registration_labels",
		"bad_count", "pagination", "trailing", "duplicate_member", "oversize", "redirect", "cancel", "expired", "unscoped", "wrong_binding", "wrong_scope", "no_actions",
	} {
		t.Run(mode, func(t *testing.T) {
			binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			target := ManagedAttemptJobTarget{QueuedJobTarget: queuedTarget(), RunnerID: 50, RunnerName: "owned-ephemeral", RunnerGroupID: 60, RunnerGroupName: "private-dogfood"}
			if mode == "dispatch" {
				target.Event = "workflow_dispatch"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo := func() map[string]any {
				return map[string]any{"id": 10, "full_name": target.Repository, "private": true, "fork": false, "owner": map[string]any{"id": 2}}
			}
			run := map[string]any{"id": 30, "run_attempt": 2, "repository": repo(), "head_repository": repo(), "workflow_id": 20, "event": target.Event, "path": target.WorkflowPath + "@" + target.Ref, "head_branch": "release/one", "head_sha": target.HeadSHA, "status": "in_progress", "conclusion": nil}
			job := map[string]any{"id": 40, "run_id": 30, "run_attempt": 2, "head_branch": "release/one", "head_sha": target.HeadSHA, "status": "completed", "conclusion": "success", "runner_id": 50, "runner_name": target.RunnerName, "runner_group_id": 60, "runner_group_name": target.RunnerGroupName, "labels": append([]string(nil), target.Labels...)}
			sibling := map[string]any{"id": 41, "run_id": 30, "status": "completed", "conclusion": "failure", "runner_id": 99, "runner_name": "other-runner"}
			unassign := func() {
				job["runner_id"], job["runner_group_id"], job["runner_name"], job["runner_group_name"] = nil, nil, nil, nil
			}
			switch mode {
			case "success_failed_run":
				run["status"], run["conclusion"] = "completed", "failure"
			case "failure":
				job["conclusion"] = "failure"
			case "cancelled":
				job["conclusion"] = "cancelled"
			case "queued":
				job["status"], job["conclusion"] = "queued", nil
				unassign()
			case "running":
				job["status"], job["conclusion"] = "in_progress", nil
			case "unassigned_cancelled":
				job["conclusion"] = "cancelled"
				unassign()
			case "label_case":
				job["labels"] = []string{"LINUX", "x64", "SELF-HOSTED"}
			case "branch_null":
				job["head_branch"] = nil
			case "attempt_omitted":
				delete(job, "run_attempt")
			case "wrong_repo":
				run["repository"].(map[string]any)["id"] = 11
			case "wrong_head_repo":
				run["head_repository"].(map[string]any)["id"] = 11
			case "wrong_owner":
				run["head_repository"].(map[string]any)["owner"] = map[string]any{"id": 9}
			case "wrong_repo_name":
				run["repository"].(map[string]any)["full_name"] = "Example/other"
			case "public":
				run["repository"].(map[string]any)["private"] = false
			case "fork":
				run["head_repository"].(map[string]any)["fork"] = true
			case "missing_private":
				delete(run["repository"].(map[string]any), "private")
			case "null_fork":
				run["head_repository"].(map[string]any)["fork"] = nil
			case "wrong_event":
				run["event"] = "pull_request_target"
			case "wrong_workflow":
				run["workflow_id"] = 21
			case "wrong_path":
				run["path"] = ".github/workflows/other.yml"
			case "wrong_ref":
				run["head_branch"] = "main"
			case "wrong_sha":
				run["head_sha"] = strings.Repeat("b", 40)
			case "wrong_run":
				run["id"] = 31
			case "wrong_attempt":
				run["run_attempt"] = 3
			case "unknown_run_state":
				run["status"] = "unknown"
			case "bad_run_conclusion":
				run["conclusion"] = "success"
			case "wrong_job_run":
				job["run_id"] = 31
			case "wrong_job_attempt":
				job["run_attempt"] = 3
			case "wrong_job_ref":
				job["head_branch"] = "main"
			case "wrong_job_sha":
				job["head_sha"] = strings.Repeat("b", 40)
			case "unknown_job_state":
				job["status"] = "unknown"
			case "bad_job_conclusion":
				job["conclusion"] = nil
			case "active_job_completed_run":
				run["status"], run["conclusion"] = "completed", "success"
				job["status"], job["conclusion"] = "in_progress", nil
			case "completed_job_queued_run":
				run["status"] = "queued"
			case "wrong_runner":
				job["runner_id"] = 51
			case "wrong_runner_name":
				job["runner_name"] = "other"
			case "wrong_group":
				job["runner_group_id"] = 61
			case "wrong_group_name":
				job["runner_group_name"] = "other"
			case "missing_runner":
				delete(job, "runner_id")
			case "missing_group_name":
				delete(job, "runner_group_name")
			case "missing_branch":
				delete(job, "head_branch")
			case "partial_assignment":
				job["runner_id"] = nil
			case "unassigned_success":
				unassign()
			case "unassigned_running":
				unassign()
				job["status"], job["conclusion"] = "in_progress", nil
			case "sibling_runner_id":
				sibling["runner_id"] = 50
			case "sibling_runner_name":
				sibling["runner_name"] = target.RunnerName
			case "sibling_missing_runner":
				delete(sibling, "runner_id")
			case "sibling_partial_assignment":
				sibling["runner_id"] = nil
			case "sibling_negative_runner":
				sibling["runner_id"] = -1
			case "sibling_name_case":
				sibling["runner_name"] = strings.ToUpper(target.RunnerName)
			case "duplicate_labels":
				job["labels"] = []string{"linux", "LINUX", "X64"}
			case "registration_labels":
				job["labels"] = append(append([]string{}, target.Labels...), target.RunnerName)
			}
			scope := target.RepositoryID
			if mode == "wrong_scope" {
				scope++
			}
			perms := map[string]string{"actions": "read"}
			if mode == "no_actions" {
				perms = map[string]string{"metadata": "read"}
			}
			calls := 0
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "api.github.com" || r.URL.Scheme != "https" || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("noncanonical transport")
				}
				deadline, ok := r.Context().Deadline()
				if !ok || time.Until(deadline) > 30*time.Second {
					t.Fatal("unbounded transport")
				}
				var value any
				status := http.StatusOK
				header := make(http.Header)
				switch r.URL.Path {
				case "/app/installations/3":
					if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("invalid installation read")
					}
					value = map[string]any{"id": 3, "app_id": 1, "target_id": 2, "target_type": "Organization", "suspended_at": nil, "account": map[string]any{"id": 2, "login": "Example", "type": "Organization"}}
				case "/app/installations/3/access_tokens":
					if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("invalid token exchange")
					}
					expiry := time.Now().Add(time.Minute)
					if mode == "expired" {
						expiry = time.Now().Add(-time.Second)
					}
					status = http.StatusCreated
					value = map[string]any{"token": "synthetic-token", "expires_at": expiry, "repository_selection": "selected", "repositories": []any{map[string]any{"id": scope}}, "permissions": perms}
				case "/repos/Example/repo/actions/runs/30/attempts/2":
					calls++
					if r.Method != http.MethodGet || r.Body != nil || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer synthetic-token" {
						t.Fatal("invalid exact attempt read")
					}
					value = run
				case "/repos/Example/repo/actions/runs/30/attempts/2/jobs":
					calls++
					if r.Method != http.MethodGet || r.Body != nil || r.URL.RawQuery != "per_page=100" || r.Header.Get("Authorization") != "Bearer synthetic-token" {
						t.Fatal("invalid job read")
					}
					jobs := []any{job, sibling}
					if mode == "missing_job" {
						jobs = []any{sibling}
					}
					if mode == "duplicate_job" {
						jobs = append(jobs, job)
					}
					count := len(jobs)
					if mode == "bad_count" {
						count++
					}
					value = map[string]any{"total_count": count, "jobs": jobs}
					if mode == "pagination" {
						header.Set("Link", "<https://other.invalid/>; rel=next")
					}
					if mode == "redirect" {
						status = http.StatusTemporaryRedirect
						header.Set("Location", "https://other.invalid/")
					}
					if mode == "cancel" {
						cancel()
					}
				default:
					t.Fatal("unexpected request, including latest attempt or mutation", r.URL.Path)
				}
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				if calls == 2 {
					switch mode {
					case "trailing":
						data = append(data, []byte("{}")...)
					case "duplicate_member":
						data = append([]byte(`{"TOTAL_COUNT":1,`), data[1:]...)
					case "oversize":
						data = append(data, []byte(strings.Repeat(" ", maxApprovedDispatchResponseBytes))...)
					}
				}
				return &http.Response{StatusCode: status, Header: header, ContentLength: -1, Body: io.NopCloser(strings.NewReader(string(data))), Request: r}, nil
			})
			resolve, err := NewApprovedInstallationResolver(binding, "Example", []int64{scope}, perms, func(context.Context) (string, error) { return "synthetic-jwt", nil }, transport)
			if err != nil {
				t.Fatal(err)
			}
			original := resolve
			if mode == "unscoped" {
				resolve = func(context.Context, InstallationBinding) (InstallationCredential, error) {
					return NewInstallationCredential(binding, "Example", "synthetic-token", time.Now().Add(time.Minute))
				}
			}
			if mode == "wrong_binding" {
				resolve = func(ctx context.Context, b InstallationBinding) (InstallationCredential, error) {
					c, err := original(ctx, b)
					c.binding.Generation++
					return c, err
				}
			}
			observer, err := NewManagedAttemptJobObserver(binding, target, resolve, transport)
			if err != nil {
				t.Fatal(err)
			}
			// Mutating supplied labels must not mutate the observer's authority.
			target.Labels[0] = "mutated"
			got, err := observer.Observe(ctx)
			switch mode {
			case "success_active_run", "success_failed_run", "dispatch", "label_case", "branch_null", "attempt_omitted":
				if err != nil || !got.Assigned || !got.Terminal || !got.VerifiedSuccess || calls != 2 {
					t.Fatalf("exact terminal success not observed: %+v %v", got, err)
				}
			case "failure", "cancelled":
				if err != nil || !got.Assigned || !got.Terminal || got.VerifiedSuccess || calls != 2 {
					t.Fatalf("exact non-success not observed: %+v %v", got, err)
				}
			case "running", "queued", "unassigned_cancelled":
				if err != nil || got.Terminal || got.VerifiedSuccess || got.Assigned != (mode == "running") || calls != 2 {
					t.Fatalf("held state misclassified: %+v %v", got, err)
				}
			default:
				if !errors.Is(err, ErrRunnerObservationRefused) || got != (AttemptJobObservation{}) {
					t.Fatalf("unverified evidence admitted: %+v %v", got, err)
				}
				switch mode {
				case "expired", "unscoped", "wrong_binding", "wrong_scope", "no_actions":
					if calls != 0 {
						t.Fatal("unverified scope reached observation")
					}
				}
			}
			if calls > 2 {
				t.Fatal("unbounded observation")
			}
		})
	}
}

func TestManagedAttemptJobObserverRefusesInvalidTarget(t *testing.T) {
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
		t.Fatal("invalid target resolved authority")
		return InstallationCredential{}, nil
	}
	transport := attemptJobTestTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid target reached network")
		return nil, nil
	})
	for _, change := range []func(*ManagedAttemptJobTarget){
		func(x *ManagedAttemptJobTarget) { x.Event = "pull_request_target" },
		func(x *ManagedAttemptJobTarget) { x.Attempt = 0 },
		func(x *ManagedAttemptJobTarget) { x.RunnerID = 0 },
		func(x *ManagedAttemptJobTarget) { x.RunnerGroupID = 0 },
		func(x *ManagedAttemptJobTarget) { x.RunnerName = " " },
		func(x *ManagedAttemptJobTarget) { x.RunnerGroupName = " padded " },
	} {
		target := ManagedAttemptJobTarget{QueuedJobTarget: queuedTarget(), RunnerID: 50, RunnerName: "owned-ephemeral", RunnerGroupID: 60, RunnerGroupName: "private-dogfood"}
		change(&target)
		if _, err := NewManagedAttemptJobObserver(binding, target, resolve, transport); err != ErrRunnerObservationRefused {
			t.Fatal("invalid target admitted")
		}
	}
	for _, o := range []*ManagedAttemptJobObserver{nil, {}} {
		if _, err := o.Observe(t.Context()); err != ErrRunnerObservationRefused {
			t.Fatal("invalid observer admitted")
		}
	}
}
