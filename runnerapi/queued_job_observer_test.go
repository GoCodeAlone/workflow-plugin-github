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

func queuedTarget() QueuedJobTarget {
	return QueuedJobTarget{Repository: "Example/repo", RepositoryID: 10, WorkflowID: 20, WorkflowPath: ".github/workflows/ci.yml", Event: "push", Ref: "refs/heads/release/one", HeadSHA: strings.Repeat("a", 40), RunID: 30, Attempt: 2, JobID: 40, Labels: []string{"self-hosted", "linux", "X64"}}
}

func TestQueuedJobObserverVerifiedInstallationAndDemand(t *testing.T) {
	for _, mode := range []string{
		"push", "dispatch", "zero_assignment", "label_case", "other_job", "path_at_ref", "job_attempt_absent", "job_branch_null",
		"scope_other_repo", "scope_no_actions", "wrong_returned_scope", "wrong_binding", "unscoped", "expired",
		"repository", "head_repository", "owner", "name", "public", "fork", "missing_private", "null_fork",
		"event", "workflow", "path", "ref", "sha", "run", "attempt", "latest_attempt", "latest_complete", "latest_ref",
		"run_complete", "run_waiting", "run_unknown", "run_conclusion",
		"job_missing", "job_run", "wrong_job", "job_attempt", "job_branch", "job_sha", "job_completed", "job_running", "job_waiting", "job_conclusion",
		"runner_assigned", "group_assigned", "runner_name", "group_name", "runner_missing", "group_missing", "runner_name_missing", "group_name_missing", "job_branch_missing", "runner_bad_type",
		"labels", "duplicate_labels", "duplicate_job", "bad_total", "null_total", "null_jobs", "too_many_jobs",
		"pagination", "redirect", "trailing", "duplicate_member", "oversize", "cancel",
	} {
		t.Run(mode, func(t *testing.T) {
			binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			target := queuedTarget()
			if mode == "dispatch" {
				target.Event = "workflow_dispatch"
				target.Attempt = 1
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			scopeID := target.RepositoryID
			if mode == "scope_other_repo" {
				scopeID++
			}
			permissions := map[string]string{"actions": "read"}
			if mode == "scope_no_actions" {
				permissions = map[string]string{"metadata": "read"}
			}
			observedCalls, credentialCalls, runReads := 0, 0, 0
			repo := func() map[string]any {
				return map[string]any{"id": target.RepositoryID, "full_name": target.Repository, "private": true, "fork": false, "owner": map[string]any{"id": binding.AccountID}}
			}
			run := map[string]any{"id": target.RunID, "repository": repo(), "head_repository": repo(), "workflow_id": target.WorkflowID, "event": target.Event, "run_attempt": target.Attempt, "path": target.WorkflowPath, "head_branch": "release/one", "head_sha": target.HeadSHA, "status": "in_progress", "conclusion": nil}
			job := map[string]any{"id": target.JobID, "run_id": target.RunID, "head_sha": target.HeadSHA, "head_branch": "release/one", "run_attempt": target.Attempt, "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": []string{"self-hosted", "linux", "X64"}}
			switch mode {
			case "zero_assignment":
				job["runner_id"], job["runner_group_id"] = 0, 0
			case "label_case":
				job["labels"] = []string{"X64", "LINUX", "Self-Hosted"}
			case "path_at_ref":
				run["path"] = target.WorkflowPath + "@" + target.Ref
			case "job_attempt_absent":
				delete(job, "run_attempt")
			case "job_branch_null":
				job["head_branch"] = nil
			case "repository":
				run["repository"].(map[string]any)["id"] = 11
			case "head_repository":
				run["head_repository"].(map[string]any)["id"] = 11
			case "owner":
				run["head_repository"].(map[string]any)["owner"] = map[string]any{"id": 4}
			case "name":
				run["repository"].(map[string]any)["full_name"] = "Example/different"
			case "public":
				run["repository"].(map[string]any)["private"] = false
			case "fork":
				run["head_repository"].(map[string]any)["fork"] = true
			case "missing_private":
				delete(run["repository"].(map[string]any), "private")
			case "null_fork":
				run["head_repository"].(map[string]any)["fork"] = nil
			case "event":
				run["event"] = "pull_request_target"
			case "workflow":
				run["workflow_id"] = 21
			case "path":
				run["path"] = ".github/workflows/other.yml"
			case "ref":
				run["head_branch"] = "different"
			case "sha":
				run["head_sha"] = strings.Repeat("b", 40)
			case "run":
				run["id"] = 31
			case "attempt":
				run["run_attempt"] = 3
			case "run_complete":
				run["status"], run["conclusion"] = "completed", "cancelled"
			case "run_waiting":
				run["status"] = "waiting"
			case "run_unknown":
				run["status"] = "unknown"
			case "run_conclusion":
				run["conclusion"] = "failure"
			case "job_run":
				job["run_id"] = 31
			case "wrong_job":
				job["id"] = 41
			case "job_attempt":
				job["run_attempt"] = 3
			case "job_branch":
				job["head_branch"] = "different"
			case "job_sha":
				job["head_sha"] = strings.Repeat("b", 40)
			case "job_completed":
				job["status"], job["conclusion"] = "completed", "cancelled"
			case "job_running":
				job["status"] = "in_progress"
			case "job_waiting":
				job["status"] = "waiting"
			case "job_conclusion":
				job["conclusion"] = "success"
			case "runner_assigned":
				job["runner_id"] = 99
			case "group_assigned":
				job["runner_group_id"] = 99
			case "runner_name":
				job["runner_name"] = "assigned"
			case "group_name":
				job["runner_group_name"] = "assigned"
			case "runner_missing":
				delete(job, "runner_id")
			case "group_missing":
				delete(job, "runner_group_id")
			case "runner_name_missing":
				delete(job, "runner_name")
			case "group_name_missing":
				delete(job, "runner_group_name")
			case "job_branch_missing":
				delete(job, "head_branch")
			case "runner_bad_type":
				job["runner_id"] = "0"
			case "labels":
				job["labels"] = []string{"linux", "X64"}
			case "duplicate_labels":
				job["labels"] = []string{"self-hosted", "SELF-HOSTED", "linux"}
			}
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("noncanonical API boundary")
				}
				deadline, ok := r.Context().Deadline()
				if !ok || time.Until(deadline) > 30*time.Second {
					t.Fatal("unbounded request")
				}
				status, header := http.StatusOK, make(http.Header)
				var value any
				switch r.URL.Path {
				case "/app/installations/3":
					credentialCalls++
					if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("resolver metadata request changed")
					}
					value = map[string]any{"id": 3, "app_id": 1, "target_id": 2, "target_type": "Organization", "suspended_at": nil, "account": map[string]any{"id": 2, "login": "Example", "type": "Organization"}}
				case "/app/installations/3/access_tokens":
					credentialCalls++
					if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Fatal("resolver grant request changed")
					}
					var request struct {
						RepositoryIDs []int64           `json:"repository_ids"`
						Permissions   map[string]string `json:"permissions"`
					}
					if json.NewDecoder(r.Body).Decode(&request) != nil || !reflect.DeepEqual(request.RepositoryIDs, []int64{scopeID}) || !reflect.DeepEqual(request.Permissions, permissions) {
						t.Fatal("scope requested incorrectly")
					}
					status = http.StatusCreated
					expires := time.Now().Add(time.Minute)
					if mode == "expired" {
						expires = time.Now().Add(-time.Second)
					}
					id := scopeID
					if mode == "wrong_returned_scope" {
						id++
					}
					value = map[string]any{"token": "synthetic-token", "expires_at": expires, "repository_selection": "selected", "repositories": []any{map[string]any{"id": id}}, "permissions": permissions}
				case "/repos/Example/repo/actions/runs/30":
					observedCalls++
					runReads++
					if r.Method != http.MethodGet || r.Body != nil || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer synthetic-token" {
						t.Fatal("queue observation must be read-only scoped GET")
					}
					if runReads == 2 {
						switch mode {
						case "latest_attempt":
							run["run_attempt"] = 3
						case "latest_complete":
							run["status"], run["conclusion"] = "completed", "cancelled"
						case "latest_ref":
							run["head_branch"] = "different"
						}
					}
					value = run
				case "/repos/Example/repo/actions/runs/30/attempts/1/jobs", "/repos/Example/repo/actions/runs/30/attempts/2/jobs":
					observedCalls++
					expected := "/repos/Example/repo/actions/runs/30/attempts/2/jobs"
					if mode == "dispatch" {
						expected = "/repos/Example/repo/actions/runs/30/attempts/1/jobs"
					}
					if r.URL.Path != expected || r.Method != http.MethodGet || r.Body != nil || r.URL.RawQuery != "per_page=100" || r.Header.Get("Authorization") != "Bearer synthetic-token" {
						t.Fatal("attempt demand request changed")
					}
					jobs := []any{job}
					switch mode {
					case "other_job":
						jobs = append(jobs, map[string]any{"id": 41, "run_id": 30, "status": "in_progress", "runner_id": 99})
					case "duplicate_job":
						jobs = append(jobs, job)
					case "job_missing":
						jobs = []any{}
					}
					list := map[string]any{"total_count": len(jobs), "jobs": jobs}
					switch mode {
					case "bad_total":
						list["total_count"] = len(jobs) + 1
					case "null_total":
						list["total_count"] = nil
					case "null_jobs":
						list["jobs"] = nil
					case "too_many_jobs":
						list["total_count"] = 101
					case "pagination":
						header.Set("Link", `<https://other.invalid/>; rel="next"`)
					case "redirect":
						status = http.StatusTemporaryRedirect
						header.Set("Location", "https://other.invalid/")
					case "cancel":
						cancel()
					}
					value = list
				default:
					t.Fatal("unexpected API request", r.URL.Path)
				}
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				if observedCalls == 2 {
					switch mode {
					case "trailing":
						data = append(data, []byte("{}")...)
					case "oversize":
						data = append(data, []byte(strings.Repeat(" ", maxApprovedDispatchResponseBytes))...)
					case "duplicate_member":
						data = append([]byte(`{"TOTAL_COUNT":1,`), data[1:]...)
					}
				}
				return &http.Response{StatusCode: status, Header: header, ContentLength: -1, Body: io.NopCloser(strings.NewReader(string(data))), Request: r}, nil
			})
			resolver, err := NewApprovedInstallationResolver(binding, "Example", []int64{scopeID}, permissions, func(context.Context) (string, error) { return "synthetic-jwt", nil }, transport)
			if err != nil {
				t.Fatal(err)
			}
			originalResolver := resolver
			if mode == "unscoped" {
				resolver = func(context.Context, InstallationBinding) (InstallationCredential, error) {
					return NewInstallationCredential(binding, "Example", "synthetic-token", time.Now().Add(time.Minute))
				}
			}
			if mode == "wrong_binding" {
				resolver = func(ctx context.Context, b InstallationBinding) (InstallationCredential, error) {
					c, err := originalResolver(ctx, b)
					c.binding.Generation++
					return c, err
				}
			}
			observer, err := NewQueuedJobObserver(binding, target, resolver, transport)
			if err != nil {
				t.Fatal(err)
			}
			// The observer owns its expected labels, and observations cannot mutate
			// the pins used for subsequent verifications.
			target.Labels[0] = "caller-mutated"
			got, err := observer.Verify(ctx)
			switch mode {
			case "push", "dispatch", "zero_assignment", "label_case", "other_job", "path_at_ref", "job_attempt_absent", "job_branch_null":
				if err != nil || observedCalls != 3 || credentialCalls != 2 || got.ObservedAt.IsZero() || got.Target.RepositoryID != 10 || got.Target.JobID != 40 ||
					!reflect.DeepEqual(got.Target.Labels, []string{"self-hosted", "linux", "X64"}) {
					t.Fatalf("exact queued job was not verified: %v", err)
				}
				got.Target.Labels[0] = "observation-mutated"
				if observer.target.Labels[0] != "self-hosted" {
					t.Fatal("observation changed observer pins")
				}
			default:
				if !errors.Is(err, ErrRunnerObservationRefused) || !reflect.DeepEqual(got, QueuedJobObservation{}) {
					t.Fatal("invalid queue evidence admitted")
				}
				switch mode {
				case "scope_other_repo", "scope_no_actions", "wrong_returned_scope", "wrong_binding", "unscoped", "expired":
					if observedCalls != 0 {
						t.Fatal("unverified credential was used for observation")
					}
				}
			}
			if observedCalls > 3 || credentialCalls > 2 {
				t.Fatal("unbounded request sequence")
			}
		})
	}
}

func TestQueuedJobObserverRejectsUntrustedTarget(t *testing.T) {
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	resolver := func(context.Context, InstallationBinding) (InstallationCredential, error) {
		t.Fatal("invalid target attempted credential resolution")
		return InstallationCredential{}, nil
	}
	transport := attemptJobTestTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid target reached transport")
		return nil, nil
	})
	for _, event := range []string{"pull_request", "pull_request_target", "workflow_call", "schedule", ""} {
		target := queuedTarget()
		target.Event = event
		if _, err := NewQueuedJobObserver(binding, target, resolver, transport); err != ErrRunnerObservationRefused {
			t.Fatal("unsupported event admitted", event)
		}
	}
	for _, ref := range []string{"main", "refs/tags/v1", "refs/heads/", "refs/heads/../main", "refs/heads/releases//main", "refs/heads/a.lock", "refs/heads/a@{b", "refs/heads/a b", "refs/heads/.hidden"} {
		target := queuedTarget()
		target.Ref = ref
		if _, err := NewQueuedJobObserver(binding, target, resolver, transport); err != ErrRunnerObservationRefused {
			t.Fatal("malformed ref admitted", ref)
		}
	}
	for _, change := range []func(*QueuedJobTarget){
		func(x *QueuedJobTarget) { x.RepositoryID = 0 }, func(x *QueuedJobTarget) { x.WorkflowID = 0 }, func(x *QueuedJobTarget) { x.Attempt = 0 }, func(x *QueuedJobTarget) { x.JobID = 0 }, func(x *QueuedJobTarget) { x.HeadSHA = strings.ToUpper(x.HeadSHA) }, func(x *QueuedJobTarget) { x.Labels = []string{"Linux", "LINUX"} }, func(x *QueuedJobTarget) { x.WorkflowPath = ".github/workflows/../other.yml" },
	} {
		target := queuedTarget()
		change(&target)
		if _, err := NewQueuedJobObserver(binding, target, resolver, transport); err != ErrRunnerObservationRefused {
			t.Fatal("incomplete target admitted")
		}
	}
	for _, o := range []*QueuedJobObserver{nil, {}} {
		if _, err := o.Verify(t.Context()); err != ErrRunnerObservationRefused {
			t.Fatal("zero observer admitted")
		}
	}
}
