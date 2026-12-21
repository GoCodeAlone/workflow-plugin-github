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

type attemptJobTestTransport func(*http.Request) (*http.Response, error)

func (f attemptJobTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestAttemptJobObserver(t *testing.T) {
	for _, mode := range []string{
		"success", "pending", "running", "failure", "skipped",
		"missing_job_pending", "missing_job_terminal",
		"binding", "organization", "expired",
		"repository", "head_repository", "workflow", "path", "ref",
		"sha", "attempt", "event", "job", "runner", "group", "labels", "label_case", "label_case_collision",
		"duplicate_job", "wrong_count", "pagination", "oversize",
		"trailing", "redirect", "cancel",
	} {
		t.Run(mode, func(t *testing.T) {
			binding := InstallationBinding{
				AppID: 1, AccountID: 2, InstallationID: 3,
				Generation: 1, CredentialRef: "synthetic",
			}
			sha := strings.Repeat("a", 40)
			target := AttemptJobTarget{
				Repository: "Example/repo", RepositoryID: 10,
				WorkflowID: 20, WorkflowPath: ".github/workflows/pilot.yml",
				Ref: "refs/heads/main", ApprovedSHA: sha,
				RunID: 30, Attempt: 1, JobID: 40,
				RunnerID: 50, RunnerGroupID: 60,
				Labels: []string{"self-hosted", "pilot-only"},
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
				b, org := binding, "Example"
				expiry := time.Now().Add(time.Minute)
				switch mode {
				case "binding":
					b.Generation++
				case "organization":
					org = "Different"
				case "expired":
					expiry = time.Now().Add(-time.Second)
				}
				return NewInstallationCredential(b, org, "synthetic-token", expiry)
			}

			run := map[string]any{
				"id": 30, "repository": map[string]any{"id": 10},
				"head_repository": map[string]any{"id": 10},
				"workflow_id":     20, "event": "workflow_dispatch",
				"run_attempt": 1, "path": target.WorkflowPath,
				"head_branch": "main", "head_sha": sha,
				"status": "completed", "conclusion": "success",
			}
			job := map[string]any{
				"id": 40, "run_id": 30, "head_sha": sha,
				"status": "completed", "conclusion": "success",
				"runner_id": 50, "runner_group_id": 60,
				"labels": []string{"self-hosted", "pilot-only"},
			}
			switch mode {
			case "pending", "missing_job_pending":
				run["status"], run["conclusion"] = "queued", nil
				job["status"], job["conclusion"] = "queued", nil
				job["runner_id"], job["runner_group_id"] = nil, nil
			case "running":
				run["status"], run["conclusion"] = "in_progress", nil
				job["status"], job["conclusion"] = "in_progress", nil
			case "failure":
				run["conclusion"], job["conclusion"] = "failure", "failure"
			case "skipped":
				job["conclusion"] = "skipped"
				job["runner_id"], job["runner_group_id"] = nil, nil
			case "repository":
				run["repository"] = map[string]any{"id": 11}
			case "head_repository":
				run["head_repository"] = map[string]any{"id": 11}
			case "workflow":
				run["workflow_id"] = 21
			case "path":
				run["path"] = ".github/workflows/other.yml"
			case "ref":
				run["head_branch"] = "other"
			case "sha":
				run["head_sha"] = strings.Repeat("b", 40)
			case "attempt":
				run["run_attempt"] = 2
			case "event":
				run["event"] = "push"
			case "job":
				job["run_id"] = 31
			case "runner":
				job["runner_id"] = 51
			case "group":
				job["runner_group_id"] = 61
			case "labels":
				job["labels"] = []string{"self-hosted"}
			case "label_case":
				job["labels"] = []string{"SELF-HOSTED", "Pilot-Only"}
			case "label_case_collision":
				job["labels"] = []string{"self-hosted", "SELF-HOSTED"}
			}

			calls := 0
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				base := "https://api.github.com/repos/Example/repo/actions/runs/30/attempts/1"
				if r.Method != http.MethodGet || r.Body != nil ||
					(r.URL.String() != base && r.URL.String() != base+"/jobs?per_page=100") ||
					r.Header.Get("Authorization") != "Bearer synthetic-token" ||
					r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("request boundary changed")
				}
				if _, ok := r.Context().Deadline(); !ok {
					t.Fatal("missing deadline")
				}
				var value any = run
				if strings.HasSuffix(r.URL.Path, "/jobs") {
					jobs := []any{job}
					if mode == "missing_job_pending" || mode == "missing_job_terminal" {
						jobs = []any{}
					}
					if mode == "duplicate_job" {
						jobs = append(jobs, job)
					}
					total := len(jobs)
					if mode == "wrong_count" {
						total++
					}
					value = map[string]any{"total_count": total, "jobs": jobs}
				}
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal("synthetic encoding failed")
				}
				header, status := make(http.Header), http.StatusOK
				switch mode {
				case "pagination":
					header.Set("Link", "<https://other.invalid/>; rel=\"next\"")
				case "oversize":
					data = append(data, []byte(strings.Repeat(" ", maxApprovedDispatchResponseBytes))...)
				case "trailing":
					data = append(data, []byte("{}")...)
				case "redirect":
					status = http.StatusTemporaryRedirect
					header.Set("Location", "https://other.invalid/")
				case "cancel":
					cancel()
				}
				return &http.Response{
					StatusCode: status, Header: header, ContentLength: -1,
					Body:    io.NopCloser(strings.NewReader(string(data))),
					Request: r,
				}, nil
			})
			observer, err := NewAttemptJobObserver(binding, target, resolve, transport)
			if err != nil {
				t.Fatal("synthetic construction failed")
			}
			target.Labels[0] = "caller-mutated"
			got, err := observer.Observe(ctx)
			switch mode {
			case "success", "label_case":
				if err != nil || !got.Assigned || !got.Terminal || !got.VerifiedSuccess || calls != 2 {
					t.Fatal("exact success not observed")
				}
			case "pending", "missing_job_pending":
				if err != nil || got.Assigned || got.Terminal || got.VerifiedSuccess || calls != 2 {
					t.Fatal("pending became execution evidence")
				}
			case "running":
				if err != nil || !got.Assigned || got.Terminal || got.VerifiedSuccess {
					t.Fatal("running state changed")
				}
			case "failure", "skipped":
				if err != nil || !got.Terminal || got.VerifiedSuccess {
					t.Fatal("unsuccessful terminal state changed")
				}
			default:
				if !errors.Is(err, ErrRunnerObservationRefused) ||
					got != (AttemptJobObservation{}) {
					t.Fatal("invalid evidence admitted")
				}
				if (mode == "binding" || mode == "organization" || mode == "expired") && calls != 0 {
					t.Fatal("invalid credential reached transport")
				}
			}
			if calls > 2 {
				t.Fatal("observer repeated an exchange")
			}
		})
	}
}

func TestAttemptJobObserverZeroValues(t *testing.T) {
	for _, observer := range []*AttemptJobObserver{nil, {}} {
		if _, err := observer.Observe(context.Background()); err != ErrRunnerObservationRefused {
			t.Fatal("zero observer admitted")
		}
	}
}
