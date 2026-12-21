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

func TestInitialJobDiscoveryBoundEvidence(t *testing.T) {
	for _, mode := range []string{"assigned", "label_case", "label_case_collision", "pending_empty", "pending_queued", "terminal_empty", "terminal_queued", "rerun_first", "rerun_final", "multiple", "wrong_runner", "wrong_group", "paging", "oversize", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			sha := strings.Repeat("a", 40)
			target := AttemptJobTarget{Repository: "Example/repo", RepositoryID: 10, WorkflowID: 20, WorkflowPath: ".github/workflows/pilot.yml", Ref: "refs/heads/main", ApprovedSHA: sha, RunID: 30, Attempt: 1, RunnerID: 50, RunnerGroupID: 60, Labels: []string{"self-hosted", "pilot-only"}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			resolve := func(_ context.Context, wanted InstallationBinding) (InstallationCredential, error) {
				if wanted != b {
					t.Fatal("changed binding")
				}
				return NewInstallationCredential(b, "Example", "synthetic-token", time.Now().Add(time.Minute))
			}
			calls, currents := 0, 0
			tr := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				const base = "https://api.github.com/repos/Example/repo/actions/runs/30"
				if r.Method != http.MethodGet || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" || r.Header.Get("Authorization") != "Bearer synthetic-token" || r.Body != nil {
					t.Fatal("changed request")
				}
				h := make(http.Header)
				var value any
				switch r.URL.String() {
				case base, base + "/attempts/1":
					attempt := 1
					if r.URL.String() == base {
						currents++
						if (mode == "rerun_first" && currents == 1) || (mode == "rerun_final" && currents == 2) {
							attempt = 2
						}
					}
					status := "in_progress"
					var conclusion any
					if strings.HasPrefix(mode, "terminal_") {
						status, conclusion = "completed", "failure"
					}
					value = map[string]any{"id": 30, "repository": map[string]int{"id": 10}, "head_repository": map[string]int{"id": 10}, "workflow_id": 20, "event": "workflow_dispatch", "run_attempt": attempt, "path": target.WorkflowPath, "head_branch": "main", "head_sha": sha, "status": status, "conclusion": conclusion}
				case base + "/attempts/1/jobs?per_page=100":
					job := map[string]any{"id": 40, "run_id": 30, "head_sha": sha, "status": "in_progress", "conclusion": nil, "runner_id": 50, "runner_group_id": 60, "labels": target.Labels}
					if strings.HasSuffix(mode, "_queued") {
						job["runner_id"], job["runner_group_id"], job["status"] = nil, nil, "queued"
					}
					if mode == "label_case" {
						job["labels"] = []string{"SELF-HOSTED", "Pilot-Only"}
					}
					if mode == "label_case_collision" {
						job["labels"] = []string{"self-hosted", "SELF-HOSTED"}
					}
					if mode == "wrong_runner" {
						job["runner_id"] = 51
					}
					if mode == "wrong_group" {
						job["runner_group_id"] = 61
					}
					jobs := []any{job}
					if strings.HasSuffix(mode, "_empty") {
						jobs = []any{}
					}
					if mode == "multiple" {
						jobs = append(jobs, job)
					}
					value = map[string]any{"total_count": len(jobs), "jobs": jobs}
					if mode == "paging" {
						h.Set("Link", `<https://invalid.example/other>; rel="next"`)
					}
					if mode == "cancel" {
						cancel()
					}
				default:
					t.Fatal("unexpected endpoint")
				}
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "oversize" {
					data = append(data, strings.Repeat(" ", maxApprovedDispatchResponseBytes+1)...)
				}
				return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(string(data))), ContentLength: -1, Request: r}, nil
			})
			d, err := NewInitialJobDiscovery(b, target, resolve, tr)
			if err != nil {
				t.Fatal(err)
			}
			got, err := d.Discover(ctx)
			switch mode {
			case "assigned", "label_case":
				if err != nil || got.JobID != 40 || got.Attempt != 1 || calls != 4 {
					t.Fatalf("no exact selection, calls=%d", calls)
				}
			case "pending_empty", "pending_queued":
				if !errors.Is(err, ErrInitialJobPending) || got.JobID != 0 {
					t.Fatal("pending must not bind")
				}
			default:
				if !errors.Is(err, ErrRunnerObservationRefused) || got.JobID != 0 {
					t.Fatalf("uncertain evidence did not refuse: %v", err)
				}
			}
		})
	}
}
