package main

import (
	"context"
	"encoding/json"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
	"io"
	"net/http"
	"strings"
	"testing"
)

type strictPilotTransport func(*http.Request) (*http.Response, error)

func (f strictPilotTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestStrictPilotAttachBeforeRegistration(t *testing.T) {
	const sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, name := range []string{"captured_bare", "captured_refused", "captured_assigned", "allowed", "attempt", "head", "branch", "run_id", "workflow", "job_run", "assigned", "labels", "missing_sha", "missing_ref", "group", "drift", "bare_path", "short_ref", "tag_ref"} {
		t.Run(name, func(t *testing.T) {
			req := internal.EphemeralRunnerJobRequest{Organization: "Owner", Repository: "Owner/repo", Workflow: "pilot.yml", Ref: "refs/heads/main", ExpectedHeadSHA: sha, ExpectedRunnerGroupID: 12, ExpectedRepositoryID: 99, ExpectedRunAttempt: 1, WorkflowRunID: 11, WorkflowJobID: 22}
			spec := internal.EphemeralRunnerJobSpec{RunnerName: "pilot-runner", RunnerGroup: "pilot", Labels: []string{"task-only"}}
			if name == "missing_sha" {
				req.ExpectedHeadSHA = ""
			}
			if name == "missing_ref" {
				req.Ref = ""
			}
			captured := strings.HasPrefix(name, "captured_")
			if captured {
				t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", "sha256:"+strings.Repeat("a", 64))
				t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME", "approved-job")
			}
			mutations := 0
			c := &providerSidecarClient{baseURL: "https://fixture.invalid", token: "synthetic-provider", http: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				var out any
				switch {
				case r.URL.Path == internal.CapturedAuthorityPath:
					var q internal.CapturedAuthorityRequest
					if json.NewDecoder(r.Body).Decode(&q) != nil {
						t.Fatal("request")
					}
					hash := internal.CapturedAuthorityRequestHash(q)
					if name == "captured_refused" {
						hash = "wrong"
					}
					out = internal.CapturedAuthorityResponse{Status: "captured-authority-only-not-job-eligibility", RequestHash: hash}
				case strings.HasSuffix(r.URL.Path, "/preflight"):
					var in map[string]any
					if json.NewDecoder(r.Body).Decode(&in) != nil || in["expected_head_sha"] != sha || in["ref"] != "refs/heads/main" {
						t.Fatal("request lost independent revision")
					}
					p := internal.GitHubRunnerProviderPreflight{Organization: "Owner", RunnerGroup: "pilot", RunnerGroupID: 12, Ref: req.Ref, ResolvedRefSHA: sha, ResolvedWorkflowPath: ".github/workflows/pilot.yml", ActionsEnabled: true, SelfHostedAllowed: true}
					if name == "group" {
						p.RunnerGroup = "other"
					}
					if name == "drift" {
						p.ResolvedRefSHA = strings.Repeat("b", 40)
					}
					out = p
				case strings.HasSuffix(r.URL.Path, "/runs/11"):
					run := internal.GitHubWorkflowRun{ID: 11, RunAttempt: 1, Path: ".github/workflows/pilot.yml@refs/heads/main", HeadSHA: sha, HeadBranch: "main"}
					if name == "attempt" {
						run.RunAttempt = 2
					}
					if name == "head" {
						run.HeadSHA = strings.Repeat("b", 40)
					}
					if name == "branch" {
						run.HeadBranch = "other"
					}
					if name == "run_id" {
						run.ID = 12
					}
					if name == "workflow" {
						run.Path = ".github/workflows/other.yml@refs/heads/main"
					}
					if name == "bare_path" || captured {
						run.Path = ".github/workflows/pilot.yml"
					}
					if name == "short_ref" {
						run.Path = ".github/workflows/pilot.yml@main"
					}
					if name == "tag_ref" {
						run.Path = ".github/workflows/pilot.yml@refs/tags/main"
					}
					out = run
				case strings.HasSuffix(r.URL.Path, "/jobs"):
					if r.URL.Query().Get("expected_run_attempt") != "1" {
						t.Fatal("not attempt scoped")
					}
					j := internal.GitHubWorkflowJob{ID: 22, RunID: 11, Status: "queued", Labels: spec.Labels}
					if name == "job_run" {
						j.RunID = 0
					}
					if name == "assigned" || name == "captured_assigned" {
						j.RunnerID = 33
					}
					if name == "labels" {
						j.Labels = []string{"other"}
					}
					out = map[string]any{"jobs": []internal.GitHubWorkflowJob{j}}
				default:
					mutations++
					t.Fatalf("unexpected side effect %s", r.URL.Path)
				}
				b, _ := json.Marshal(out)
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(b)))}, nil
			})}}
			// Use the real driver entry point for refusals; successful preflight deliberately stops before JIT.
			d := &runnerDriver{req: req, sidecar: c, runnerDir: "/does-not-exist"}
			var err error
			if name == "allowed" || name == "captured_bare" {
				err = d.strictPilotBeforeJIT(context.Background(), internal.EphemeralRunnerJobModeAttachToQueued, spec)
			} else {
				_, err = d.RunGitHubJob(context.Background(), internal.EphemeralRunnerJobModeAttachToQueued, spec)
			}
			if (err == nil) != (name == "allowed" || name == "captured_bare") || mutations != 0 {
				t.Fatalf("err=%v mutations=%d", err, mutations)
			}
		})
	}
}

func TestStrictPilotDecodePreservesTuple(t *testing.T) {
	for _, missing := range []string{"", "expected_head_sha", "expected_run_attempt", "expected_runner_group_id", "expected_repository_id"} {
		t.Run("missing_"+missing, func(t *testing.T) {
			in := map[string]any{"mode": "attach_to_queued", "environment": "stg", "os": "linux", "worker_id": "synthetic", "task_id": "synthetic-task", "organization": "owner", "repository": "owner/repo", "workflow": "pilot.yml", "ref": "refs/heads/main", "runner_group": "pilot", "require_preflight": true, "workflow_run_id": 11, "workflow_job_id": 22, "expected_head_sha": strings.Repeat("a", 40), "expected_run_attempt": 2, "expected_runner_group_id": 12, "expected_repository_id": 99}
			if missing != "" {
				delete(in, missing)
			}
			b, _ := json.Marshal(in)
			req, err := decodeEphemeralRunnerRequest(b)
			if missing != "" {
				if err == nil {
					t.Fatal("partial tuple accepted")
				}
				return
			}
			if err != nil || req.ExpectedHeadSHA != strings.Repeat("a", 40) || req.ExpectedRunAttempt != 2 || req.ExpectedRunnerGroupID != 12 || req.ExpectedRepositoryID != 99 {
				t.Fatalf("tuple lost: %+v %v", req, err)
			}
		})
	}
}
