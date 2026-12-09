package internal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

type receiptAuthority struct {
	proved, used bool
	calls        int
}

func (a *receiptAuthority) VerifyAndClaim(_ context.Context, _ string, _ ControlledDispatchReceipt) error {
	a.calls++
	if !a.proved || a.used {
		return errors.New("unproven or replay")
	}
	a.used = true
	return nil
}

type receiptClient struct {
	fakeRunnerClient
	run     GitHubWorkflowRun
	jobs    []GitHubWorkflowJob
	attempt int64
}

func (c *receiptClient) GetWorkflowRun(context.Context, string, string, int64, string) (GitHubWorkflowRun, error) {
	return c.run, nil
}
func (c *receiptClient) ListWorkflowRunAttemptJobs(_ context.Context, _ string, _ string, run, attempt int64, _ string) ([]GitHubWorkflowJob, error) {
	if run != 11 || attempt != 1 {
		return nil, errors.New("wrong attempt route")
	}
	c.attempt = attempt
	return c.jobs, nil
}

func receiptFixture() (ControlledDispatchReceipt, EphemeralRunnerJobSpec) {
	r := ControlledDispatchReceipt{Schema: 1, Organization: "owner", Repository: "owner/repo", RepositoryID: 99, HeadRepositoryID: 99, Workflow: ".github/workflows/pilot.yml", WorkflowID: 123, ActorID: 45, Event: "workflow_dispatch", CanonicalRef: "refs/heads/main", HeadSHA: strings.Repeat("a", 40), RunID: 11, Attempt: 1, JobID: 22, GroupID: 12, RunnerGroup: "pilot", TaskID: "synthetic-task", WorkerID: "synthetic-worker"}
	spec, _ := BuildEphemeralRunnerJobSpec(EphemeralRunnerJobRequest{Environment: "stg", OS: "linux", TaskID: r.TaskID, WorkerID: r.WorkerID, RunnerGroup: r.RunnerGroup})
	return r, spec
}
func receiptBytes(r ControlledDispatchReceipt) ([]byte, string) {
	b, _ := json.Marshal(r)
	s := sha256.Sum256(b)
	return b, "sha256:" + hex.EncodeToString(s[:])
}
func TestControlledDispatchRealHandler(t *testing.T) {
	for _, name := range []string{"allow", "unproven", "replayed_authority", "repository", "head_repository", "workflow", "event", "actor", "triggering_actor", "head", "branch", "attempt", "run", "status", "legacy_in_progress", "tag_path", "missing_path", "job_run", "job_head", "assigned", "labels", "duplicate_job", "missing_strict"} {
		t.Run(name, func(t *testing.T) {
			r, spec := receiptFixture()
			authority := &receiptAuthority{proved: true}
			raw, digest := receiptBytes(r)
			gate, err := newControlledDispatchGate(raw, digest, authority)
			if err != nil {
				t.Fatal(err)
			}
			c := &receiptClient{run: GitHubWorkflowRun{ID: 11, Status: "queued", RunAttempt: 1, Repository: GitHubRunIdentity{99}, HeadRepository: GitHubRunIdentity{99}, WorkflowID: 123, Event: "workflow_dispatch", Actor: GitHubRunIdentity{45}, TriggeringActor: GitHubRunIdentity{45}, Path: r.Workflow, HeadSHA: r.HeadSHA, HeadBranch: "main"}, jobs: []GitHubWorkflowJob{{ID: 22, RunID: 11, HeadSHA: r.HeadSHA, HeadBranch: "main", Status: "queued", Labels: spec.Labels}}}
			c.preflight = GitHubRunnerProviderPreflight{RunnerGroupID: 12, ActionsEnabled: true, SelfHostedAllowed: true, ResolvedWorkflowPath: r.Workflow, ResolvedRefSHA: r.HeadSHA}
			switch name {
			case "unproven":
				authority.proved = false
			case "replayed_authority":
				authority.used = true
			case "repository":
				c.run.Repository.ID++
			case "head_repository":
				c.run.HeadRepository.ID++
			case "workflow":
				c.run.WorkflowID++
			case "event":
				c.run.Event = "push"
			case "actor":
				c.run.Actor.ID++
			case "triggering_actor":
				c.run.TriggeringActor.ID++
			case "head":
				c.run.HeadSHA = strings.Repeat("b", 40)
			case "branch":
				c.run.HeadBranch = "other"
			case "attempt":
				c.run.RunAttempt++
			case "run":
				c.run.ID++
			case "legacy_in_progress":
				c.run.Status = "in_progress"
			case "status":
				c.run.Status = "completed"
			case "tag_path":
				c.run.Path += "@refs/tags/main"
			case "missing_path":
				c.run.Path = ""
			case "job_run":
				c.jobs[0].RunID++
			case "job_head":
				c.jobs[0].HeadSHA = strings.Repeat("b", 40)
			case "assigned":
				c.jobs[0].RunnerID = 7
			case "labels":
				c.jobs[0].Labels = []string{"other"}
			case "duplicate_job":
				c.jobs = append(c.jobs, c.jobs[0])
			}
			m, err := newGitHubRunnerProviderModule("synthetic", map[string]any{"token": "synthetic", "provider_token": "synthetic-provider", "organizations": []any{"owner"}, "repositories": []any{"owner/repo"}, "runner_groups": []any{"pilot"}, "state_dir": t.TempDir()}, c)
			if err != nil {
				t.Fatal(err)
			}
			m.controlledDispatch = gate
			t.Cleanup(func() { _ = m.Stop(context.Background()) })
			body := map[string]any{"repository": r.Repository, "workflow": r.Workflow, "ref": r.CanonicalRef, "runner_group": r.RunnerGroup, "runner_name": spec.RunnerName, "labels": spec.Labels, "expected_head_sha": r.HeadSHA, "expected_runner_group_id": 12, "expected_repository_id": 99}
			if name == "missing_strict" {
				delete(body, "expected_head_sha")
				delete(body, "expected_runner_group_id")
				delete(body, "expected_repository_id")
			}
			invoke := func() int {
				b, _ := json.Marshal(body)
				req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/orgs/owner/runners/jitconfig", strings.NewReader(string(b)))
				req.Header.Set("Authorization", "Bearer synthetic-provider")
				w := httptest.NewRecorder()
				m.HTTPHandler().ServeHTTP(w, req)
				return w.Code
			}

			if name == "allow" {
				for _, method := range []string{"registration_token", "org_registration_token", "dispatch_workflow", "ephemeral_runner_job"} {
					if _, err := m.invokeMethod(t.Context(), method, map[string]any{"provider_token": "synthetic-provider"}); err == nil {
						t.Fatal("alternate mutation admitted")
					}
				}
				for _, suffix := range []string{"", "?include_attempt=true"} {
					req := httptest.NewRequest("GET", "https://fixture.invalid/v1/actions/repos/owner/repo/actions/runs/11"+suffix, nil)
					req.Header.Set("Authorization", "Bearer synthetic-provider")
					w := httptest.NewRecorder()
					m.HTTPHandler().ServeHTTP(w, req)
					var out map[string]json.RawMessage
					if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil {
						t.Fatalf("readback: %d", w.Code)
					}
					_, has := out["repository"]
					if has != (suffix != "") {
						t.Fatal("legacy/readback projection changed")
					}
					if suffix != "" {
						var got GitHubWorkflowRun
						if json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Repository.ID != 99 || got.HeadRepository.ID != 99 || got.WorkflowID != 123 || got.Actor.ID != 45 || got.TriggeringActor.ID != 45 || got.Event != "workflow_dispatch" {
							t.Fatal("identity dropped")
						}
					}
				}
			}
			code := invoke()
			if name == "allow" {
				if code != 201 || c.jitRequest.RunnerName != spec.RunnerName || c.attempt != 1 {
					t.Fatalf("positive status=%d", code)
				}
				if invoke() == 201 {
					t.Fatal("replay admitted")
				}
			} else if code == 201 || c.jitRequest.RunnerName != "" {
				t.Fatalf("refusal failed: %d", code)
			}
		})
	}
}
func TestControlledDispatchConstructorRefusals(t *testing.T) {
	r, _ := receiptFixture()
	raw, d := receiptBytes(r)
	for _, tc := range []struct {
		name string
		b    []byte
		d    string
		a    ControlledDispatchAuthority
	}{{"missing", nil, d, &receiptAuthority{}}, {"altered", append(append([]byte{}, raw...), byte(' ')), d, &receiptAuthority{}}, {"missing_authority", raw, d, nil}} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := newControlledDispatchGate(tc.b, tc.d, tc.a); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	r.CanonicalRef = "refs/tags/main"
	raw, d = receiptBytes(r)
	if _, err := newControlledDispatchGate(raw, d, &receiptAuthority{}); err == nil {
		t.Fatal("tag accepted")
	}
}

func (c *receiptClient) ListWorkflowRunJobs(context.Context, string, string, int64, string) ([]GitHubWorkflowJob, error) {
	return c.jobs, nil
}

func TestControlledDispatchJobsWireProjection(t *testing.T) {
	c := &receiptClient{jobs: []GitHubWorkflowJob{{ID: 22, RunID: 11, Status: "queued", HeadSHA: strings.Repeat("a", 40), HeadBranch: "main"}}}
	m, err := newGitHubRunnerProviderModule("synthetic", map[string]any{"token": "synthetic", "provider_token": "synthetic-provider", "repositories": []any{"owner/repo"}, "state_dir": t.TempDir()}, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
	for _, suffix := range []string{"", "?expected_run_attempt=1", ""} {
		req := httptest.NewRequest("GET", "https://fixture.invalid/v1/actions/repos/owner/repo/actions/runs/11/jobs"+suffix, nil)
		req.Header.Set("Authorization", "Bearer synthetic-provider")
		w := httptest.NewRecorder()
		m.HTTPHandler().ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatalf("status=%d", w.Code)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if suffix == "" {
			if string(got["jobs"]) != `[{"id":22,"run_id":11,"status":"queued"}]` {
				t.Fatalf("legacy projection: %s", got["jobs"])
			}
		} else {
			var jobs []GitHubWorkflowJob
			if err := json.Unmarshal(got["jobs"], &jobs); err != nil {
				t.Fatal(err)
			}
			if len(jobs) != 1 || jobs[0].HeadSHA != strings.Repeat("a", 40) || jobs[0].HeadBranch != "main" || c.attempt != 1 {
				t.Fatal("strict identity lost")
			}
		}
	}
	if c.jobs[0].HeadSHA == "" || c.jobs[0].HeadBranch == "" {
		t.Fatal("client data mutated")
	}
}
