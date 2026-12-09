//go:build pilotcompositiontest

package internal

// Test-only assembly seam. Excluded from ordinary builds; synthetic captured
// authority replaces OIDC acquisition, not the provider/readback/JIT handlers.
import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type compositionGitHub struct {
	GitHubRunnerClient
	r             ControlledDispatchReceipt
	spec          EphemeralRunnerJobSpec
	Registrations int
}

func (c *compositionGitHub) GetWorkflowRun(context.Context, string, string, int64, string) (GitHubWorkflowRun, error) {
	r := c.r
	return GitHubWorkflowRun{ID: r.RunID, Status: "in_progress", RunAttempt: 1, Repository: GitHubRunIdentity{99}, HeadRepository: GitHubRunIdentity{99}, WorkflowID: 123, Event: "workflow_dispatch", Actor: GitHubRunIdentity{45}, TriggeringActor: GitHubRunIdentity{45}, Path: r.Workflow, HeadSHA: r.HeadSHA, HeadBranch: "main"}, nil
}
func (c *compositionGitHub) ListWorkflowRunAttemptJobs(context.Context, string, string, int64, int64, string) ([]GitHubWorkflowJob, error) {
	return []GitHubWorkflowJob{{ID: 22, RunID: 11, HeadSHA: c.r.HeadSHA, HeadBranch: "main", Status: "queued", Labels: c.spec.Labels}}, nil
}
func (c *compositionGitHub) PreflightOrg(_ context.Context, r GitHubRunnerProviderPreflightRequest, _ string) (GitHubRunnerProviderPreflight, error) {
	return GitHubRunnerProviderPreflight{Organization: r.Organization, RunnerGroup: r.RunnerGroup, RunnerGroupID: 12, Ref: r.Ref, ResolvedWorkflowPath: c.r.Workflow, ResolvedRefSHA: c.r.HeadSHA, ActionsEnabled: true, SelfHostedAllowed: true}, nil
}
func (c *compositionGitHub) GenerateOrgJITConfig(_ context.Context, r GitHubRunnerJITConfigRequest, _ string) (GitHubRunnerJITConfig, error) {
	c.Registrations++
	return GitHubRunnerJITConfig{RunnerID: 77, RunnerName: r.RunnerName, EncodedJITConfig: "synthetic-nonexecuted"}, nil
}
func (c *compositionGitHub) RemoveOrgRunner(context.Context, string, int64, string) error { return nil }

type compositionReader struct{ c *compositionGitHub }

func (r compositionReader) ReadOIDCAttempt(ctx context.Context, _ ControlledDispatchReceipt) (pilotOIDCReadback, error) {
	run, _ := r.c.GetWorkflowRun(ctx, "", "", 11, "")
	jobs, _ := r.c.ListWorkflowRunAttemptJobs(ctx, "", "", 11, 1, "")
	return pilotOIDCReadback{Run: run, Jobs: []pilotOIDCJob{{GitHubWorkflowJob: jobs[0], Name: "approved-job"}}}, nil
}
func NewSyntheticCapturedComposition(t *testing.T) (http.Handler, EphemeralRunnerJobRequest, EphemeralRunnerJobSpec, string, func() int) {
	t.Helper()
	r := ControlledDispatchReceipt{Schema: 1, Organization: "owner", Repository: "owner/repo", RepositoryID: 99, HeadRepositoryID: 99, Workflow: ".github/workflows/pilot.yml", WorkflowID: 123, ActorID: 45, Event: "workflow_dispatch", CanonicalRef: "refs/heads/main", HeadSHA: strings.Repeat("a", 40), RunID: 11, Attempt: 1, GroupID: 12, RunnerGroup: "pilot", TaskID: "synthetic-task", WorkerID: "synthetic-worker"}
	req := EphemeralRunnerJobRequest{Environment: "stg", OS: "linux", Organization: r.Organization, Repository: r.Repository, Workflow: r.Workflow, Ref: r.CanonicalRef, ExpectedHeadSHA: r.HeadSHA, WorkflowRunID: 11, WorkflowJobID: 22, ExpectedRunAttempt: 1, ExpectedRepositoryID: 99, ExpectedRunnerGroupID: 12, TaskID: r.TaskID, WorkerID: r.WorkerID, RunnerGroup: "pilot"}
	spec, err := BuildEphemeralRunnerJobSpec(req)
	if err != nil {
		t.Fatal(err)
	}
	b := operatorReceiptBinding{Instance: strings.Repeat("b", 64), Nonce: strings.Repeat("c", 64), Receipt: r, DownstreamName: "approved-job"}
	raw, _ := json.Marshal(b)
	dir := t.TempDir()
	if err = os.WriteFile(filepath.Join(dir, operatorReceiptFile), raw, 0400); err != nil {
		t.Fatal(err)
	}
	c := &compositionGitHub{r: r, spec: spec}
	m, err := newGitHubRunnerProviderModule("synthetic", map[string]any{"token": "synthetic-github", "provider_token": "synthetic-provider", "organizations": []any{"owner"}, "repositories": []any{"owner/repo"}, "runner_groups": []any{"pilot"}, "state_dir": dir}, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
	intent := pilotOIDCIntent{Binding: b, ApprovedDigest: receiptHash(raw), PreflightJobID: 21}
	now := time.Now()
	record, _ := json.Marshal(pilotOIDCCapture{Intent: intent, CapturedAt: now, ExpiresAt: now.Add(5 * time.Minute)})
	if err = writeOIDCRecord(context.Background(), m.stateRoot, oidcCaptureName(b), record); err != nil {
		t.Fatal(err)
	}
	ib, _ := json.Marshal(intent)
	if err = os.WriteFile(filepath.Join(dir, pilotIntentFile), ib, 0400); err != nil {
		t.Fatal(err)
	}
	digest := receiptHash(ib)
	h, err := installCapturedOIDCSelector(m, intent, compositionReader{c}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == CapturedAuthorityPath {
			serveCapturedAuthority(w, r, m, digest, time.Now)
			return
		}
		h.ServeHTTP(w, r)
	}), req, spec, digest, func() int { return c.Registrations }
}
