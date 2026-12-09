package internal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
)

// ControlledDispatchReceipt contains no credentials. Its fields are assertions
// until an independently trusted operator authority verifies their provenance.
// No HTTP/config-file loader accepts receipts from workload callers.
type ControlledDispatchReceipt struct {
	Schema           int    `json:"schema"`
	Organization     string `json:"organization"`
	Repository       string `json:"repository"`
	RepositoryID     int64  `json:"repository_id"`
	HeadRepositoryID int64  `json:"head_repository_id"`
	Workflow         string `json:"workflow"`
	WorkflowID       int64  `json:"workflow_id"`
	ActorID          int64  `json:"actor_id"`
	Event            string `json:"event"`
	CanonicalRef     string `json:"canonical_ref"`
	HeadSHA          string `json:"head_sha"`
	RunID            int64  `json:"run_id"`
	Attempt          int64  `json:"attempt"`
	JobID            int64  `json:"job_id"`
	GroupID          int64  `json:"group_id"`
	RunnerGroup      string `json:"runner_group"`
	TaskID           string `json:"task_id"`
	WorkerID         string `json:"worker_id"`
}

// ControlledDispatchAuthority must verify the controlled-dispatch request and
// response, including independent canonical branch evidence, and atomically
// consume the receipt once across instances/restarts. Unavailable, uncertain or
// previously consumed evidence MUST return an error. No production implementation
// is supplied here: a receipt field or boolean is never branch proof.
type ControlledDispatchAuthority interface {
	VerifyAndClaim(context.Context, string, ControlledDispatchReceipt) error
}

type controlledDispatchGate struct {
	receipt          ControlledDispatchReceipt
	digest           string
	authority        ControlledDispatchAuthority
	mu               sync.Mutex
	consumed         bool
	prepare          func(context.Context) error
	signedInProgress bool
}

func newControlledDispatchGate(raw []byte, expectedDigest string, authority ControlledDispatchAuthority) (*controlledDispatchGate, error) {
	return newControlledDispatchShape(raw, expectedDigest, authority, false)
}
func newControlledDispatchShape(raw []byte, expectedDigest string, authority ControlledDispatchAuthority, allowMissingJob bool) (*controlledDispatchGate, error) {
	bad := errors.New("controlled dispatch receipt unavailable or invalid")
	if authority == nil || len(raw) == 0 || len(raw) > 8192 {
		return nil, bad
	}
	sum := sha256.Sum256(raw)
	if expectedDigest != "sha256:"+hex.EncodeToString(sum[:]) {
		return nil, bad
	}
	var r ControlledDispatchReceipt
	if json.Unmarshal(raw, &r) != nil {
		return nil, bad
	}
	canonical, err := json.Marshal(r)
	// Canonical exact encoding rejects unknown/duplicate fields and trailing data.
	if err != nil || string(canonical) != string(raw) {
		return nil, bad
	}
	if r.Schema != 1 || r.Event != "workflow_dispatch" || r.CanonicalRef != "refs/heads/main" || !isFullGitSHA(r.HeadSHA) || r.HeadSHA != strings.ToLower(r.HeadSHA) || r.RepositoryID <= 0 || r.HeadRepositoryID != r.RepositoryID || r.WorkflowID <= 0 || r.ActorID <= 0 || r.RunID <= 0 || r.Attempt != 1 || (r.JobID < 0 || (r.JobID == 0 && !allowMissingJob)) || r.GroupID <= 0 {
		return nil, bad
	}
	for _, s := range []string{r.Organization, r.Repository, r.Workflow, r.RunnerGroup, r.TaskID, r.WorkerID} {
		if s == "" || strings.TrimSpace(s) != s {
			return nil, bad
		}
	}
	if !strings.HasPrefix(r.Repository, r.Organization+"/") || !strings.HasPrefix(r.Workflow, ".github/workflows/") || strings.Contains(r.Workflow, "@") {
		return nil, bad
	}
	return &controlledDispatchGate{receipt: r, digest: expectedDigest, authority: authority}, nil
}

// NewGitHubRunnerProviderHTTPServiceWithControlledDispatch is an unwired,
// operator-only constructor for a dedicated single-job sidecar. The ordinary
// legacy constructor is unchanged. Production callers must NOT use it until a
// real authority with durable replay refusal and branch evidence is reviewed.
func NewGitHubRunnerProviderHTTPServiceWithControlledDispatch(name string, raw map[string]any, receipt []byte, expectedDigest string, authority ControlledDispatchAuthority) (*GitHubRunnerProviderHTTPService, error) {
	gate, err := newControlledDispatchGate(receipt, expectedDigest, authority)
	if err != nil {
		return nil, err
	}
	s, err := NewGitHubRunnerProviderHTTPService(name, raw)
	if err != nil {
		return nil, err
	}
	s.module.controlledDispatch = gate
	return s, nil
}

func (g *controlledDispatchGate) authorize(ctx context.Context, m *githubRunnerProviderModule, args map[string]any) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	bad := errors.New("controlled dispatch admission refused")
	if g.consumed {
		return bad
	}
	if g.prepare != nil {
		if err := g.prepare(ctx); err != nil {
			return bad
		}
		g.prepare = nil
	}
	r := g.receipt
	spec, err := BuildEphemeralRunnerJobSpec(EphemeralRunnerJobRequest{Environment: "stg", OS: "linux", TaskID: r.TaskID, WorkerID: r.WorkerID, RunnerGroup: r.RunnerGroup})
	if err != nil {
		return bad
	}
	labels, err := stringListArg(args["labels"])
	if err != nil || len(labels) != len(spec.Labels) {
		return bad
	}
	for i := range labels {
		if labels[i] != spec.Labels[i] {
			return bad
		}
	}
	if stringArg(args, "organization") != r.Organization || stringArg(args, "repository") != r.Repository || ".github/workflows/"+strings.TrimPrefix(stringArg(args, "workflow"), ".github/workflows/") != r.Workflow || stringArg(args, "ref") != r.CanonicalRef || stringArg(args, "runner_name") != spec.RunnerName || stringArg(args, "runner_group") != r.RunnerGroup || stringArg(args, "expected_head_sha") != r.HeadSHA || strictIDArg(args, "expected_runner_group_id") != r.GroupID || strictIDArg(args, "expected_repository_id") != r.RepositoryID {
		return bad
	}
	owner, repo, ok := strings.Cut(r.Repository, "/")
	if !ok {
		return bad
	}
	run, err := m.client.GetWorkflowRun(ctx, owner, repo, r.RunID, m.config.Token)
	if err != nil {
		return bad
	}
	// Path is workflow identity only. Do not infer canonical branch from it.
	path, suffix, _ := strings.Cut(run.Path, "@")
	if path != r.Workflow || (suffix != "" && suffix != "main" && suffix != r.CanonicalRef) || (run.Status != "queued" && run.Status != "waiting" && !(g.signedInProgress && run.Status == "in_progress")) || run.ID != r.RunID || run.RunAttempt != r.Attempt || run.Repository.ID != r.RepositoryID || run.HeadRepository.ID != r.HeadRepositoryID || run.WorkflowID != r.WorkflowID || run.Event != r.Event || run.Actor.ID != r.ActorID || run.TriggeringActor.ID != r.ActorID || run.HeadSHA != r.HeadSHA || run.HeadBranch != "main" {
		return bad
	}
	client, ok := m.client.(interface {
		ListWorkflowRunAttemptJobs(context.Context, string, string, int64, int64, string) ([]GitHubWorkflowJob, error)
	})
	if !ok {
		return bad
	}
	jobs, err := client.ListWorkflowRunAttemptJobs(ctx, owner, repo, r.RunID, r.Attempt, m.config.Token)
	if err != nil || len(jobs) == 0 || len(jobs) > 100 {
		return bad
	}
	found := false
	seen := map[int64]bool{}
	for _, j := range jobs {
		if j.ID <= 0 || seen[j.ID] || j.RunID != r.RunID {
			return bad
		}
		seen[j.ID] = true
		if j.ID != r.JobID {
			continue
		}
		if j.HeadSHA != r.HeadSHA || j.HeadBranch != "main" || j.Status != "queued" || j.RunnerID != 0 || j.RunnerName != "" || len(j.Labels) != len(spec.Labels) {
			return bad
		}
		for i := range j.Labels {
			if j.Labels[i] != spec.Labels[i] {
				return bad
			}
		}
		found = true
	}
	if !found {
		return bad
	}
	// Burn locally even on uncertain authority failure; never retry into JIT.
	g.consumed = true
	if g.authority.VerifyAndClaim(ctx, g.digest, r) != nil {
		return bad
	}
	return nil
}
