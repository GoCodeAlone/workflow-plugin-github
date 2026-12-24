package runnerapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
	"unicode/utf8"
)

// All fields come from independently approved, durable operation evidence.
// Labels are the expected job scheduling labels, not all runner inventory labels.
type AttemptJobTarget struct {
	Repository    string
	RepositoryID  int64
	WorkflowID    int64
	WorkflowPath  string
	Ref           string
	ApprovedSHA   string
	RunID         int64
	Attempt       int64
	JobID         int64
	RunnerID      int64
	RunnerGroupID int64
	Labels        []string
}

type AttemptJobObservation struct {
	RunStatus       string
	RunConclusion   string
	JobStatus       string
	JobConclusion   string
	Assigned        bool
	Terminal        bool
	VerifiedSuccess bool
}

// An observation is neither durable authority nor proof of worker ownership.
// It concerns the configured attempt, not necessarily the latest attempt.
type AttemptJobObserver struct {
	binding InstallationBinding
	target  AttemptJobTarget
	owner   string
	repo    string
	resolve InstallationCredentialResolver
	client  *http.Client
}

func NewAttemptJobObserver(
	binding InstallationBinding,
	target AttemptJobTarget,
	resolve InstallationCredentialResolver,
	transport http.RoundTripper,
) (*AttemptJobObserver, error) {
	return newAttemptJobObserver(binding, target, resolve, transport, false)
}

func newAttemptJobObserver(binding InstallationBinding, target AttemptJobTarget, resolve InstallationCredentialResolver, transport http.RoundTripper, discover bool) (*AttemptJobObserver, error) {
	owner, repo, _, err := parseRepository(target.Repository)
	if err != nil || target.Repository != owner+"/"+repo ||
		!approvedOrganization.MatchString(owner) ||
		!binding.valid() || resolve == nil || transport == nil ||
		target.RepositoryID <= 0 || target.WorkflowID <= 0 ||
		target.RunID <= 0 || target.Attempt <= 0 || (!discover && target.JobID <= 0) || (discover && (target.JobID != 0 || target.Attempt != 1)) ||
		target.RunnerID <= 0 || target.RunnerGroupID <= 0 ||
		validateApprovedDispatchIdentity(
			ApprovedDispatchContractV1, target.ApprovedSHA, target.Ref,
		) != nil ||
		!strings.HasPrefix(target.WorkflowPath, ".github/workflows/") ||
		path.Clean(target.WorkflowPath) != target.WorkflowPath ||
		strings.ContainsAny(target.WorkflowPath, "\\\x00\r\n\t?#@") ||
		(!strings.HasSuffix(target.WorkflowPath, ".yml") &&
			!strings.HasSuffix(target.WorkflowPath, ".yaml")) ||
		!exactRunnerObservationLabels(target.Labels, target.Labels) {
		return nil, ErrRunnerObservationRefused
	}
	target.Labels = append([]string(nil), target.Labels...)
	return &AttemptJobObserver{
		binding: binding, target: target, owner: owner, repo: repo,
		resolve: resolve,
		client: &http.Client{
			Transport: transport,
			Timeout:   30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (o *AttemptJobObserver) Observe(ctx context.Context) (AttemptJobObservation, error) {
	refuse := func() (AttemptJobObservation, error) {
		return AttemptJobObservation{}, ErrRunnerObservationRefused
	}
	if o == nil || o.client == nil || o.resolve == nil ||
		ctx == nil || ctx.Err() != nil {
		return refuse()
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	credential, err := o.resolve(work, o.binding)
	if err != nil || credential.binding != o.binding ||
		!strings.EqualFold(credential.organization, o.owner) ||
		strings.TrimSpace(credential.token) == "" ||
		!time.Now().Before(credential.expires) || work.Err() != nil {
		return refuse()
	}
	work, expire := context.WithDeadline(work, credential.expires)
	defer expire()

	endpoint := fmt.Sprintf(
		"%s/repos/%s/%s/actions/runs/%d/attempts/%d",
		defaultGitHubAPIBaseURL, url.PathEscape(o.owner),
		url.PathEscape(o.repo), o.target.RunID, o.target.Attempt,
	)
	body, err := o.read(work, endpoint, credential.token)
	if err != nil {
		return refuse()
	}
	run, err := o.decodeAttemptRun(body)
	if err != nil {
		return refuse()
	}

	body, err = o.read(work, endpoint+"/jobs?per_page=100", credential.token)
	if err != nil {
		return refuse()
	}
	fields, err := runnerObservationObject(body, "total_count", "jobs")
	if err != nil {
		return refuse()
	}
	var total *int
	var jobs []json.RawMessage
	if json.Unmarshal(fields["total_count"], &total) != nil || total == nil ||
		*total < 0 || *total > 100 ||
		json.Unmarshal(fields["jobs"], &jobs) != nil || jobs == nil ||
		len(jobs) != *total {
		return refuse()
	}

	seen := make(map[int64]bool, len(jobs))
	var selected GitHubWorkflowJob
	found := false
	for _, raw := range jobs {
		if _, err := runnerObservationObject(raw, "id", "run_id"); err != nil {
			return refuse()
		}
		var job GitHubWorkflowJob
		if json.Unmarshal(raw, &job) != nil || job.ID <= 0 ||
			job.RunID != o.target.RunID || seen[job.ID] {
			return refuse()
		}
		seen[job.ID] = true
		// A one-job runner must not also be assigned to another listed job.
		if job.ID != o.target.JobID && job.RunnerID == o.target.RunnerID {
			return refuse()
		}
		if job.ID == o.target.JobID {
			if _, err := runnerObservationObject(raw,
				"id", "run_id", "head_sha", "status", "conclusion", "labels",
			); err != nil {
				return refuse()
			}
			selected, found = job, true
		}
	}

	out := AttemptJobObservation{
		RunStatus: run.Status, RunConclusion: run.Conclusion,
	}
	if !found {
		// An early complete page may not yet contain the job.
		if run.Status == "completed" || work.Err() != nil {
			return refuse()
		}
		return out, nil
	}
	if selected.HeadSHA != o.target.ApprovedSHA ||
		!attemptJobState(selected.Status, selected.Conclusion) ||
		!exactRunnerObservationLabels(o.target.Labels, selected.Labels) {
		return refuse()
	}
	out.JobStatus, out.JobConclusion = selected.Status, selected.Conclusion
	if selected.RunnerID == 0 && selected.RunnerGroupID == 0 {
		if selected.Status == "in_progress" ||
			selected.Conclusion == "success" {
			return refuse()
		}
	} else {
		if selected.RunnerID != o.target.RunnerID ||
			selected.RunnerGroupID != o.target.RunnerGroupID {
			return refuse()
		}
		out.Assigned = true
	}
	out.Terminal = run.Status == "completed" && selected.Status == "completed"
	out.VerifiedSuccess = out.Terminal && out.Assigned &&
		run.Conclusion == "success" && selected.Conclusion == "success"
	if work.Err() != nil || !time.Now().Before(credential.expires) {
		return refuse()
	}
	return out, nil
}

func attemptJobWorkflowPath(observed string, target AttemptJobTarget) bool {
	p, suffix, hasSuffix := strings.Cut(observed, "@")
	if p != target.WorkflowPath {
		return false
	}
	return !hasSuffix || suffix == target.Ref ||
		suffix == strings.TrimPrefix(target.Ref, "refs/heads/") ||
		suffix == target.ApprovedSHA
}

func attemptJobState(status, conclusion string) bool {
	if status != "completed" {
		switch status {
		case "queued", "requested", "waiting", "pending", "in_progress":
			return conclusion == ""
		default:
			return false
		}
	}
	switch conclusion {
	case "success", "failure", "neutral", "cancelled", "skipped",
		"timed_out", "action_required", "stale", "startup_failure":
		return true
	default:
		return false
	}
}

func (o *AttemptJobObserver) read(
	ctx context.Context, endpoint, token string,
) ([]byte, error) {
	return readAttemptJobObservation(ctx, o.client, endpoint, token)
}

func readAttemptJobObservation(ctx context.Context, client *http.Client, endpoint, token string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, ErrRunnerObservationRefused
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	resp, err := client.Do(req)
	if err != nil || resp == nil || resp.Body == nil {
		return nil, ErrRunnerObservationRefused
	}
	if resp.StatusCode != http.StatusOK ||
		len(resp.Header.Values("Link")) != 0 ||
		resp.ContentLength > maxApprovedDispatchResponseBytes {
		_ = resp.Body.Close()
		return nil, ErrRunnerObservationRefused
	}
	body, readErr := io.ReadAll(io.LimitReader(
		resp.Body, maxApprovedDispatchResponseBytes+1,
	))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil || ctx.Err() != nil ||
		len(body) > maxApprovedDispatchResponseBytes ||
		!utf8.Valid(body) || !approvedUniqueJSON(body) {
		return nil, ErrRunnerObservationRefused
	}
	return body, nil
}

func (o *AttemptJobObserver) decodeAttemptRun(body []byte) (GitHubWorkflowRun, error) {
	fields, err := runnerObservationObject(body,
		"id", "repository", "head_repository", "workflow_id", "event",
		"run_attempt", "path", "head_branch", "head_sha",
		"status", "conclusion",
	)
	if err != nil {
		return GitHubWorkflowRun{}, ErrRunnerObservationRefused
	}
	for _, key := range []string{"repository", "head_repository"} {
		if _, err := runnerObservationObject(fields[key], "id"); err != nil {
			return GitHubWorkflowRun{}, ErrRunnerObservationRefused
		}
	}
	var run GitHubWorkflowRun
	if json.Unmarshal(body, &run) != nil ||
		run.ID != o.target.RunID ||
		run.Repository.ID != o.target.RepositoryID ||
		run.HeadRepository.ID != o.target.RepositoryID ||
		run.WorkflowID != o.target.WorkflowID ||
		run.RunAttempt != o.target.Attempt ||
		run.Event != "workflow_dispatch" ||
		run.HeadSHA != o.target.ApprovedSHA ||
		run.HeadBranch != strings.TrimPrefix(o.target.Ref, "refs/heads/") ||
		!attemptJobWorkflowPath(run.Path, o.target) ||
		!attemptJobState(run.Status, run.Conclusion) {
		return GitHubWorkflowRun{}, ErrRunnerObservationRefused
	}

	return run, nil
}
