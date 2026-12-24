package runnerapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// QueuedJobTarget is supplied by the trusted control plane, not a webhook,
// worker, or arbitrary request. A queue observation is only corroborating
// evidence for that already authorized repository, workflow, ref and head.
type QueuedJobTarget struct {
	Repository   string
	RepositoryID int64
	WorkflowID   int64
	WorkflowPath string
	Event        string
	Ref          string
	HeadSHA      string
	RunID        int64
	Attempt      int64
	JobID        int64
	Labels       []string
}

// QueuedJobObservation records a bounded read-only snapshot. It does not
// authorize registration, allocate a runner group, reserve a job, or ensure
// that GitHub will assign the observed job to a subsequently created runner.
type QueuedJobObservation struct {
	Target     QueuedJobTarget
	ObservedAt time.Time // Observer-local; not a server or database timestamp.
}

type QueuedJobObserver struct {
	binding InstallationBinding
	target  QueuedJobTarget
	owner   string
	repo    string
	resolve InstallationCredentialResolver
	client  *http.Client
}

// NewQueuedJobObserver accepts the same trusted transport and resolver as
// other observers. Verify requires selected-repository scope verified by
// NewApprovedInstallationResolver and Actions read capability; use dedicated
// read-only grants where possible. The supplied transport is not user input.
func NewQueuedJobObserver(binding InstallationBinding, target QueuedJobTarget, resolve InstallationCredentialResolver, transport http.RoundTripper) (*QueuedJobObserver, error) {
	if !binding.valid() || resolve == nil || transport == nil || !validQueuedJobTarget(target) {
		return nil, ErrRunnerObservationRefused
	}
	owner, repo, _, _ := parseRepository(target.Repository)
	target.Labels = slices.Clone(target.Labels)
	return &QueuedJobObserver{
		binding: binding, target: target, owner: owner, repo: repo, resolve: resolve,
		client: &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

// Shared exact identity validation for the observer and managed attach compiler.
func validQueuedJobTarget(target QueuedJobTarget) bool {
	owner, repo, _, err := parseRepository(target.Repository)
	return !(err != nil || target.Repository != owner+"/"+repo || !approvedOrganization.MatchString(owner) ||
		target.RepositoryID <= 0 || target.WorkflowID <= 0 || target.RunID <= 0 || target.Attempt <= 0 || target.JobID <= 0 ||
		(target.Event != "push" && target.Event != "workflow_dispatch") ||
		!validQueuedBranchRef(target.Ref) || !isFullGitSHA(target.HeadSHA) || target.HeadSHA != strings.ToLower(target.HeadSHA) ||
		!strings.HasPrefix(target.WorkflowPath, ".github/workflows/") || path.Clean(target.WorkflowPath) != target.WorkflowPath ||
		strings.ContainsAny(target.WorkflowPath, "\\\x00\r\n\t?#@") ||
		(!strings.HasSuffix(target.WorkflowPath, ".yml") && !strings.HasSuffix(target.WorkflowPath, ".yaml")) ||
		!exactRunnerObservationLabels(target.Labels, target.Labels))
}

// Keep this ordinary branch validation separate from the approved-head pilot's
// intentionally main-only contract. Branch authorization remains with the
// caller; neither a matching ref nor a matching event grants trust.
func validQueuedBranchRef(ref string) bool {
	branch, ok := strings.CutPrefix(ref, "refs/heads/")
	if !ok || branch == "" || len(branch) > 1024 || !utf8.ValidString(branch) ||
		path.Clean(branch) != branch || strings.HasSuffix(branch, ".") ||
		strings.Contains(branch, "..") || strings.Contains(branch, "@{") ||
		strings.ContainsAny(branch, " ~^:?*[\\") {
		return false
	}
	for _, r := range branch {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	for _, part := range strings.Split(branch, "/") {
		if part == "" || strings.HasPrefix(part, ".") || strings.HasSuffix(part, ".lock") {
			return false
		}
	}
	return true
}

// Verify reads the current run, one bounded complete page of exact-attempt
// jobs, and the current run again. No dispatch or runner mutation is performed.
// There is no atomic snapshot across GitHub endpoints: even verified demand
// must be revalidated by the control plane before admission/assignment.
func (o *QueuedJobObserver) Verify(ctx context.Context) (QueuedJobObservation, error) {
	refuse := func() (QueuedJobObservation, error) { return QueuedJobObservation{}, ErrRunnerObservationRefused }
	if o == nil || o.client == nil || o.resolve == nil || ctx == nil || ctx.Err() != nil {
		return refuse()
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cred, err := o.resolveScoped(work)
	if err != nil {
		return refuse()
	}
	work, expire := context.WithDeadline(work, cred.expires)
	defer expire()
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d", defaultGitHubAPIBaseURL, url.PathEscape(o.owner), url.PathEscape(o.repo), o.target.RunID)
	current := func() bool {
		body, err := readAttemptJobObservation(work, o.client, endpoint, cred.token)
		return err == nil && o.matchesActiveRun(body)
	}
	if !current() {
		return refuse()
	}
	body, err := readAttemptJobObservation(work, o.client, fmt.Sprintf("%s/attempts/%d/jobs?per_page=100", endpoint, o.target.Attempt), cred.token)
	if err != nil || !o.matchesQueuedJob(body) || !current() || work.Err() != nil || !time.Now().Before(cred.expires) {
		return refuse()
	}
	target := o.target
	target.Labels = slices.Clone(target.Labels)
	return QueuedJobObservation{Target: target, ObservedAt: time.Now()}, nil
}

func (o *QueuedJobObserver) resolveScoped(ctx context.Context) (InstallationCredential, error) {
	cred, err := o.resolve(ctx, o.binding)
	if err != nil || cred.binding != o.binding || !strings.EqualFold(cred.organization, o.owner) ||
		strings.TrimSpace(cred.token) == "" || !time.Now().Before(cred.expires) || ctx.Err() != nil ||
		cred.scope == nil || !cred.scope.actionsRead || !slices.Contains(cred.scope.repositoryIDs, o.target.RepositoryID) {
		return InstallationCredential{}, ErrRunnerObservationRefused
	}
	return cred, nil
}

func (o *QueuedJobObserver) matchesActiveRun(body []byte) bool {
	run, ok := o.decodeRunIdentity(body)
	return ok && (run.Status == "queued" || run.Status == "in_progress") && run.Conclusion == ""
}

// Identity is shared by current queued-demand and historical exact-attempt
// observations; their state/terminal semantics intentionally differ.
func (o *QueuedJobObserver) decodeRunIdentity(body []byte) (GitHubWorkflowRun, bool) {
	fields, err := runnerObservationObject(body, "id", "repository", "head_repository", "workflow_id", "event", "run_attempt", "path", "head_branch", "head_sha", "status", "conclusion")
	if err != nil {
		return GitHubWorkflowRun{}, false
	}
	for _, key := range []string{"repository", "head_repository"} {
		data, err := runnerObservationObject(fields[key], "id", "full_name", "private", "fork", "owner")
		if err != nil {
			return GitHubWorkflowRun{}, false
		}
		owner, err := runnerObservationObject(data["owner"], "id")
		if err != nil {
			return GitHubWorkflowRun{}, false
		}
		var id, ownerID int64
		var name string
		var private, fork *bool
		if json.Unmarshal(data["id"], &id) != nil || id != o.target.RepositoryID ||
			json.Unmarshal(owner["id"], &ownerID) != nil || ownerID != o.binding.AccountID ||
			json.Unmarshal(data["full_name"], &name) != nil || !strings.EqualFold(name, o.target.Repository) ||
			json.Unmarshal(data["private"], &private) != nil || private == nil || !*private ||
			json.Unmarshal(data["fork"], &fork) != nil || fork == nil || *fork {
			return GitHubWorkflowRun{}, false
		}
	}
	var run GitHubWorkflowRun
	ok := json.Unmarshal(body, &run) == nil && run.ID == o.target.RunID &&
		run.WorkflowID == o.target.WorkflowID && run.RunAttempt == o.target.Attempt && run.Event == o.target.Event &&
		run.HeadSHA == o.target.HeadSHA && run.HeadBranch == strings.TrimPrefix(o.target.Ref, "refs/heads/") &&
		attemptJobWorkflowPath(run.Path, AttemptJobTarget{WorkflowPath: o.target.WorkflowPath, Ref: o.target.Ref, ApprovedSHA: o.target.HeadSHA})
	return run, ok
}

func (o *QueuedJobObserver) matchesQueuedJob(body []byte) bool {
	fields, err := runnerObservationObject(body, "total_count", "jobs")
	if err != nil {
		return false
	}
	var total *int
	var jobs []json.RawMessage
	if json.Unmarshal(fields["total_count"], &total) != nil || total == nil || *total <= 0 || *total > 100 ||
		json.Unmarshal(fields["jobs"], &jobs) != nil || len(jobs) != *total {
		return false
	}
	seen := make(map[int64]bool, len(jobs))
	found := false
	for _, raw := range jobs {
		if _, err := runnerObservationObject(raw, "id", "run_id"); err != nil {
			return false
		}
		var job GitHubWorkflowJob
		if json.Unmarshal(raw, &job) != nil || job.ID <= 0 || job.RunID != o.target.RunID || seen[job.ID] {
			return false
		}
		seen[job.ID] = true
		if job.ID != o.target.JobID {
			continue
		}
		// Required IDs may be null or zero when not yet assigned, but absence
		// is not evidence. A nonempty runner/group name contradicts unassigned.
		if _, err := runnerObservationObject(raw, "id", "run_id", "head_sha", "head_branch", "status", "conclusion", "labels", "runner_id", "runner_group_id", "runner_name", "runner_group_name"); err != nil {
			return false
		}
		if job.HeadSHA != o.target.HeadSHA || job.Status != "queued" || job.Conclusion != "" ||
			job.RunnerID != 0 || job.RunnerGroupID != 0 || job.RunnerName != "" || job.RunnerGroupName != "" ||
			!exactRunnerObservationLabels(o.target.Labels, job.Labels) {
			return false
		}
		// The attempt endpoint scopes all jobs. GitHub documents head_branch
		// as required but nullable, and some representations expose
		// run_attempt; refuse conflicting non-null values.
		var optional struct {
			Attempt *int64  `json:"run_attempt"`
			Branch  *string `json:"head_branch"`
		}
		if json.Unmarshal(raw, &optional) != nil || (optional.Attempt != nil && *optional.Attempt != o.target.Attempt) ||
			(optional.Branch != nil && *optional.Branch != strings.TrimPrefix(o.target.Ref, "refs/heads/")) {
			return false
		}
		found = true
	}
	return found
}
