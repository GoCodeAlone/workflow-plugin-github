package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var ErrInitialJobPending = errors.New("initial job is not assigned")

// InitialJobDiscovery is only for an independently reviewed one-job dispatch
// contract. It requires initial attempt 1 and rejects any observed rerun. It
// returns evidence, never durable authority, success, dispatch or cleanup rights.
type InitialJobDiscovery struct{ observer *AttemptJobObserver }

func NewInitialJobDiscovery(binding InstallationBinding, target AttemptJobTarget, resolve InstallationCredentialResolver, transport http.RoundTripper) (*InitialJobDiscovery, error) {
	o, err := newAttemptJobObserver(binding, target, resolve, transport, true)
	if err != nil {
		return nil, err
	}
	return &InitialJobDiscovery{o}, nil
}

func (d *InitialJobDiscovery) Discover(ctx context.Context) (AttemptJobTarget, error) {
	refuse := func() (AttemptJobTarget, error) { return AttemptJobTarget{}, ErrRunnerObservationRefused }
	if d == nil || d.observer == nil || ctx == nil || ctx.Err() != nil {
		return refuse()
	}
	o := d.observer
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cred, err := o.resolve(work, o.binding)
	if err != nil || cred.binding != o.binding || !strings.EqualFold(cred.organization, o.owner) || strings.TrimSpace(cred.token) == "" || !time.Now().Before(cred.expires) {
		return refuse()
	}
	work, expire := context.WithDeadline(work, cred.expires)
	defer expire()
	base := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d", defaultGitHubAPIBaseURL, url.PathEscape(o.owner), url.PathEscape(o.repo), o.target.RunID)
	current := func() (GitHubWorkflowRun, error) {
		raw, err := o.read(work, base, cred.token)
		if err != nil {
			return GitHubWorkflowRun{}, err
		}
		return o.decodeAttemptRun(raw)
	}
	initial, err := current()
	if err != nil {
		return refuse()
	}
	pending := func() (AttemptJobTarget, error) {
		latest, err := current()
		if err != nil || work.Err() != nil || initial.Status == "completed" || latest.Status == "completed" {
			return refuse()
		}
		return AttemptJobTarget{}, ErrInitialJobPending
	}
	body, err := o.read(work, base+"/attempts/1/jobs?per_page=100", cred.token)
	if err != nil {
		return refuse()
	}
	fields, err := runnerObservationObject(body, "total_count", "jobs")
	if err != nil {
		return refuse()
	}
	var count *int
	var jobs []json.RawMessage
	if json.Unmarshal(fields["total_count"], &count) != nil || count == nil || json.Unmarshal(fields["jobs"], &jobs) != nil || jobs == nil || len(jobs) != *count {
		return refuse()
	}
	if *count == 0 {
		return pending()
	}
	if *count != 1 {
		return refuse()
	}
	if _, err := runnerObservationObject(jobs[0], "id", "run_id", "head_sha", "status", "conclusion", "labels", "runner_id", "runner_group_id"); err != nil {
		return refuse()
	}
	var job GitHubWorkflowJob
	if json.Unmarshal(jobs[0], &job) != nil || job.ID <= 0 || job.RunID != o.target.RunID || job.HeadSHA != o.target.ApprovedSHA || !attemptJobState(job.Status, job.Conclusion) || !exactRunnerObservationLabels(o.target.Labels, job.Labels) {
		return refuse()
	}
	if job.RunnerID == 0 && job.RunnerGroupID == 0 && job.Status != "completed" && job.Status != "in_progress" {
		return pending()
	}
	if job.RunnerID != o.target.RunnerID || job.RunnerGroupID != o.target.RunnerGroupID {
		return refuse()
	}
	target := o.target
	target.JobID = job.ID
	target.Labels = append([]string(nil), target.Labels...)
	// Reuse the exact-attempt run validator without invoking the post-binding
	// observer. The caller must persist this selection before Observe is used.
	rawAttempt, err := o.read(work, base+"/attempts/1", cred.token)
	if err != nil {
		return refuse()
	}
	if _, err := o.decodeAttemptRun(rawAttempt); err != nil {
		return refuse()
	}
	if _, err := current(); err != nil || work.Err() != nil {
		return refuse()
	}

	return target, nil
}
