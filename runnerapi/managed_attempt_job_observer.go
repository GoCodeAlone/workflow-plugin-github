package runnerapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

// ManagedAttemptJobTarget combines the already authorized durable queued job
// identity with the exact runner created and acknowledged for that operation.
// Labels remain the requested scheduling labels, not the registration set.
type ManagedAttemptJobTarget struct {
	QueuedJobTarget
	RunnerID        int64
	RunnerName      string
	RunnerGroupID   int64
	RunnerGroupName string
}

// ManagedAttemptJobObserver corroborates external assignment and job outcome.
// It neither establishes durable ownership nor authorizes runner cleanup.
type ManagedAttemptJobObserver struct {
	queue           *QueuedJobObserver
	runnerID        int64
	runnerName      string
	runnerGroupID   int64
	runnerGroupName string
}

func NewManagedAttemptJobObserver(binding InstallationBinding, target ManagedAttemptJobTarget, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ManagedAttemptJobObserver, error) {
	validName := func(name string) bool {
		return utf8.ValidString(name) && approvedStringLength(name, 1, 256) && strings.TrimSpace(name) == name &&
			!strings.ContainsAny(name, "\x00\r\n\t")
	}
	if target.RunnerID <= 0 || target.RunnerGroupID <= 0 || !validName(target.RunnerName) || !validName(target.RunnerGroupName) {
		return nil, ErrRunnerObservationRefused
	}
	queue, err := NewQueuedJobObserver(binding, target.QueuedJobTarget, resolve, transport)
	if err != nil {
		return nil, err
	}
	return &ManagedAttemptJobObserver{
		queue: queue, runnerID: target.RunnerID, runnerName: target.RunnerName,
		runnerGroupID: target.RunnerGroupID, runnerGroupName: target.RunnerGroupName,
	}, nil
}

// Observe reads the configured historical run attempt, irrespective of the
// latest attempt, then a bounded complete page of that attempt's jobs. Only
// an assigned exact target's completed job is Terminal; an unassigned job,
// including a cancelled one, remains unattributed and cannot settle work.
// Another job's use of this runner, conflicting assignment or ambiguous
// evidence is refused. Success does not require the entire workflow to
// complete successfully. The caller still owns durable CAS and cleanup.
func (o *ManagedAttemptJobObserver) Observe(ctx context.Context) (AttemptJobObservation, error) {
	refuse := func() (AttemptJobObservation, error) { return AttemptJobObservation{}, ErrRunnerObservationRefused }
	if o == nil || o.queue == nil || ctx == nil || ctx.Err() != nil {
		return refuse()
	}
	q := o.queue
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cred, err := q.resolveScoped(work)
	if err != nil {
		return refuse()
	}
	work, expire := context.WithDeadline(work, cred.expires)
	defer expire()
	target := q.target
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d/attempts/%d", defaultGitHubAPIBaseURL, url.PathEscape(q.owner), url.PathEscape(q.repo), target.RunID, target.Attempt)
	body, err := readAttemptJobObservation(work, q.client, endpoint, cred.token)
	if err != nil {
		return refuse()
	}
	run, ok := q.decodeRunIdentity(body)
	if !ok || !attemptJobState(run.Status, run.Conclusion) {
		return refuse()
	}
	body, err = readAttemptJobObservation(work, q.client, endpoint+"/jobs?per_page=100", cred.token)
	if err != nil {
		return refuse()
	}
	selected, ok := o.selectExactJob(body)
	if !ok || (run.Status == "completed" && selected.Status != "completed") ||
		(run.Status == "queued" && selected.Status == "completed") ||
		!attemptJobState(selected.Status, selected.Conclusion) ||
		!exactRunnerObservationLabels(target.Labels, selected.Labels) ||
		work.Err() != nil || !time.Now().Before(cred.expires) {
		return refuse()
	}
	out := AttemptJobObservation{RunStatus: run.Status, RunConclusion: run.Conclusion, JobStatus: selected.Status, JobConclusion: selected.Conclusion}
	if selected.RunnerID == 0 && selected.RunnerGroupID == 0 && selected.RunnerName == "" && selected.RunnerGroupName == "" {
		if selected.Status == "in_progress" || selected.Conclusion == "success" {
			return refuse()
		}
		return out, nil
	}
	if selected.RunnerID != o.runnerID || selected.RunnerName != o.runnerName ||
		selected.RunnerGroupID != o.runnerGroupID || selected.RunnerGroupName != o.runnerGroupName {
		return refuse()
	}
	out.Assigned = true
	out.Terminal = selected.Status == "completed"
	out.VerifiedSuccess = out.Terminal && selected.Conclusion == "success"
	return out, nil
}

func (o *ManagedAttemptJobObserver) selectExactJob(body []byte) (GitHubWorkflowJob, bool) {
	refuse := func() (GitHubWorkflowJob, bool) { return GitHubWorkflowJob{}, false }
	target := o.queue.target
	fields, err := runnerObservationObject(body, "total_count", "jobs")
	if err != nil {
		return refuse()
	}
	var total *int
	var jobs []json.RawMessage
	if json.Unmarshal(fields["total_count"], &total) != nil || total == nil || *total <= 0 || *total > 100 ||
		json.Unmarshal(fields["jobs"], &jobs) != nil || len(jobs) != *total {
		return refuse()
	}
	seen := make(map[int64]bool, len(jobs))
	var selected GitHubWorkflowJob
	for _, raw := range jobs {
		// Require sibling runner identity too: absence is not evidence
		// that the single-use runner was assigned only to the target.
		if _, err := runnerObservationObject(raw, "id", "run_id", "runner_id", "runner_name"); err != nil {
			return refuse()
		}
		var job GitHubWorkflowJob
		var optional struct {
			Attempt *int64  `json:"run_attempt"`
			Branch  *string `json:"head_branch"`
		}
		if json.Unmarshal(raw, &job) != nil || job.ID <= 0 || job.RunID != target.RunID || seen[job.ID] ||
			json.Unmarshal(raw, &optional) != nil || (optional.Attempt != nil && *optional.Attempt != target.Attempt) {
			return refuse()
		}
		seen[job.ID] = true
		if job.ID != target.JobID {
			if job.RunnerID < 0 || (job.RunnerID == 0) != (job.RunnerName == "") ||
				job.RunnerID == o.runnerID || strings.EqualFold(job.RunnerName, o.runnerName) {
				return refuse()
			}
			continue
		}
		if _, err := runnerObservationObject(raw, "head_sha", "head_branch", "status", "conclusion", "labels", "runner_group_id", "runner_group_name"); err != nil ||
			job.HeadSHA != target.HeadSHA || (optional.Branch != nil && *optional.Branch != strings.TrimPrefix(target.Ref, "refs/heads/")) {
			return refuse()
		}
		selected = job
	}
	return selected, selected.ID == target.JobID
}
