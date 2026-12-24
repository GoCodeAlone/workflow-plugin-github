package runnerapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// ObservedRunnerAssignment records GitHub's assignment tuple, not Compute
// ownership or authority over any runner.
type ObservedRunnerAssignment struct {
	RunnerID        int64
	RunnerGroupID   int64
	RunnerName      string
	RunnerGroupName string
}

// HistoricalAttemptJobObservation describes an exact admitted job attempt at
// read time. A nil Assignment is an explicitly observed zero/empty tuple;
// Terminal describes only the job's external state, even if unassigned.
// Neither proves local execution, non-execution, billability or custody.
type HistoricalAttemptJobObservation struct {
	Target        QueuedJobTarget
	RunStatus     string
	RunConclusion string
	JobStatus     string
	JobConclusion string
	Terminal      bool
	Assignment    *ObservedRunnerAssignment
	ObservedAt    time.Time
}

// HistoricalAttemptJobObserver does not require a runner ID. This makes it
// suitable for prelease and pre-JIT reconciliation without inventing an
// operation or runner. The host alone decides whether another runner owns
// an assignment and whether its own canonical work can safely settle.
type HistoricalAttemptJobObserver struct{ queue *QueuedJobObserver }

func NewHistoricalAttemptJobObserver(binding InstallationBinding, target QueuedJobTarget, resolve InstallationCredentialResolver, transport http.RoundTripper) (*HistoricalAttemptJobObserver, error) {
	q, err := NewQueuedJobObserver(binding, target, resolve, transport)
	if err != nil {
		return nil, err
	}
	return &HistoricalAttemptJobObserver{queue: q}, nil
}

// Observe reads the durably identified historical attempt (not the latest
// run), a complete bounded page of its jobs, then that same attempt again.
// Any identity/state change, missing/partial assignment or incomplete
// evidence returns a zero observation. The read-only transport is shared
// with queued discovery; no runner or workflow mutation is performed.
func (o *HistoricalAttemptJobObserver) Observe(ctx context.Context) (HistoricalAttemptJobObservation, error) {
	if o == nil || o.queue == nil || ctx == nil {
		return HistoricalAttemptJobObservation{}, ErrRunnerObservationRefused
	}
	if err := ctx.Err(); err != nil {
		return HistoricalAttemptJobObservation{}, err
	}
	q := o.queue
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cred, err := q.resolveScoped(work)
	if err != nil {
		if work.Err() != nil {
			return HistoricalAttemptJobObservation{}, work.Err()
		}
		return HistoricalAttemptJobObservation{}, ErrQueuedDemandUnavailable
	}
	work, expire := context.WithDeadline(work, cred.expires)
	defer expire()
	target := q.target
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d/attempts/%d", defaultGitHubAPIBaseURL, url.PathEscape(q.owner), url.PathEscape(q.repo), target.RunID, target.Attempt)
	readRun := func() (GitHubWorkflowRun, error) {
		raw, err := readStrictGitHubObservation(work, q.client, endpoint, cred.token)
		if err != nil {
			return GitHubWorkflowRun{}, err
		}
		run, ok := q.decodeRunIdentity(raw)
		if !ok || !attemptJobState(run.Status, run.Conclusion) {
			return GitHubWorkflowRun{}, ErrRunnerObservationRefused
		}
		return run, nil
	}
	before, err := readRun()
	if err != nil {
		return HistoricalAttemptJobObservation{}, err
	}
	raw, err := readStrictGitHubObservation(work, q.client, endpoint+"/jobs?per_page=100", cred.token)
	if err != nil {
		return HistoricalAttemptJobObservation{}, err
	}
	job, err := selectHistoricalAttemptJob(raw, target)
	if err != nil {
		return HistoricalAttemptJobObservation{}, err
	}
	assign, ok := historicalAssignment(job)
	if !ok || (assign == nil && (job.Status == "in_progress" || job.Conclusion == "success")) ||
		(before.Status == "completed" && job.Status != "completed") ||
		(before.Status == "queued" && (job.Status == "completed" || job.Status == "in_progress")) {
		return HistoricalAttemptJobObservation{}, ErrRunnerObservationRefused
	}
	after, err := readRun()
	if err != nil {
		return HistoricalAttemptJobObservation{}, err
	}
	if before.Status != after.Status || before.Conclusion != after.Conclusion {
		return HistoricalAttemptJobObservation{}, ErrRunnerObservationRefused
	}
	if err := work.Err(); err != nil {
		return HistoricalAttemptJobObservation{}, err
	}
	if !time.Now().Before(cred.expires) {
		return HistoricalAttemptJobObservation{}, ErrQueuedDemandUnavailable
	}
	target.Labels = slices.Clone(target.Labels)
	return HistoricalAttemptJobObservation{Target: target, RunStatus: after.Status, RunConclusion: after.Conclusion,
		JobStatus: job.Status, JobConclusion: job.Conclusion, Terminal: job.Status == "completed", Assignment: assign, ObservedAt: time.Now()}, nil
}

func selectHistoricalAttemptJob(raw []byte, target QueuedJobTarget) (GitHubWorkflowJob, error) {
	jobs, err := completeQueuedInventory(raw, "jobs", 100)
	if err != nil {
		return GitHubWorkflowJob{}, err
	}
	seen := map[int64]bool{}
	var selected GitHubWorkflowJob
	for _, record := range jobs {
		// Sibling identities must be unambiguous. We don't claim anything about
		// their assignment/custody and therefore don't require their runner tuple.
		if _, err := runnerObservationObject(record, "id", "run_id"); err != nil {
			return GitHubWorkflowJob{}, ErrRunnerObservationRefused
		}
		var identity struct {
			ID      int64  `json:"id"`
			RunID   int64  `json:"run_id"`
			Attempt *int64 `json:"run_attempt"`
		}
		if json.Unmarshal(record, &identity) != nil || identity.ID <= 0 || identity.RunID != target.RunID || seen[identity.ID] ||
			(identity.Attempt != nil && *identity.Attempt != target.Attempt) {
			return GitHubWorkflowJob{}, ErrRunnerObservationRefused
		}
		seen[identity.ID] = true
		if identity.ID != target.JobID {
			continue
		}
		job, ok := decodeObservedAttemptJob(record, target)
		if !ok || !exactRunnerObservationLabels(target.Labels, job.Labels) {
			return GitHubWorkflowJob{}, ErrRunnerObservationRefused
		}
		selected = job
	}
	if selected.ID != target.JobID {
		return GitHubWorkflowJob{}, ErrRunnerObservationRefused
	}
	return selected, nil
}

func historicalAssignment(job GitHubWorkflowJob) (*ObservedRunnerAssignment, bool) {
	if job.RunnerID == 0 && job.RunnerGroupID == 0 && job.RunnerName == "" && job.RunnerGroupName == "" {
		return nil, true
	}
	validName := func(name string) bool {
		return utf8.ValidString(name) && approvedStringLength(name, 1, 256) && strings.TrimSpace(name) == name && !strings.ContainsAny(name, "\x00\r\n\t")
	}
	if job.RunnerID <= 0 || job.RunnerGroupID <= 0 || !validName(job.RunnerName) || !validName(job.RunnerGroupName) {
		return nil, false
	}
	return &ObservedRunnerAssignment{RunnerID: job.RunnerID, RunnerName: job.RunnerName, RunnerGroupID: job.RunnerGroupID, RunnerGroupName: job.RunnerGroupName}, true
}
