package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	// ErrQueuedDemandAbsent means a complete bounded observation found no matching
	// queued, unassigned job. It is not evidence that an earlier job was canceled.
	ErrQueuedDemandAbsent      = errors.New("no eligible queued job observed")
	ErrQueuedDemandAmbiguous   = errors.New("multiple eligible queued jobs observed")
	ErrQueuedDemandIncomplete  = errors.New("queued demand observation incomplete")
	ErrQueuedDemandUncertain   = errors.New("queued demand observation uncertain")
	ErrQueuedDemandUnavailable = errors.New("queued demand observation unavailable")
	ErrQueuedDemandRateLimited = errors.New("queued demand observation rate limited")
)

// A scan is limited to four exact filtered run inventories (or five census
// status inventories), at most twenty distinct active runs and one complete
// exact-attempt jobs inventory per run. Partial pages are never traversed.
const maxQueuedDiscoveryRuns = 20

// QueuedDemandScope is reviewed provider configuration, not webhook or job
// input. It describes a single repository/workflow/ref and exact job label
// profile. Group-wide eligibility and capacity decisions belong to the host.
type QueuedDemandScope struct {
	Repository   string
	RepositoryID int64
	Workflow     ManagedRunnerWorkflow
	Labels       []string
}

type QueuedDemandDiscovery struct {
	binding     InstallationBinding
	scope       QueuedDemandScope
	owner, repo string
	resolve     InstallationCredentialResolver
	client      *http.Client
}

// NewQueuedDemandDiscovery accepts only the existing trusted App installation
// resolver and transport. Discovery does not authorize creation/registration.
func NewQueuedDemandDiscovery(binding InstallationBinding, scope QueuedDemandScope, resolve InstallationCredentialResolver, transport http.RoundTripper) (*QueuedDemandDiscovery, error) {
	w := scope.Workflow
	if !binding.valid() || resolve == nil || transport == nil ||
		!validQueuedJobScope(scope.Repository, scope.RepositoryID, w.WorkflowID, w.Path, w.Ref, scope.Labels) {
		return nil, ErrQueuedDemandUncertain
	}
	scope.Labels = slices.Clone(scope.Labels)
	for i, l := range scope.Labels {
		scope.Labels[i] = runnerObservationLabelKey(l)
	}
	slices.Sort(scope.Labels)
	if !slices.Contains(scope.Labels, "self-hosted") {
		return nil, ErrQueuedDemandUncertain
	}
	owner, repo, _, _ := parseRepository(scope.Repository)
	return &QueuedDemandDiscovery{binding: binding, scope: scope, owner: owner, repo: repo, resolve: resolve,
		client: &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// Discover returns exactly one candidate or a typed refusal with zero result.
// It uses the same strict run identity and job checks as QueuedJobObserver.
// A successful observation is not an atomic GitHub snapshot, reservation,
// authorization to register a runner, or evidence of actual job assignment.
func (d *QueuedDemandDiscovery) Discover(ctx context.Context) (QueuedJobObservation, error) {
	return d.discover(ctx, nil)
}

// VerifySingleCompatible performs a conservative census of one reviewed workflow
// before committing the already-discovered managed demand. It counts every
// currently queued unassigned job whose labels are a subset of the *actual*
// compiled registration inventory, including the registration-only runner name.
// Only the exact compiled job may be returned. Unknown, partial or competing
// evidence refuses admission. This is not a reservation or a group-policy check;
// the caller must separately verify an exclusive approved group/workflow scope
// and actual assignment.
func (d *QueuedDemandDiscovery) VerifySingleCompatible(ctx context.Context, rawManagedInput []byte) (QueuedJobObservation, error) {
	if d == nil {
		return QueuedJobObservation{}, ErrQueuedDemandUncertain
	}
	compiled, err := CompileManagedQueuedWorkflowInput(rawManagedInput)
	if err != nil {
		return QueuedJobObservation{}, ErrQueuedDemandUncertain
	}
	want := compiled.Target
	w := d.scope.Workflow
	if !strings.EqualFold(want.Repository, d.scope.Repository) || want.RepositoryID != d.scope.RepositoryID ||
		want.WorkflowID != w.WorkflowID || want.WorkflowPath != w.Path || want.Ref != w.Ref ||
		!exactRunnerObservationLabels(want.Labels, d.scope.Labels) {
		return QueuedJobObservation{}, ErrQueuedDemandUncertain
	}
	observed, err := d.discover(ctx, compiled.Spec.Labels)
	if err != nil {
		return QueuedJobObservation{}, err
	}
	got := observed.Target
	if got.RunID != want.RunID || got.Attempt != want.Attempt || got.JobID != want.JobID ||
		got.HeadSHA != want.HeadSHA || got.Event != want.Event {
		return QueuedJobObservation{}, ErrQueuedDemandUncertain
	}
	return observed, nil
}

func (d *QueuedDemandDiscovery) discover(ctx context.Context, registeredLabels []string) (QueuedJobObservation, error) {
	if d == nil || d.client == nil || d.resolve == nil || ctx == nil {
		return QueuedJobObservation{}, ErrQueuedDemandUncertain
	}
	if err := ctx.Err(); err != nil {
		return QueuedJobObservation{}, err
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// Reuse the exact scoped reader's credential check. No instruction or
	// credential material comes from the job.
	cred, err := resolveQueuedObservationScope(work, d.binding, d.owner, d.scope.RepositoryID, d.resolve)
	if err != nil {
		if work.Err() != nil {
			return QueuedJobObservation{}, work.Err()
		}
		return QueuedJobObservation{}, ErrQueuedDemandUnavailable
	}
	work, expire := context.WithDeadline(work, cred.expires)
	defer expire()
	base := fmt.Sprintf("%s/repos/%s/%s/actions", defaultGitHubAPIBaseURL, url.PathEscape(d.owner), url.PathEscape(d.repo))
	targets, err := d.activeRuns(work, base, cred.token, registeredLabels != nil)
	if err != nil {
		return QueuedJobObservation{}, err
	}
	var result QueuedJobObservation
	count := 0
	seenJobs := map[int64]bool{}
	for _, target := range targets {
		observation, n, err := d.scanAttempt(work, base, cred.token, target, seenJobs, registeredLabels)
		if err != nil {
			return QueuedJobObservation{}, err
		}
		if n == 1 {
			result = observation
		}
		count += n
	}
	if err := work.Err(); err != nil {
		return QueuedJobObservation{}, err
	}
	if !time.Now().Before(cred.expires) {
		return QueuedJobObservation{}, ErrQueuedDemandUnavailable
	}
	switch count {
	case 0:
		return QueuedJobObservation{}, ErrQueuedDemandAbsent
	case 1:
		if result.ObservedAt.IsZero() {
			return QueuedJobObservation{}, ErrQueuedDemandAbsent
		}
		return result, nil
	default:
		return QueuedJobObservation{}, ErrQueuedDemandAmbiguous
	}
}

// A fixed endpoint and known query filters avoid untrusted pagination URLs and
// unbounded history scans. A duplicate run across pages/statuses is a moving
// inventory, not proof of completeness.
func (d *QueuedDemandDiscovery) activeRuns(ctx context.Context, base, token string, census bool) ([]QueuedJobTarget, error) {
	var targets []QueuedJobTarget
	seen := map[int64]bool{}
	events := []string{"push", "workflow_dispatch"}
	statuses := []string{"queued", "in_progress"}
	if census {
		// Never hide competing runs behind the desired branch/event filters.
		// Other nonterminal states cannot establish present eligibility and
		// are refused if present, rather than silently omitted.
		events = []string{""}
		statuses = append(statuses, "requested", "waiting", "pending")
	}
	for _, event := range events {
		for _, status := range statuses {
			q := url.Values{"status": {status}, "per_page": {strconv.Itoa(maxQueuedDiscoveryRuns)}}
			if !census {
				q.Set("branch", strings.TrimPrefix(d.scope.Workflow.Ref, "refs/heads/"))
				q.Set("event", event)
			}
			endpoint := fmt.Sprintf("%s/workflows/%d/runs?%s", base, d.scope.Workflow.WorkflowID, q.Encode())
			raw, err := readStrictGitHubObservation(ctx, d.client, endpoint, token)
			if err != nil {
				return nil, err
			}
			runs, err := completeQueuedInventory(raw, "workflow_runs", maxQueuedDiscoveryRuns)
			if err != nil {
				return nil, err
			}
			if census && status != "queued" && status != "in_progress" && len(runs) > 0 {
				return nil, ErrQueuedDemandUncertain
			}
			if len(targets)+len(runs) > maxQueuedDiscoveryRuns {
				return nil, ErrQueuedDemandIncomplete
			}
			for _, run := range runs {
				var identity GitHubWorkflowRun
				if json.Unmarshal(run, &identity) != nil || identity.ID <= 0 || identity.RunAttempt <= 0 ||
					(!census && identity.Event != event) || (census && identity.Event != "push" && identity.Event != "workflow_dispatch") || identity.Status != status || identity.Conclusion != "" ||
					!isFullGitSHA(identity.HeadSHA) || identity.HeadSHA != strings.ToLower(identity.HeadSHA) || seen[identity.ID] {
					return nil, ErrQueuedDemandUncertain
				}
				target := QueuedJobTarget{Repository: d.scope.Repository, RepositoryID: d.scope.RepositoryID, WorkflowID: d.scope.Workflow.WorkflowID,
					WorkflowPath: d.scope.Workflow.Path, Ref: d.scope.Workflow.Ref, Event: identity.Event, HeadSHA: identity.HeadSHA, RunID: identity.ID, Attempt: identity.RunAttempt, Labels: d.scope.Labels}
				observer := QueuedJobObserver{binding: d.binding, target: target}
				if !observer.matchesActiveRun(run) {
					return nil, ErrQueuedDemandUncertain
				}
				seen[identity.ID] = true
				targets = append(targets, target)
			}
		}
	}
	return targets, nil
}

func (d *QueuedDemandDiscovery) scanAttempt(ctx context.Context, base, token string, target QueuedJobTarget, seenJobs map[int64]bool, registeredLabels []string) (QueuedJobObservation, int, error) {
	endpoint := fmt.Sprintf("%s/runs/%d", base, target.RunID)
	observer := QueuedJobObserver{binding: d.binding, target: target}
	verifyRun := func() error {
		raw, err := readStrictGitHubObservation(ctx, d.client, endpoint, token)
		if err != nil {
			return err
		}
		if !observer.matchesActiveRun(raw) {
			return ErrQueuedDemandUncertain
		}
		return nil
	}
	if err := verifyRun(); err != nil {
		return QueuedJobObservation{}, 0, err
	}
	raw, err := readStrictGitHubObservation(ctx, d.client, fmt.Sprintf("%s/attempts/%d/jobs?per_page=100", endpoint, target.Attempt), token)
	if err != nil {
		return QueuedJobObservation{}, 0, err
	}
	jobs, err := completeQueuedInventory(raw, "jobs", 100)
	if err != nil {
		return QueuedJobObservation{}, 0, err
	}
	count := 0
	for _, record := range jobs {
		job, ok := decodeObservedAttemptJob(record, target)
		if !ok || seenJobs[job.ID] {
			return QueuedJobObservation{}, 0, ErrQueuedDemandUncertain
		}
		seenJobs[job.ID] = true
		// In census mode any queued job that can match the actual registration
		// inventory competes with the requested exact profile. The strict job
		// decoder has already rejected missing/empty/duplicate labels.
		exact := exactRunnerObservationLabels(target.Labels, job.Labels)
		compatible := exact
		if registeredLabels != nil {
			// ASCII folding cannot prove that other characters are disjoint
			// from GitHub's case-insensitive scheduler. Check all labels first,
			// even when an earlier label is clearly incompatible.
			if job.Status != "completed" {
				for _, label := range job.Labels {
					for i := 0; i < len(label); i++ {
						if label[i] < 0x20 || label[i] > 0x7e {
							return QueuedJobObservation{}, 0, ErrQueuedDemandUncertain
						}
					}
				}
			}
			compatible = true
			for _, label := range job.Labels {
				if !slices.ContainsFunc(registeredLabels, func(registered string) bool {
					return runnerObservationLabelKey(registered) == runnerObservationLabelKey(label)
				}) {
					compatible = false
					break
				}
			}
		}
		if compatible {
			if job.Status == "queued" && !knownQueuedJobAssignment(job) {
				return QueuedJobObservation{}, 0, ErrQueuedDemandUncertain
			}
			if registeredLabels != nil {
				// A compatible job in an intermediate state may imminently
				// become queued. Refuse an unsupported or contradictory snapshot.
				switch job.Status {
				case "requested", "waiting", "pending":
					return QueuedJobObservation{}, 0, ErrQueuedDemandUncertain
				case "in_progress", "completed":
					if !knownQueuedJobAssignment(job) || ((job.Status == "in_progress" || job.Conclusion == "success") && job.RunnerID == 0) {
						return QueuedJobObservation{}, 0, ErrQueuedDemandUncertain
					}
				}
			}
		}
		if compatible && isQueuedUnassignedJob(job, job.Labels) {
			count++
			if exact {
				target.JobID = job.ID
			}
		}
	}
	if err := verifyRun(); err != nil {
		return QueuedJobObservation{}, 0, err
	}
	if count != 1 || target.JobID == 0 {
		return QueuedJobObservation{}, count, nil
	}
	target.Labels = slices.Clone(target.Labels)
	if !validQueuedJobTarget(target) || !(&QueuedJobObserver{target: target}).matchesQueuedJob(raw) {
		return QueuedJobObservation{}, 0, ErrQueuedDemandUncertain
	}
	return QueuedJobObservation{Target: target, ObservedAt: time.Now()}, count, nil
}

func completeQueuedInventory(raw []byte, key string, limit int) ([]json.RawMessage, error) {
	fields, err := runnerObservationObject(raw, "total_count", key)
	if err != nil {
		return nil, ErrQueuedDemandUncertain
	}
	var total *int
	var rows []json.RawMessage
	if json.Unmarshal(fields["total_count"], &total) != nil || total == nil || *total < 0 || json.Unmarshal(fields[key], &rows) != nil || rows == nil {
		return nil, ErrQueuedDemandUncertain
	}
	if *total > limit || len(rows) != *total {
		return nil, ErrQueuedDemandIncomplete
	}
	return rows, nil
}

// Shared strict GET transport with existing exact-attempt observers. It refuses
// redirect or partial results, bounds response size and rejects ambiguous JSON.
// No response body or credential appears in a returned error.
func readStrictGitHubObservation(ctx context.Context, client *http.Client, endpoint, token string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, ErrQueuedDemandUncertain
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	resp, err := client.Do(req)
	if err != nil || resp == nil || resp.Body == nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrQueuedDemandUnavailable
	}
	if ctx.Err() != nil {
		_ = resp.Body.Close()
		return nil, ctx.Err()
	}
	if resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode == http.StatusForbidden && (resp.Header.Get("X-RateLimit-Remaining") == "0" || resp.Header.Get("Retry-After") != "")) {
		_ = resp.Body.Close()
		return nil, ErrQueuedDemandRateLimited
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, ErrQueuedDemandUnavailable
	}
	if len(resp.Header.Values("Link")) != 0 || resp.ContentLength > maxApprovedDispatchResponseBytes {
		_ = resp.Body.Close()
		return nil, ErrQueuedDemandIncomplete
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxApprovedDispatchResponseBytes+1))
	closeErr := resp.Body.Close()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if len(body) > maxApprovedDispatchResponseBytes {
		return nil, ErrQueuedDemandIncomplete
	}
	if readErr != nil || closeErr != nil || !utf8.Valid(body) || !approvedUniqueJSON(body) {
		return nil, ErrQueuedDemandUncertain
	}
	return body, nil
}

// For a queued job with the approved labels, an assignment is known only
// when the complete tuple is empty or fully present. Other job profiles are
// not candidates and need not have a self-hosted runner-group tuple.
func knownQueuedJobAssignment(job GitHubWorkflowJob) bool {
	return (job.RunnerID == 0 && job.RunnerGroupID == 0 && job.RunnerName == "" && job.RunnerGroupName == "") ||
		(job.RunnerID > 0 && job.RunnerGroupID > 0 && strings.TrimSpace(job.RunnerName) != "" && strings.TrimSpace(job.RunnerGroupName) != "")
}
