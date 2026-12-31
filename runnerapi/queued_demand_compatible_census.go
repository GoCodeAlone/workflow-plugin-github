package runnerapi

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
)

// ManagedCompatibleDisposition describes a complete compatible-job census,
// not execution authority. Any error returns zero-value evidence.
type ManagedCompatibleDisposition string

const (
	ManagedCompatibleEmpty     ManagedCompatibleDisposition = "empty"
	ManagedCompatibleSelected  ManagedCompatibleDisposition = "selected"
	ManagedCompatibleOther     ManagedCompatibleDisposition = "other"
	ManagedCompatibleAmbiguous ManagedCompatibleDisposition = "ambiguous"
)

// ManagedCompatibleCensus is the complete bounded read-only census for the
// frozen group policy and the actual compiled registration labels. Only
// Selected means exactly one compatible unassigned job and the exact selected
// immutable target. Other means exactly one compatible job, but not that
// target. No disposition is a reservation; provider reads are not atomic.
// Consumers must independently bind the policy/request and oldest observation
// time to current canonical authority and reverify before any external effect.
type ManagedCompatibleCensus struct {
	Disposition     ManagedCompatibleDisposition
	CompatibleCount int
	ScopeCount      int
	PolicyDigest    string
	RequestDigest   string
	ObservedFrom    time.Time
	ObservedAt      time.Time
}

// Share the exact original group credential predicate with Verify. The
// resolver is the existing approved installation authority, not a caller's
// credential, and the complete group repository scope must match exactly.
func (c *ManagedQueuedCreate) resolveManagedGroupCredential(ctx context.Context) (InstallationCredential, bool) {
	credential, err := c.resolve(ctx, c.binding)
	if err != nil || credential.binding != c.binding || !strings.EqualFold(credential.organization, c.policy.Organization) || strings.TrimSpace(credential.token) == "" || !time.Now().Before(credential.expires) || credential.scope == nil || !credential.scope.actionsRead || ctx.Err() != nil {
		return InstallationCredential{}, false
	}
	wantIDs := make([]int64, 0, len(c.policy.Repositories))
	for _, r := range c.policy.Repositories {
		wantIDs = append(wantIDs, r.RepositoryID)
	}
	slices.Sort(wantIDs)
	gotIDs := slices.Clone(credential.scope.repositoryIDs)
	slices.Sort(gotIDs)
	if !slices.Equal(wantIDs, gotIDs) {
		return InstallationCredential{}, false
	}
	return credential, true
}

// CensusCompatible uses the existing approved group policy and actual
// compiled registration inventory, not the legacy per-scope ErrAbsent
// (which may hide a lone compatible non-exact job). It performs only reads
// through the owning provider's strict transport. It does not authorize or
// invoke Create and leaves the legacy Verify/Create behavior unchanged.
//
// This first grouped contract supports multiple distinct repository/workflow
// identities. Multiple approved refs on the same underlying workflow require
// an explicit shared ref-set inventory; conservative refusal is preferable
// to scanning a common run inventory twice or silently skipping an alias.
func (c *ManagedQueuedCreate) CensusCompatible(ctx context.Context) (ManagedCompatibleCensus, error) {
	var zero ManagedCompatibleCensus
	if c == nil || c.resolve == nil || c.reader == nil || ctx == nil {
		return zero, ErrQueuedDemandUncertain
	}
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	compiled, err := CompileManagedQueuedWorkflowInput(c.raw)
	if err != nil {
		return zero, ErrQueuedDemandUncertain
	}

	scopes, err := c.compatibleCensusScopes(compiled)
	if err != nil {
		return zero, err
	}
	work, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	credential, ok := c.resolveManagedGroupCredential(work)
	if !ok {
		return zero, ErrQueuedDemandUnavailable
	}
	return c.censusCompatibleWithCredential(work, compiled, scopes, credential)
}

type scopedCompatibleWorkflow struct {
	base  string
	scope QueuedDemandScope
}

func (c *ManagedQueuedCreate) compatibleCensusScopes(compiled ManagedQueuedWorkflow) ([]scopedCompatibleWorkflow, error) {
	var scopes []scopedCompatibleWorkflow
	seenWorkflows := map[[2]int64]bool{}
	for _, repo := range c.policy.Repositories {
		owner, name, _, err := parseRepository(repo.Repository)
		if err != nil {
			return nil, ErrQueuedDemandUncertain
		}
		base := fmt.Sprintf("%s/repos/%s/%s/actions", defaultGitHubAPIBaseURL, url.PathEscape(owner), url.PathEscape(name))
		for _, workflow := range repo.Workflows {
			k := [2]int64{repo.RepositoryID, workflow.WorkflowID}
			if seenWorkflows[k] {
				return nil, ErrQueuedDemandUncertain
			}
			seenWorkflows[k] = true
			scopes = append(scopes, scopedCompatibleWorkflow{base: base, scope: QueuedDemandScope{
				Repository: repo.Repository, RepositoryID: repo.RepositoryID, Workflow: workflow, Labels: slices.Clone(compiled.Target.Labels),
			}})
		}
	}
	if len(scopes) == 0 || len(scopes) > 100 {
		return nil, ErrQueuedDemandIncomplete
	}
	return scopes, nil
}

// The credential was resolved and validated against the exact frozen group
// by the caller. This helper must not refresh it: the pre-JIT caller also
// uses that same verified credential for its single external mutation.
func (c *ManagedQueuedCreate) censusCompatibleWithCredential(work context.Context, compiled ManagedQueuedWorkflow, scopes []scopedCompatibleWorkflow, credential InstallationCredential) (ManagedCompatibleCensus, error) {
	var zero ManagedCompatibleCensus
	if work.Err() != nil || !time.Now().Before(credential.expires) {
		return zero, ErrQueuedDemandUnavailable
	}
	work, expire := context.WithDeadline(work, credential.expires)
	defer expire()
	from := time.Now().UTC()
	if !c.verifyGroup(work, credential.token) || !c.verifyAllManagedWorkflows(work, credential.token) {
		return zero, ErrQueuedDemandUncertain
	}

	count, runs := 0, 0
	var exact QueuedJobObservation
	seenJobs := map[int64]bool{}
	for _, selected := range scopes {
		discovery := &QueuedDemandDiscovery{binding: c.binding, scope: selected.scope, client: c.reader}
		targets, err := discovery.activeRuns(work, selected.base, credential.token, true)
		if err != nil {
			return zero, err
		}
		// Preserve the existing bounded run budget across the whole group;
		// never return a complete census after silently truncating scopes.
		runs += len(targets)
		if runs > maxQueuedDiscoveryRuns {
			return zero, ErrQueuedDemandIncomplete
		}
		for _, target := range targets {
			observation, compatible, err := discovery.scanAttempt(work, selected.base, credential.token, target, seenJobs, compiled.Spec.Labels)
			if err != nil {
				return zero, err
			}
			count += compatible
			if !observation.ObservedAt.IsZero() {
				exact = observation
			}
		}
	}
	if work.Err() != nil {
		return zero, work.Err()
	}
	// Independently recheck the complete restricted group and all approved
	// workflows; changed or unknown authoritative scope invalidates the count.
	if !c.verifyGroup(work, credential.token) || !c.verifyAllManagedWorkflows(work, credential.token) {
		return zero, ErrQueuedDemandUncertain
	}
	if work.Err() != nil {
		return zero, work.Err()
	}
	now := time.Now().UTC()
	if !now.Before(credential.expires) {
		return zero, ErrQueuedDemandUnavailable
	}
	if now.Before(from) {
		return zero, ErrQueuedDemandUncertain
	}

	disposition := ManagedCompatibleAmbiguous
	if count == 0 {
		disposition = ManagedCompatibleEmpty
	} else if count == 1 {
		disposition = ManagedCompatibleOther
		if !exact.ObservedAt.IsZero() && sameCensusTarget(exact.Target, compiled.Target) {
			disposition = ManagedCompatibleSelected
		}
	}
	return ManagedCompatibleCensus{
		Disposition: disposition, CompatibleCount: count, ScopeCount: len(scopes),
		PolicyDigest: c.policyDigest, RequestDigest: compiled.RequestDigest,
		ObservedFrom: from, ObservedAt: now,
	}, nil
}

func sameCensusTarget(a, b QueuedJobTarget) bool {
	return strings.EqualFold(a.Repository, b.Repository) && a.RepositoryID == b.RepositoryID &&
		a.WorkflowID == b.WorkflowID && a.WorkflowPath == b.WorkflowPath && a.Ref == b.Ref &&
		a.Event == b.Event && a.HeadSHA == b.HeadSHA && a.RunID == b.RunID && a.Attempt == b.Attempt &&
		a.JobID == b.JobID && exactRunnerObservationLabels(a.Labels, b.Labels)
}
