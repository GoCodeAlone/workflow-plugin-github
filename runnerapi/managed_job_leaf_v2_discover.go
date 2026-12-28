package runnerapi

import (
	"context"
	"net/http"
	"slices"
	"time"
)

// ManagedJobLeafV2Discovery is a candidate for a later independently
// authorized canonical writer. It has no worker, task, registration name,
// reservation, credential, token or JIT authority.
type ManagedJobLeafV2Discovery struct {
	Target                             QueuedJobTarget
	Slot, BlobID, SHA256, PolicyDigest string
	ObservedAt                         time.Time
}

// DiscoverManagedJobLeafV2 observes one reviewed ordinary main-push lane.
// It uses the same strict reader and frozen policy as selected verification.
// All records must be complete and stable across two successive observations
// before choosing the first queued/unassigned leaf by numeric run/attempt/job.
// No worker or task is selected here. No POST, token issuance or fallback.
func DiscoverManagedJobLeafV2(ctx context.Context, policy ManagedJobLeafV2Policy, credential InstallationCredential, transport http.RoundTripper) (ManagedJobLeafV2Discovery, error) {
	fail := func(err error) (ManagedJobLeafV2Discovery, error) { return ManagedJobLeafV2Discovery{}, err }
	if ctx == nil || transport == nil {
		return fail(ErrQueuedDemandUncertain)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	p, digest, ok := freezeManagedJobLeafV2RoutePolicy(policy)
	if !ok {
		return fail(ErrQueuedDemandUncertain)
	}
	census, err := stableManagedJobLeafV2Census(ctx, p, credential, transport, nil)
	if err != nil {
		return fail(err)
	}
	return finishManagedJobLeafV2Discovery(ctx, p, credential, digest, census)
}

// Only the already-validated stable census enters this private selection
// boundary. Recheck current credential authority after selection, including
// when no eligible leaf exists, so a stale scope cannot certify absence.
func finishManagedJobLeafV2Discovery(ctx context.Context, p ManagedJobLeafV2Policy, credential InstallationCredential, digest string, census []v2CensusAttempt) (ManagedJobLeafV2Discovery, error) {
	fail := func(err error) (ManagedJobLeafV2Discovery, error) { return ManagedJobLeafV2Discovery{}, err }
	// Shared reader sorts unique numeric runs (one attempt per run) and
	// unique numeric job IDs. Only after full equality can a leaf be chosen.
	var candidate ManagedJobLeafV2Discovery
choose:
	for _, attempt := range census {
		for _, job := range attempt.Jobs {
			if job.Status != "queued" || job.Conclusion != "" || job.RunnerID != 0 || job.GroupID != 0 || job.Runner != "" || job.Group != "" {
				continue
			}
			target := managedJobLeafV2RunTarget(p, attempt.Run)
			target.JobID = job.ID
			target.Labels = slices.Clone(job.Labels)
			if !validQueuedJobTarget(target) || target.Event != "push" || p.Slots[job.Slot] != job.Name {
				return fail(ErrQueuedDemandUncertain)
			}
			candidate = ManagedJobLeafV2Discovery{Target: target, Slot: job.Slot, BlobID: p.BlobID, SHA256: p.SHA256, PolicyDigest: digest}
			break choose
		}
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	owner, _, _, _ := parseRepository(p.Repository)
	if !managedJobLeafV2CredentialValid(credential, p, owner) {
		return fail(ErrQueuedDemandUnavailable)
	}
	if candidate.Target.JobID == 0 {
		return fail(ErrQueuedDemandAbsent)
	}
	candidate.ObservedAt = time.Now().UTC()
	return candidate, nil
}
