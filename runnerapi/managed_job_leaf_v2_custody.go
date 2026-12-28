package runnerapi

import (
	"bytes"
	"context"
	"net/http"
	"reflect"
	"slices"
	"sync/atomic"
)

// Same-process, one-use readback only. Not an attempt/registration capability,
// proof of committed CAS, or restart reconciliation. There is no effect path.
// The future canonical Compute caller must separately own durable attempted
// authority, current credential and final census before any actual JIT.
type managedJobLeafV2PostReader func(context.Context, []byte, ManagedJobLeafV2Policy, InstallationCredential, int64) (managedJobLeafV2Inventory, error)

// Bind a successful pre-read internally, with no caller-supplied prior IDs.
// Copies of the returned function share the same consumed flag and detached
// request, policy, credential and inventory. A new function does not prove
// an earlier attempt was absent or settled. Never use as restart authority.
func bindManagedJobLeafV2Inventory(ctx context.Context, raw []byte, policy ManagedJobLeafV2Policy, credential InstallationCredential, transport http.RoundTripper) (managedJobLeafV2PostReader, error) {
	if ctx == nil || transport == nil {
		return nil, ErrQueuedDemandUncertain
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw = bytes.Clone(raw)
	compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
	if err != nil || compiled.Target.Event != "push" {
		return nil, ErrQueuedDemandUncertain
	}
	frozen, digest, ok := freezeManagedJobLeafV2Policy(policy, compiled)
	if !ok {
		return nil, ErrQueuedDemandUncertain
	}
	if credential.scope == nil {
		return nil, ErrQueuedDemandUnavailable
	}
	scope := *credential.scope
	scope.repositoryIDs = slices.Clone(scope.repositoryIDs)
	credential.scope = &scope
	pre, err := observeManagedJobLeafV2Inventory(ctx, raw, frozen, credential, transport, nil, 0)
	if err != nil {
		return nil, err
	}
	if pre.RequestDigest != compiled.RequestDigest || pre.PolicyDigest != digest || pre.ObservedID != 0 || pre.PriorIDs == nil {
		return nil, ErrQueuedDemandUncertain
	}
	var consumed atomic.Bool
	return func(ctx context.Context, currentRaw []byte, currentPolicy ManagedJobLeafV2Policy, currentCredential InstallationCredential, id int64) (managedJobLeafV2Inventory, error) {
		fail := func(err error) (managedJobLeafV2Inventory, error) { return managedJobLeafV2Inventory{}, err }
		// Even unknown, canceled or mismatched readback consumes this local
		// observation. The host's durable unresolved attempt remains separate.
		if !consumed.CompareAndSwap(false, true) || ctx == nil {
			return fail(ErrQueuedDemandUncertain)
		}
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		current, err := CompileManagedQueuedWorkflowInputV2(currentRaw)
		if err != nil || current.RequestDigest != pre.RequestDigest || current.Spec.WorkerID != compiled.Spec.WorkerID || current.Spec.TaskID != compiled.Spec.TaskID {
			return fail(ErrQueuedDemandUncertain)
		}
		_, pd, ok := freezeManagedJobLeafV2Policy(currentPolicy, current)
		if !ok || pd != pre.PolicyDigest || id <= 0 || slices.Contains(pre.PriorIDs, id) {
			return fail(ErrQueuedDemandUncertain)
		}
		if !sameManagedJobLeafV2Credential(credential, currentCredential) {
			return fail(ErrQueuedDemandUnavailable)
		}
		// Use only the frozen pre-request, verified credential and original
		// transport. Post caller cannot swap the source, grant or prior ID set.
		return observeManagedJobLeafV2Inventory(ctx, raw, frozen, credential, transport, pre.PriorIDs, id)
	}, nil
}

func sameManagedJobLeafV2Credential(a, b InstallationCredential) bool {
	return a.binding == b.binding && a.organization == b.organization && a.token == b.token && a.expires.Equal(b.expires) && a.scope != nil && b.scope != nil && reflect.DeepEqual(a.scope, b.scope)
}
