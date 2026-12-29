package runnerapi

import (
	"bytes"
	"context"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// ManagedJobLeafV2Attempt is the exact caller projection of a durable
// attempted operation. Only a trusted canonical caller can establish that
// the attempt committed. This type and this package do not prove a database
// commit, grant enrollment authority, or authorize restart/resumption.
type ManagedJobLeafV2Attempt struct {
	OperationID, Kind, LeaseID, OrgID, PoolID, CredentialID string
	EnrollmentID, BindingID, WorkerID, TaskID               string
	Installation                                            InstallationBinding
	Revision                                                int64
	Nonce, RequestDigest, PolicyDigest                      string
}

// ManagedJobLeafV2Create is one-use within the same live caller, including
// refusal and unknown outcome. Copies share the consumed flag. A new facade
// is not evidence that an earlier durable attempt never issued an effect.
type ManagedJobLeafV2Create struct {
	used      *atomic.Bool
	raw       []byte
	policy    ManagedJobLeafV2Policy
	attempt   ManagedJobLeafV2Attempt
	compiled  ManagedQueuedWorkflowV2
	resolve   InstallationCredentialResolver
	transport http.RoundTripper
	client    *httpGitHubRunnerClient
}

// NewManagedJobLeafV2Create freezes exact caller inputs without provider I/O.
// The caller must construct this projection from the actual canonical
// acquired attempted callback, and invoke Create only within that callback.
// The facade is not a durable CAS, grant issuer, or job reservation.
func NewManagedJobLeafV2Create(raw []byte, policy ManagedJobLeafV2Policy, attempt ManagedJobLeafV2Attempt, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ManagedJobLeafV2Create, error) {
	fail := func() (*ManagedJobLeafV2Create, error) { return nil, ErrApprovedCreateRefused }
	if resolve == nil || transport == nil {
		return fail()
	}
	raw = bytes.Clone(raw)
	compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
	if err != nil || compiled.Target.Event != "push" {
		return fail()
	}
	frozen, digest, ok := freezeManagedJobLeafV2Policy(policy, compiled)
	if !ok || !validManagedJobLeafV2Attempt(attempt, frozen.Binding, compiled, digest) {
		return fail()
	}
	client := &httpGitHubRunnerClient{baseURL: defaultGitHubAPIBaseURL, httpClient: &http.Client{
		Transport:     managedQueuedEvidenceTransport{transport},
		Timeout:       30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	return &ManagedJobLeafV2Create{used: new(atomic.Bool), raw: raw, policy: frozen, attempt: attempt, compiled: compiled, resolve: resolve, transport: transport, client: client}, nil
}

func validManagedJobLeafV2Attempt(a ManagedJobLeafV2Attempt, binding InstallationBinding, compiled ManagedQueuedWorkflowV2, digest string) bool {
	valid := func(v string) bool {
		return utf8.ValidString(v) && approvedStringLength(v, 1, 512) && strings.TrimSpace(v) == v && !strings.ContainsAny(v, "\x00\r\n\t")
	}
	for _, id := range []string{a.OperationID, a.LeaseID, a.OrgID, a.PoolID, a.CredentialID, a.EnrollmentID, a.BindingID, a.WorkerID, a.TaskID, a.Nonce, a.Installation.CredentialRef} {
		if !valid(id) {
			return false
		}
	}
	return a.Kind == "jit-attach" && a.Revision > 0 && a.Installation.valid() && a.Installation == binding &&
		a.CredentialID != binding.CredentialRef && a.WorkerID == compiled.Spec.WorkerID && a.TaskID == compiled.Spec.TaskID &&
		a.RequestDigest == compiled.RequestDigest && a.PolicyDigest == digest
}

// Create consumes the same-live facade before validating the supplied current
// caller projection. Unknown after a possible POST is never retry authority.
// Returned config is ephemeral and still subject to the caller's durable
// outcome record and independent current authorization to disclose it.
func (c *ManagedJobLeafV2Create) Create(ctx context.Context, attempt ManagedJobLeafV2Attempt) (ApprovedCreateResult, error) {
	fail := func() (ApprovedCreateResult, error) { return ApprovedCreateResult{}, ErrApprovedCreateRefused }
	if c == nil || c.used == nil || !c.used.CompareAndSwap(false, true) {
		return fail()
	}
	if ctx == nil || ctx.Err() != nil || attempt != c.attempt {
		return fail()
	}
	work, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	credential, err := c.resolve(work, c.policy.Binding)
	owner, _, _, parseErr := parseRepository(c.policy.Repository)
	if err != nil || parseErr != nil || work.Err() != nil || !managedJobLeafV2CredentialValid(credential, c.policy, owner) || !credential.scope.runnersRead || !credential.scope.runnersWrite {
		return fail()
	}
	// Detach the verified grant; all later observations and the POST use
	// its exact binding, scope, token and expiry, never a fresh resolver.
	scope := *credential.scope
	scope.repositoryIDs = slices.Clone(scope.repositoryIDs)
	credential.scope = &scope
	bounded, expire := context.WithDeadline(work, credential.expires)
	defer expire()

	post, err := bindManagedJobLeafV2Inventory(bounded, c.raw, c.policy, credential, c.transport)
	if err != nil || post == nil {
		return fail()
	}
	verified, err := VerifyManagedJobLeafV2(bounded, c.raw, c.policy, credential, c.transport)
	if err != nil || verified.RequestDigest != c.attempt.RequestDigest || verified.PolicyDigest != c.attempt.PolicyDigest ||
		verified.GroupID != c.policy.GroupID || verified.BlobID != c.policy.BlobID || verified.SHA256 != c.policy.SHA256 ||
		verified.ObservedAt.IsZero() || !reflect.DeepEqual(verified.Target, c.compiled.Target) ||
		bounded.Err() != nil || !managedJobLeafV2CredentialValid(credential, c.policy, owner) || !credential.scope.runnersWrite {
		return fail()
	}
	// The existing strict one-call JIT transport is used with the exact
	// compiled seven registration labels. No fallback or dispatch path.
	result, err := c.client.GenerateOrgJITConfig(bounded, GitHubRunnerJITConfigRequest{
		Organization: c.compiled.Spec.Organization, RunnerName: c.compiled.Spec.RunnerName,
		RunnerGroupID: c.compiled.RunnerGroupID, Labels: slices.Clone(c.compiled.Spec.Labels),
	}, credential.token)
	unknown := func() (ApprovedCreateResult, error) {
		// An exact returned identity is only a same-live hint, not durable
		// reconciliation authority. Never retain opaque configuration here.
		if result.RunnerID > 0 && result.RunnerName == c.compiled.Spec.RunnerName {
			return ApprovedCreateResult{RunnerID: result.RunnerID, RunnerName: result.RunnerName}, ErrApprovedCreateUnknown
		}
		return ApprovedCreateResult{}, ErrApprovedCreateUnknown
	}
	if err != nil || result.RunnerID <= 0 || result.RunnerName != c.compiled.Spec.RunnerName || strings.TrimSpace(result.EncodedJITConfig) == "" ||
		bounded.Err() != nil || !managedJobLeafV2CredentialValid(credential, c.policy, owner) || !credential.scope.runnersWrite {
		return unknown()
	}
	readback, err := post(bounded, c.raw, c.policy, credential, result.RunnerID)
	if err != nil || readback.ObservedID != result.RunnerID || readback.RequestDigest != c.attempt.RequestDigest || readback.PolicyDigest != c.attempt.PolicyDigest ||
		bounded.Err() != nil || !managedJobLeafV2CredentialValid(credential, c.policy, owner) || !credential.scope.runnersWrite {
		return unknown()
	}
	return ApprovedCreateResult{RunnerID: result.RunnerID, RunnerName: result.RunnerName, EncodedJITConfig: result.EncodedJITConfig}, nil
}
