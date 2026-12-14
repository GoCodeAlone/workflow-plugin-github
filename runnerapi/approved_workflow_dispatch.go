package runnerapi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

var (
	ErrApprovedDispatchRefused = errors.New("approved dispatch refused")
	ErrApprovedDispatchUnknown = errors.New("dispatch outcome requires reconciliation")
)

// Trusted constructor input, not authority supplied by a worker.
type ApprovedWorkflowTarget struct {
	Repository           string
	Workflow             string
	Ref                  string
	ExpectedWorkflowPath string
	Contract             string
	ApprovedSHA          string
	Inputs               map[string]string
}

type ApprovedWorkflowResult struct {
	RunID            int64
	ValidatedHeadSHA string
	Verified         bool
}

// Single-use, including on refusal. This is not a durable dispatch fence.
// The caller must commit its dispatch attempt before invoking Dispatch.
type ApprovedWorkflowDispatcher struct {
	used    atomic.Bool
	binding InstallationBinding
	target  ApprovedWorkflowTarget
	owner   string
	repo    string
	resolve InstallationCredentialResolver
	client  *httpGitHubRunnerClient
}

func NewApprovedWorkflowDispatcher(
	binding InstallationBinding,
	target ApprovedWorkflowTarget,
	resolve InstallationCredentialResolver,
	transport http.RoundTripper,
) (*ApprovedWorkflowDispatcher, error) {
	owner, repo, _, err := parseRepository(target.Repository)
	if err != nil || !binding.valid() || resolve == nil || transport == nil ||
		strings.TrimSpace(target.Workflow) == "" ||
		target.Workflow != strings.TrimSpace(target.Workflow) ||
		strings.TrimSpace(target.ExpectedWorkflowPath) == "" ||
		target.ExpectedWorkflowPath != strings.TrimSpace(target.ExpectedWorkflowPath) ||
		validateApprovedDispatchIdentity(
			target.Contract, target.ApprovedSHA, target.Ref,
		) != nil {
		return nil, ErrApprovedDispatchRefused
	}
	target.Inputs = maps.Clone(target.Inputs)
	return &ApprovedWorkflowDispatcher{
		binding: binding, target: target,
		owner: owner, repo: repo, resolve: resolve,
		client: &httpGitHubRunnerClient{
			baseURL: defaultGitHubAPIBaseURL,
			httpClient: &http.Client{
				Transport: approvedDispatchEvidenceTransport{base: transport},
				Timeout:   30 * time.Second,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				},
			},
		},
	}, nil
}

func (d *ApprovedWorkflowDispatcher) Dispatch(
	ctx context.Context,
) (ApprovedWorkflowResult, error) {
	if d == nil || d.client == nil || d.resolve == nil ||
		ctx == nil || ctx.Err() != nil ||
		!d.used.CompareAndSwap(false, true) {
		return ApprovedWorkflowResult{}, ErrApprovedDispatchRefused
	}
	work, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	credential, err := d.resolve(work, d.binding)
	if err != nil || credential.binding != d.binding ||
		!strings.EqualFold(credential.organization, d.owner) ||
		strings.TrimSpace(credential.token) == "" ||
		!time.Now().Before(credential.expires) || work.Err() != nil {
		return ApprovedWorkflowResult{}, ErrApprovedDispatchRefused
	}
	work, expire := context.WithDeadline(work, credential.expires)
	defer expire()

	result, err := d.client.DispatchApprovedWorkflow(
		work, d.owner, d.repo,
		d.target.Workflow, d.target.Ref, maps.Clone(d.target.Inputs),
		d.target.ExpectedWorkflowPath, d.target.Contract,
		d.target.ApprovedSHA, credential.token,
	)
	if err != nil || work.Err() != nil ||
		!time.Now().Before(credential.expires) ||
		result.WorkflowRunID <= 0 ||
		result.Verification != "verified" ||
		result.ValidatedHeadSHA != d.target.ApprovedSHA {
		// Preserve only a known numeric identity for reconciliation.
		// The underlying method encompasses preflight and POST: without a
		// separate mutation receipt, conservatively classify errors as unknown.
		out := ApprovedWorkflowResult{}
		if result.WorkflowRunID > 0 {
			out.RunID = result.WorkflowRunID
		}
		return out, ErrApprovedDispatchUnknown
	}
	return ApprovedWorkflowResult{
		RunID:            result.WorkflowRunID,
		ValidatedHeadSHA: result.ValidatedHeadSHA,
		Verified:         true,
	}, nil
}
