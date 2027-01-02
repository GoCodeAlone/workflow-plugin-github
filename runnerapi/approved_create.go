package runnerapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

var (
	ErrApprovedCreateRefused = errors.New("approved runner creation refused")
	ErrApprovedCreateUnknown = errors.New("runner creation outcome requires reconciliation")
)

type InstallationBinding struct {
	AppID          int64
	AccountID      int64
	InstallationID int64
	Generation     int64
	CredentialRef  string
}

func (b InstallationBinding) valid() bool {
	return b.AppID > 0 && b.AccountID > 0 && b.InstallationID > 0 &&
		b.Generation > 0 && strings.TrimSpace(b.CredentialRef) != ""
}

// The resolver owns credential custody and independently verifies the numeric
// installation binding. No token is accepted in the approved target request.
type InstallationCredential struct {
	binding      InstallationBinding
	organization string
	token        string
	expires      time.Time
	scope        *installationCredentialScope
}

// Scope is populated only by the approved resolver after verifying GitHub's exact selected repository and permission receipt.
type installationCredentialScope struct {
	repositoryIDs []int64
	actionsRead   bool
	contentsRead  bool
	runnersRead   bool
	runnersWrite  bool
	allGrantsRead bool // only the exact approved installation exchange establishes this
}

func NewInstallationCredential(
	binding InstallationBinding, organization, token string, expires time.Time,
) (InstallationCredential, error) {
	org, err := parseOrganization(organization)
	if err != nil || !binding.valid() || strings.TrimSpace(token) == "" || expires.IsZero() {
		return InstallationCredential{}, ErrApprovedCreateRefused
	}
	return InstallationCredential{binding: binding, organization: org, token: token, expires: expires}, nil
}

func (InstallationCredential) String() string   { return "[installation credential]" }
func (InstallationCredential) GoString() string { return "[installation credential]" }

type InstallationCredentialResolver func(
	context.Context, InstallationBinding,
) (InstallationCredential, error)

type ApprovedCreateResult struct {
	RunnerID         int64
	RunnerName       string
	EncodedJITConfig string `json:"-"`
}

func (ApprovedCreateResult) String() string   { return "[approved create result]" }
func (ApprovedCreateResult) GoString() string { return "[approved create result]" }

// ApprovedCreate is single-use, including when preflight fails.
// It provides no durable admission, retries, ACK handling or cleanup authority.
// The caller must commit its durable attempt before calling Create.
type ApprovedCreate struct {
	used    atomic.Bool
	binding InstallationBinding
	target  GitHubRunnerProviderPreflightRequest
	resolve InstallationCredentialResolver
	client  GitHubRunnerClient
}

// The production endpoint is fixed. An injected transport is trusted process
// configuration, not caller input. Existing CLI constructors remain unchanged.
func NewApprovedCreate(
	binding InstallationBinding,
	target GitHubRunnerProviderPreflightRequest,
	resolve InstallationCredentialResolver,
	transport http.RoundTripper,
) (*ApprovedCreate, error) {
	if !binding.valid() || resolve == nil || transport == nil ||
		target.DispatchContract != ApprovedDispatchContractV1 {
		return nil, ErrApprovedCreateRefused
	}
	if validateApprovedDispatchPreflight(target, nil) != nil ||
		validateJITRunnerIdentity(
			target.Workflow, target.Ref, target.RunnerName,
			target.RunnerGroup, target.Labels,
		) != nil {
		return nil, ErrApprovedCreateRefused
	}
	organization, err := parseOrganization(target.Organization)
	if err != nil {
		return nil, ErrApprovedCreateRefused
	}
	owner, _, _, err := parseRepository(target.Repository)
	if err != nil || !strings.EqualFold(owner, organization) {
		return nil, ErrApprovedCreateRefused
	}
	target.Labels = append([]string(nil), target.Labels...)
	return &ApprovedCreate{
		binding: binding, target: target, resolve: resolve,
		client: &httpGitHubRunnerClient{
			baseURL: defaultGitHubAPIBaseURL,
			httpClient: &http.Client{
				Transport: transport,
				Timeout:   30 * time.Second,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				},
			},
		},
	}, nil
}

func (c *ApprovedCreate) Create(ctx context.Context) (ApprovedCreateResult, error) {
	if c == nil || c.resolve == nil || c.client == nil || ctx == nil || ctx.Err() != nil ||
		!c.used.CompareAndSwap(false, true) {
		return ApprovedCreateResult{}, ErrApprovedCreateRefused
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	credential, err := c.resolve(ctx, c.binding)
	if err != nil || credential.binding != c.binding || !strings.EqualFold(credential.organization, c.target.Organization) ||
		strings.TrimSpace(credential.token) == "" ||
		!time.Now().Before(credential.expires) || ctx.Err() != nil {
		return ApprovedCreateResult{}, ErrApprovedCreateRefused
	}

	// A copy prevents a transport implementation from changing the pinned labels.
	request := c.target
	request.Labels = append([]string(nil), c.target.Labels...)
	preflight, err := c.client.PreflightOrg(ctx, request, credential.token)
	if err != nil ||
		!preflight.ActionsEnabled || !preflight.SelfHostedAllowed ||
		preflight.RunnerGroupID <= 0 ||
		strings.TrimSpace(preflight.ResolvedWorkflowPath) == "" ||
		!isFullGitSHA(preflight.ResolvedRefSHA) ||
		len(preflight.ConflictingLabels) != 0 ||
		validateApprovedDispatchPreflight(c.target, &preflight) != nil ||
		ctx.Err() != nil || !time.Now().Before(credential.expires) {
		return ApprovedCreateResult{}, ErrApprovedCreateRefused
	}

	result, err := c.client.GenerateOrgJITConfig(ctx, GitHubRunnerJITConfigRequest{
		Organization:  c.target.Organization,
		RunnerName:    c.target.RunnerName,
		RunnerGroupID: preflight.RunnerGroupID,
		Labels:        append([]string(nil), c.target.Labels...),
	}, credential.token)
	if err != nil || ctx.Err() != nil || !time.Now().Before(credential.expires) {
		// A known numeric ID can support later reconciliation, but never worker
		// start or deletion based only on the returned name. Lost replies cannot
		// recover encoded JIT configuration through list/get.
		return ApprovedCreateResult{
			RunnerID: result.RunnerID, RunnerName: result.RunnerName,
		}, ErrApprovedCreateUnknown
	}
	return ApprovedCreateResult{
		RunnerID: result.RunnerID, RunnerName: result.RunnerName,
		EncodedJITConfig: result.EncodedJITConfig,
	}, nil
}
