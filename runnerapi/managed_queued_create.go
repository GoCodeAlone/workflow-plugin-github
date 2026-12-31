package runnerapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// ManagedRunnerGroupPolicy is trusted server configuration, not job input.
// Every workflow and repository eligible for this runner group must be
// trusted. GitHub may assign a different eligible job to a new runner.
type ManagedRunnerGroupPolicy struct {
	Organization string
	GroupID      int64
	GroupName    string
	Repositories []ManagedRunnerRepository
}

type ManagedRunnerRepository struct {
	Repository   string
	RepositoryID int64
	Workflows    []ManagedRunnerWorkflow
}

type ManagedRunnerWorkflow struct {
	WorkflowID int64
	Path, Ref  string
}

// ManagedQueuedVerification is read-only queue and current group evidence.
// The server must bind PolicyDigest and Compiled.RequestDigest to durable
// admission and independently verify the actual assignment and completion.
type ManagedQueuedVerification struct {
	Compiled     ManagedQueuedWorkflow
	PolicyDigest string
	ObservedAt   time.Time
}

// ManagedQueuedCreate reuses the approved installation resolver, existing
// read-only queued-job observer, general preflight and one-shot JIT transport.
// It never dispatches a workflow or asserts assignment/cleanup authority.
type ManagedQueuedCreate struct {
	used         atomic.Bool
	profile      managedQueuedCreateProfile
	binding      InstallationBinding
	raw          []byte
	policy       ManagedRunnerGroupPolicy
	policyDigest string
	resolve      InstallationCredentialResolver
	transport    http.RoundTripper
	reader       *http.Client
	client       *httpGitHubRunnerClient
}

type managedQueuedCreateProfile uint8

const (
	managedQueuedCreateLinux managedQueuedCreateProfile = iota + 1
	managedQueuedCreateOwnerTrustedDarwin
	managedQueuedCreateOwnerTrustedWindows
)

func (profile managedQueuedCreateProfile) compile(raw []byte) (ManagedQueuedWorkflow, error) {
	switch profile {
	case managedQueuedCreateLinux:
		return CompileManagedQueuedWorkflowInput(raw)
	case managedQueuedCreateOwnerTrustedDarwin:
		return CompileOwnerTrustedDarwinQueuedWorkflowInput(raw)
	case managedQueuedCreateOwnerTrustedWindows:
		return CompileOwnerTrustedWindowsQueuedWorkflowInput(raw)
	default:
		return ManagedQueuedWorkflow{}, ErrApprovedCreateRefused
	}
}

// Only these explicitly selected native profiles require the owner-trusted
// main-only group policy domain and a mandatory complete compatible census.
func (profile managedQueuedCreateProfile) ownerTrustedContract() string {
	switch profile {
	case managedQueuedCreateOwnerTrustedDarwin:
		return OwnerTrustedDarwinQueuedWorkflowContractID
	case managedQueuedCreateOwnerTrustedWindows:
		return OwnerTrustedWindowsQueuedWorkflowContractID
	default:
		return ""
	}
}

func NewManagedQueuedCreate(binding InstallationBinding, raw []byte, policy ManagedRunnerGroupPolicy, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ManagedQueuedCreate, error) {
	return newManagedQueuedCreate(managedQueuedCreateLinux, binding, raw, policy, resolve, transport)
}

// NewOwnerTrustedDarwinQueuedCreate selects the explicit native main-push
// contract, never as fallback for a protected Linux job. Every selected
// workflow policy must be reviewed for owner-trusted main-only execution.
// The native facade additionally forces a fresh complete compatible census
// before its single JIT mutation, regardless of the chosen Create method.
// The caller still owns immutable reviewed source, canonical attempt custody,
// placement, and verification of actual assignment and completion.
func NewOwnerTrustedDarwinQueuedCreate(binding InstallationBinding, raw []byte, policy ManagedRunnerGroupPolicy, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ManagedQueuedCreate, error) {
	return newManagedQueuedCreate(managedQueuedCreateOwnerTrustedDarwin, binding, raw, policy, resolve, transport)
}

// NewOwnerTrustedWindowsQueuedCreate selects the separate native Windows
// AMD64 main-push contract. It has the same complete-group, one-use and
// canonical caller obligations as the Darwin native facade, but a distinct
// compiler, registration identity and policy authorization domain.
func NewOwnerTrustedWindowsQueuedCreate(binding InstallationBinding, raw []byte, policy ManagedRunnerGroupPolicy, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ManagedQueuedCreate, error) {
	return newManagedQueuedCreate(managedQueuedCreateOwnerTrustedWindows, binding, raw, policy, resolve, transport)
}

func newManagedQueuedCreate(profile managedQueuedCreateProfile, binding InstallationBinding, raw []byte, policy ManagedRunnerGroupPolicy, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ManagedQueuedCreate, error) {
	compiled, err := profile.compile(raw)
	if err != nil || !binding.valid() || resolve == nil || transport == nil {
		return nil, ErrApprovedCreateRefused
	}
	frozen, digest, ok := canonicalManagedGroupPolicy(policy, compiled)
	if !ok {
		return nil, ErrApprovedCreateRefused
	}
	if contract := profile.ownerTrustedContract(); contract != "" {
		// A group can receive any compatible job, not just the selected one.
		// Refuse a group containing another branch even if the selected job
		// itself is a main push. Domain-separate its policy authorization.
		for _, repository := range frozen.Repositories {
			for _, workflow := range repository.Workflows {
				if workflow.Ref != "refs/heads/main" {
					return nil, ErrApprovedCreateRefused
				}
			}
		}
		sum := sha256.Sum256([]byte(contract + "\x00" + digest))
		digest = hex.EncodeToString(sum[:])
	}
	reader := &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client := &httpGitHubRunnerClient{baseURL: defaultGitHubAPIBaseURL, httpClient: &http.Client{Transport: managedQueuedEvidenceTransport{transport}, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	return &ManagedQueuedCreate{profile: profile, binding: binding, raw: bytes.Clone(raw), policy: frozen, policyDigest: digest, resolve: resolve, transport: transport, reader: reader, client: client}, nil
}

func canonicalManagedGroupPolicy(p ManagedRunnerGroupPolicy, compiled ManagedQueuedWorkflow) (ManagedRunnerGroupPolicy, string, bool) {
	fail := func() (ManagedRunnerGroupPolicy, string, bool) { return ManagedRunnerGroupPolicy{}, "", false }
	if !approvedOrganization.MatchString(p.Organization) || !strings.EqualFold(p.Organization, compiled.Spec.Organization) || p.GroupID != compiled.RunnerGroupID || p.GroupName != compiled.Spec.RunnerGroup ||
		len(p.Repositories) == 0 || len(p.Repositories) > 100 {
		return fail()
	}
	p.Organization = strings.ToLower(p.Organization)
	p.Repositories = slices.Clone(p.Repositories)
	names, ids, refs := map[string]bool{}, map[int64]bool{}, map[string]bool{}
	matched := false
	for i, r := range p.Repositories {
		owner, repo, _, err := parseRepository(r.Repository)
		if err != nil || r.Repository != owner+"/"+repo || !strings.EqualFold(owner, p.Organization) || r.RepositoryID <= 0 || ids[r.RepositoryID] || names[strings.ToLower(r.Repository)] || len(r.Workflows) == 0 {
			return fail()
		}
		ids[r.RepositoryID] = true
		r.Repository = strings.ToLower(r.Repository)
		names[r.Repository] = true
		r.Workflows = slices.Clone(r.Workflows)
		workflowPaths := map[int64]string{}
		workflowIDs := map[string]int64{}
		for _, w := range r.Workflows {
			if prior := workflowPaths[w.WorkflowID]; prior != "" && prior != w.Path {
				return fail()
			}
			if id := workflowIDs[w.Path]; id != 0 && id != w.WorkflowID {
				return fail()
			}
			workflowPaths[w.WorkflowID] = w.Path
			workflowIDs[w.Path] = w.WorkflowID
			target := compiled.Target
			target.Repository = r.Repository
			target.RepositoryID = r.RepositoryID
			target.WorkflowID = w.WorkflowID
			target.WorkflowPath = w.Path
			target.Ref = w.Ref
			if !validQueuedJobTarget(target) {
				return fail()
			}
			ref := r.Repository + "/" + w.Path + "@" + w.Ref
			if refs[ref] || len(refs) >= 100 {
				return fail()
			}
			refs[ref] = true
			if r.RepositoryID == compiled.Target.RepositoryID && strings.EqualFold(r.Repository, compiled.Target.Repository) && w.WorkflowID == compiled.Target.WorkflowID && w.Path == compiled.Target.WorkflowPath && w.Ref == compiled.Target.Ref {
				matched = true
			}
		}
		slices.SortFunc(r.Workflows, func(a, b ManagedRunnerWorkflow) int {
			if a.Path != b.Path {
				return strings.Compare(a.Path, b.Path)
			}
			return strings.Compare(a.Ref, b.Ref)
		})
		p.Repositories[i] = r
	}
	if !matched {
		return fail()
	}
	slices.SortFunc(p.Repositories, func(a, b ManagedRunnerRepository) int { return strings.Compare(a.Repository, b.Repository) })
	data, err := json.Marshal(p)
	if err != nil {
		return fail()
	}
	sum := sha256.Sum256(append([]byte("github.managed-runner-group-policy.v1\x00"), data...))
	return p, hex.EncodeToString(sum[:]), true
}

func (c *ManagedQueuedCreate) Verify(ctx context.Context) (ManagedQueuedVerification, error) {
	if c == nil || c.resolve == nil || ctx == nil || ctx.Err() != nil {
		return ManagedQueuedVerification{}, ErrApprovedCreateRefused
	}
	work, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	result, _, err := c.verify(work)
	return result, err
}

func (c *ManagedQueuedCreate) verify(ctx context.Context) (ManagedQueuedVerification, InstallationCredential, error) {
	refuse := func() (ManagedQueuedVerification, InstallationCredential, error) {
		return ManagedQueuedVerification{}, InstallationCredential{}, ErrApprovedCreateRefused
	}
	compiled, err := c.profile.compile(c.raw)
	if err != nil {
		return refuse()
	}
	credential, ok := c.resolveManagedGroupCredential(ctx)
	if !ok {
		return refuse()
	}
	work, cancel := context.WithDeadline(ctx, credential.expires)
	defer cancel()
	if !c.verifyGroup(work, credential.token) {
		return refuse()
	}
	// Generic preflight checks Actions permissions, exact group, current
	// workflow path/ref existence and registration name conflicts. A queued
	// run's immutable SHA is verified by the queue observer, not branch tip.
	req := GitHubRunnerProviderPreflightRequest{Organization: compiled.Spec.Organization, Repository: compiled.Target.Repository, Workflow: strconv.FormatInt(compiled.Target.WorkflowID, 10), Ref: compiled.Target.Ref, RunnerName: compiled.Spec.RunnerName, RunnerGroup: compiled.Spec.RunnerGroup, Labels: slices.Clone(compiled.Spec.Labels)}
	pre, err := c.client.PreflightOrg(work, req, credential.token)
	if err != nil || !pre.ActionsEnabled || !pre.SelfHostedAllowed || pre.RunnerGroupID != compiled.RunnerGroupID || pre.ResolvedWorkflowPath != compiled.Target.WorkflowPath || pre.Ref != compiled.Target.Ref || !isFullGitSHA(pre.ResolvedRefSHA) || len(pre.ConflictingLabels) != 0 {
		return refuse()
	}
	// Recheck exact selected policy after generic preflight, then verify the
	// queued job just before JIT. Use the same verified credential receipt.
	if !c.verifyGroup(work, credential.token) || !c.verifyAllManagedWorkflows(work, credential.token) {
		return refuse()
	}
	observer, err := NewQueuedJobObserver(c.binding, compiled.Target, func(ctx context.Context, b InstallationBinding) (InstallationCredential, error) {
		if ctx.Err() != nil || b != credential.binding {
			return InstallationCredential{}, ErrRunnerObservationRefused
		}
		return credential, nil
	}, c.transport)
	if err != nil {
		return refuse()
	}
	observed, err := observer.Verify(work)
	if err != nil || work.Err() != nil || !time.Now().Before(credential.expires) {
		return refuse()
	}
	return ManagedQueuedVerification{Compiled: compiled, PolicyDigest: c.policyDigest, ObservedAt: observed.ObservedAt}, credential, nil
}

func (c *ManagedQueuedCreate) verifyAllManagedWorkflows(ctx context.Context, token string) bool {
	for _, r := range c.policy.Repositories {
		seen := map[int64]bool{}
		for _, w := range r.Workflows {
			if seen[w.WorkflowID] {
				continue
			}
			seen[w.WorkflowID] = true
			if !c.verifyManagedWorkflow(ctx, QueuedJobTarget{Repository: r.Repository, WorkflowID: w.WorkflowID, WorkflowPath: w.Path}, token) {
				return false
			}
		}
	}
	return ctx.Err() == nil
}

func (c *ManagedQueuedCreate) verifyManagedWorkflow(ctx context.Context, target QueuedJobTarget, token string) bool {
	owner, repo, _, err := parseRepository(target.Repository)
	if err != nil {
		return false
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/workflows/%d", defaultGitHubAPIBaseURL, url.PathEscape(owner), url.PathEscape(repo), target.WorkflowID)
	raw, err := readAttemptJobObservation(ctx, c.reader, endpoint, token)
	if err != nil {
		return false
	}
	fields, err := runnerObservationObject(raw, "id", "path", "state")
	if err != nil {
		return false
	}
	var id int64
	var path, state string
	return json.Unmarshal(fields["id"], &id) == nil && id == target.WorkflowID && json.Unmarshal(fields["path"], &path) == nil && path == target.WorkflowPath && json.Unmarshal(fields["state"], &state) == nil && state == "active"
}

func (c *ManagedQueuedCreate) verifyGroup(ctx context.Context, token string) bool {
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runner-groups/%d", defaultGitHubAPIBaseURL, url.PathEscape(c.policy.Organization), c.policy.GroupID)
	// GitHub organization names are case-insensitive; the frozen policy uses a canonical name.
	raw, err := readAttemptJobObservation(ctx, c.reader, endpoint, token)
	if err != nil {
		return false
	}
	_, err = runnerObservationObject(raw, "id", "name", "visibility", "allows_public_repositories", "restricted_to_workflows", "selected_workflows")
	if err != nil {
		return false
	}
	var group struct {
		ID         int64    `json:"id"`
		Name       string   `json:"name"`
		Visibility string   `json:"visibility"`
		Public     *bool    `json:"allows_public_repositories"`
		Restricted *bool    `json:"restricted_to_workflows"`
		Selected   []string `json:"selected_workflows"`
	}
	if json.Unmarshal(raw, &group) != nil || group.ID != c.policy.GroupID || group.Name != c.policy.GroupName || group.Visibility != "selected" || group.Public == nil || *group.Public || group.Restricted == nil || !*group.Restricted {
		return false
	}
	wanted := map[string]bool{}
	for _, r := range c.policy.Repositories {
		for _, w := range r.Workflows {
			wanted[r.Repository+"/"+w.Path+"@"+w.Ref] = true
		}
	}
	if len(group.Selected) != len(wanted) {
		return false
	}
	for _, selected := range group.Selected {
		repo, workflow, ok := splitSelectedWorkflow(selected)
		if !ok || strings.TrimSpace(selected) != selected {
			return false
		}
		key := strings.ToLower(repo) + "/.github/workflows/" + workflow
		if !wanted[key] {
			return false
		}
		delete(wanted, key)
	}
	raw, err = readAttemptJobObservation(ctx, c.reader, endpoint+"/repositories?per_page=100", token)
	if err != nil {
		return false
	}
	fields, err := runnerObservationObject(raw, "total_count", "repositories")
	if err != nil {
		return false
	}
	var total *int
	var repos []json.RawMessage
	if json.Unmarshal(fields["total_count"], &total) != nil || total == nil || *total != len(c.policy.Repositories) || json.Unmarshal(fields["repositories"], &repos) != nil || len(repos) != len(c.policy.Repositories) {
		return false
	}
	byID := map[int64]string{}
	for _, r := range c.policy.Repositories {
		byID[r.RepositoryID] = r.Repository
	}
	for _, raw := range repos {
		fields, err := runnerObservationObject(raw, "id", "full_name", "private", "fork", "owner")
		if err != nil {
			return false
		}
		owner, err := runnerObservationObject(fields["owner"], "id")
		if err != nil {
			return false
		}
		var id, account int64
		var name string
		var private, fork *bool
		if json.Unmarshal(fields["id"], &id) != nil || json.Unmarshal(owner["id"], &account) != nil || account != c.binding.AccountID || json.Unmarshal(fields["full_name"], &name) != nil || json.Unmarshal(fields["private"], &private) != nil || private == nil || !*private || json.Unmarshal(fields["fork"], &fork) != nil || fork == nil || *fork || byID[id] == "" || !strings.EqualFold(byID[id], name) {
			return false
		}
		delete(byID, id)
	}
	return len(byID) == 0 && ctx.Err() == nil
}

// The caller must durably acquire a one-use registration attempt first.
func (c *ManagedQueuedCreate) Create(ctx context.Context) (ApprovedCreateResult, error) {
	return c.create(ctx, false)
}

// CreateWithCompatibleCensus is the explicit complete-group create contract.
// It is one-use with Create on the same facade, and requires a fresh complete
// selected census after the existing exact target preflight and before the
// single JIT request. No observation reserves a job or proves assignment.
// Call only after the trusted canonical caller commits its attempted operation;
// a refusal does not authorize the caller to replay or settle unknown custody.
func (c *ManagedQueuedCreate) CreateWithCompatibleCensus(ctx context.Context) (ApprovedCreateResult, error) {
	return c.create(ctx, true)
}

func (c *ManagedQueuedCreate) create(ctx context.Context, requireCompleteCensus bool) (ApprovedCreateResult, error) {
	if c == nil || c.resolve == nil || ctx == nil || ctx.Err() != nil || !c.used.CompareAndSwap(false, true) {
		return ApprovedCreateResult{}, ErrApprovedCreateRefused
	}
	work, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	verified, cred, err := c.verify(work)
	if err != nil || work.Err() != nil || !time.Now().Before(cred.expires) {
		return ApprovedCreateResult{}, ErrApprovedCreateRefused
	}
	compiled := verified.Compiled
	bounded, expire := context.WithDeadline(work, cred.expires)
	defer expire()
	if requireCompleteCensus || c.profile.ownerTrustedContract() != "" {
		scopes, err := c.compatibleCensusScopes(compiled)
		if err != nil {
			return ApprovedCreateResult{}, ErrApprovedCreateRefused
		}
		census, err := c.censusCompatibleWithCredential(bounded, compiled, scopes, cred)
		if err != nil || census.Disposition != ManagedCompatibleSelected || census.CompatibleCount != 1 ||
			census.ScopeCount != len(scopes) || census.PolicyDigest != c.policyDigest || census.RequestDigest != compiled.RequestDigest ||
			census.ObservedFrom.IsZero() || census.ObservedAt.Before(census.ObservedFrom) ||
			bounded.Err() != nil || !time.Now().Before(cred.expires) {
			return ApprovedCreateResult{}, ErrApprovedCreateRefused
		}
	}
	result, err := c.client.GenerateOrgJITConfig(bounded, GitHubRunnerJITConfigRequest{Organization: compiled.Spec.Organization, RunnerName: compiled.Spec.RunnerName, RunnerGroupID: compiled.RunnerGroupID, Labels: slices.Clone(compiled.Spec.Labels)}, cred.token)
	if err != nil || bounded.Err() != nil || !time.Now().Before(cred.expires) {
		return ApprovedCreateResult{RunnerID: result.RunnerID, RunnerName: result.RunnerName}, ErrApprovedCreateUnknown
	}
	return ApprovedCreateResult{RunnerID: result.RunnerID, RunnerName: result.RunnerName, EncodedJITConfig: result.EncodedJITConfig}, nil
}

// The new contract has bounded complete JSON custody at both existing preflight
// GETs and the one JIT POST. Legacy transport behavior is unchanged.
type managedQueuedEvidenceTransport struct{ base http.RoundTripper }

func (t managedQueuedEvidenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.base == nil || req == nil || req.Context().Err() != nil {
		return nil, ErrApprovedCreateRefused
	}
	want := http.StatusOK
	if req.Method == http.MethodPost {
		if !strings.HasSuffix(req.URL.Path, "/actions/runners/generate-jitconfig") {
			return nil, ErrApprovedCreateRefused
		}
		want = http.StatusCreated
	} else if req.Method != http.MethodGet {
		return nil, ErrApprovedCreateRefused
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, ErrApprovedCreateRefused
	}
	if resp.StatusCode != want || resp.ContentLength > maxApprovedDispatchResponseBytes {
		_ = resp.Body.Close()
		return nil, ErrApprovedCreateRefused
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxApprovedDispatchResponseBytes+1))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil || req.Context().Err() != nil || len(body) > maxApprovedDispatchResponseBytes || !utf8.Valid(body) || !approvedUniqueJSON(body) {
		return nil, ErrApprovedCreateRefused
	}
	if _, err := runnerObservationObject(body); err != nil {
		return nil, ErrApprovedCreateRefused
	}
	if want == http.StatusCreated {
		fields, err := runnerObservationObject(body, "runner", "encoded_jit_config")
		if err != nil {
			return nil, ErrApprovedCreateRefused
		}
		runner, err := runnerObservationObject(fields["runner"], "id", "name")
		if err != nil {
			return nil, ErrApprovedCreateRefused
		}
		var id int64
		var name, config *string
		if json.Unmarshal(runner["id"], &id) != nil || json.Unmarshal(runner["name"], &name) != nil || name == nil || json.Unmarshal(fields["encoded_jit_config"], &config) != nil || config == nil {
			return nil, ErrApprovedCreateRefused
		}
	} else if strings.HasSuffix(req.URL.Path, "/actions/permissions") && strings.HasPrefix(req.URL.Path, "/orgs/") || strings.HasSuffix(req.URL.Path, "/actions/permissions/self-hosted-runners") {
		fields, err := runnerObservationObject(body, "enabled_repositories")
		if err != nil {
			return nil, ErrApprovedCreateRefused
		}
		var v string
		if json.Unmarshal(fields["enabled_repositories"], &v) != nil || (v != "all" && v != "selected" && v != "none") {
			return nil, ErrApprovedCreateRefused
		}
	} else if strings.HasPrefix(req.URL.Path, "/orgs/") && strings.HasSuffix(req.URL.Path, "/actions/runners") {
		// Bounded complete single page for initial managed-group admission.
		// Refuse larger/inconclusive inventory rather than miss a name collision.
		if len(resp.Header.Values("Link")) != 0 {
			return nil, ErrApprovedCreateRefused
		}
		fields, err := runnerObservationObject(body, "total_count", "runners")
		if err != nil {
			return nil, ErrApprovedCreateRefused
		}
		var total *int
		var rows []json.RawMessage
		if json.Unmarshal(fields["total_count"], &total) != nil || total == nil || *total < 0 || *total > 100 || json.Unmarshal(fields["runners"], &rows) != nil || rows == nil || len(rows) != *total {
			return nil, ErrApprovedCreateRefused
		}
		for _, r := range rows {
			fields, err := runnerObservationObject(r, "name", "labels")
			if err != nil {
				return nil, ErrApprovedCreateRefused
			}
			var name string
			var labels []json.RawMessage
			if json.Unmarshal(fields["name"], &name) != nil || strings.TrimSpace(name) == "" || json.Unmarshal(fields["labels"], &labels) != nil || labels == nil {
				return nil, ErrApprovedCreateRefused
			}
			for _, l := range labels {
				f, err := runnerObservationObject(l, "name")
				if err != nil {
					return nil, ErrApprovedCreateRefused
				}
				var value string
				if json.Unmarshal(f["name"], &value) != nil || strings.TrimSpace(value) == "" {
					return nil, ErrApprovedCreateRefused
				}
			}
		}
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp, nil
}
