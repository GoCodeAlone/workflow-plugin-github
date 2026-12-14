package runnerapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	runnertransport "github.com/GoCodeAlone/workflow-plugin-github/runnerapi/transport"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const defaultGitHubAPIBaseURL = "https://api.github.com"
const maxPreflightExistingLabels = 64
const maxGitHubPaginationPages = 100

var errRepositoryNotAllowlisted = errors.New("repository is not allowlisted")
var errOrganizationNotAllowlisted = errors.New("organization is not allowlisted")
var errRunnerGroupNotAllowlisted = errors.New("runner group is not allowlisted")
var errRepositoryOrganizationMismatch = errors.New("repository owner does not match organization")
var errInvalidJITIdentity = errors.New("invalid JIT runner identity")
var errJITOwnershipNotFound = errors.New("pending JIT runner ownership not found")
var errJITOwnershipTokenInvalid = errors.New("JIT runner ownership token is invalid")
var errJITJournalDurabilityUncertain = errors.New("JIT ownership journal durability is uncertain")
var errWorkflowDispatchVerificationUncertain = errors.New("workflow dispatch verification is uncertain")

const defaultJITOwnershipTTL = 2 * time.Minute
const defaultJITOwnedTTL = 7 * time.Hour
const jitOwnershipCleanupAttempts = 5
const defaultJITOwnershipRetryTTL = time.Minute

var jitOwnershipCleanupRetryInterval = 250 * time.Millisecond
var workflowDispatchVerificationRetryInterval = 250 * time.Millisecond

const workflowDispatchVerificationAttempts = 5

type GitHubRunnerClient interface {
	RegistrationToken(ctx context.Context, owner, repo, token string) (GitHubRunnerRegistrationToken, error)
	RemoveRunner(ctx context.Context, owner, repo string, runnerID int64, token string) error
	OrgRegistrationToken(ctx context.Context, organization, token string) (GitHubRunnerRegistrationToken, error)
	GenerateOrgJITConfig(ctx context.Context, req GitHubRunnerJITConfigRequest, token string) (GitHubRunnerJITConfig, error)
	GetOrgRunner(ctx context.Context, organization string, runnerID int64, token string) (GitHubOrgRunner, error)
	RemoveOrgRunner(ctx context.Context, organization string, runnerID int64, token string) error
	PreflightOrg(ctx context.Context, req GitHubRunnerProviderPreflightRequest, token string) (GitHubRunnerProviderPreflight, error)
	DispatchWorkflow(ctx context.Context, owner, repo, workflow, ref string, inputs map[string]string, expectedWorkflowPath, expectedHeadSHA, token string) (GitHubWorkflowDispatch, error)
	GetWorkflowRun(ctx context.Context, owner, repo string, runID int64, token string) (GitHubWorkflowRun, error)
	ListWorkflowRuns(ctx context.Context, owner, repo, workflow string, createdAfter time.Time, token string) ([]GitHubWorkflowRun, error)
	ListWorkflowRunJobs(ctx context.Context, owner, repo string, runID int64, token string) ([]GitHubWorkflowJob, error)
}

type GitHubRunnerRegistrationToken struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

type GitHubRunnerJITConfigRequest struct {
	Organization  string
	RunnerName    string
	RunnerGroupID int64
	Labels        []string
}

type GitHubRunnerJITConfig struct {
	RunnerID         int64  `json:"runner_id"`
	RunnerName       string `json:"runner_name"`
	EncodedJITConfig string `json:"encoded_jit_config"`
}

type GitHubOrgRunner struct {
	ID     int64    `json:"id"`
	Name   string   `json:"name"`
	Status string   `json:"status"`
	Busy   bool     `json:"busy"`
	Labels []string `json:"labels"`
}

type GitHubRunnerJITRegistration struct {
	RunnerID         int64                          `json:"runner_id"`
	RunnerName       string                         `json:"runner_name"`
	EncodedJITConfig string                         `json:"encoded_jit_config"`
	OwnershipToken   string                         `json:"ownership_token"`
	Preflight        *GitHubRunnerProviderPreflight `json:"preflight"`
}

type GitHubRunnerProviderPreflightRequest struct {
	ExpectedRunnerGroupID   int64
	ExpectedRepositoryID    int64
	ExpectedHeadSHA         string
	DispatchContract        string
	ApprovedDispatchHeadSHA string
	Organization            string
	Repository              string
	Workflow                string
	Ref                     string
	RunnerName              string
	RunnerGroup             string
	Labels                  []string
}

type GitHubRunnerProviderPreflight struct {
	Organization            string   `json:"organization"`
	RunnerGroup             string   `json:"runner_group,omitempty"`
	RunnerGroupID           int64    `json:"runner_group_id,omitempty"`
	Ref                     string   `json:"ref,omitempty"`
	ResolvedWorkflowPath    string   `json:"resolved_workflow_path,omitempty"`
	ResolvedRefSHA          string   `json:"resolved_ref_sha,omitempty"`
	ExistingLabels          []string `json:"existing_labels,omitempty"`
	ConflictingLabels       []string `json:"conflicting_labels,omitempty"`
	LabelsObserved          int      `json:"labels_observed,omitempty"`
	ExistingLabelsTruncated bool     `json:"existing_labels_truncated,omitempty"`
	RunnerCountChecked      int      `json:"runner_count_checked,omitempty"`
	ActionsEnabled          bool     `json:"actions_enabled"`
	SelfHostedAllowed       bool     `json:"self_hosted_allowed"`
}

type GitHubRunIdentity struct {
	ID int64 `json:"id"`
}

type GitHubWorkflowRun struct {
	Repository      GitHubRunIdentity `json:"repository,omitzero"`
	HeadRepository  GitHubRunIdentity `json:"head_repository,omitzero"`
	WorkflowID      int64             `json:"workflow_id,omitempty"`
	Event           string            `json:"event,omitempty"`
	Actor           GitHubRunIdentity `json:"actor,omitzero"`
	TriggeringActor GitHubRunIdentity `json:"triggering_actor,omitzero"`
	RunAttempt      int64             `json:"run_attempt,omitempty"`
	ID              int64             `json:"id"`
	Status          string            `json:"status"`
	Conclusion      string            `json:"conclusion,omitempty"`
	Path            string            `json:"path,omitempty"`
	HeadBranch      string            `json:"head_branch,omitempty"`
	HeadSHA         string            `json:"head_sha,omitempty"`
	HTMLURL         string            `json:"html_url,omitempty"`
	CreatedAt       string            `json:"created_at,omitempty"`
	UpdatedAt       string            `json:"updated_at,omitempty"`
}

type GitHubWorkflowDispatch struct {
	WorkflowRunID    int64  `json:"workflow_run_id"`
	RunURL           string `json:"run_url"`
	HTMLURL          string `json:"html_url"`
	ValidatedHeadSHA string `json:"head_sha"`
	Verification     string `json:"verification_status,omitempty"`
}

type githubWorkflowDispatchRequest struct {
	Ref    string            `json:"ref"`
	Inputs map[string]string `json:"inputs,omitempty"`
}

type GitHubWorkflowJob struct {
	HeadSHA         string   `json:"head_sha,omitempty"`
	HeadBranch      string   `json:"head_branch,omitempty"`
	ID              int64    `json:"id"`
	RunID           int64    `json:"run_id,omitempty"`
	Status          string   `json:"status"`
	Conclusion      string   `json:"conclusion,omitempty"`
	RunnerID        int64    `json:"runner_id,omitempty"`
	RunnerName      string   `json:"runner_name,omitempty"`
	RunnerGroupID   int64    `json:"runner_group_id,omitempty"`
	RunnerGroupName string   `json:"runner_group_name,omitempty"`
	Labels          []string `json:"labels,omitempty"`
	StartedAt       string   `json:"started_at,omitempty"`
	CompletedAt     string   `json:"completed_at,omitempty"`
}

type httpGitHubRunnerClient struct {
	baseURL    string
	httpClient *http.Client
}

type githubPaginationGuard struct {
	seen  map[string]struct{}
	pages int
}

func (g *githubPaginationGuard) visit(endpoint string) error {
	if g.pages >= maxGitHubPaginationPages {
		return fmt.Errorf("GitHub pagination exceeds %d pages", maxGitHubPaginationPages)
	}
	if g.seen == nil {
		g.seen = make(map[string]struct{})
	}
	if _, exists := g.seen[endpoint]; exists {
		return errors.New("GitHub pagination cycle detected")
	}
	g.seen[endpoint] = struct{}{}
	g.pages++
	return nil
}

func newHTTPGitHubRunnerClient(baseURL string) GitHubRunnerClient {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultGitHubAPIBaseURL
	}
	return &httpGitHubRunnerClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (c *httpGitHubRunnerClient) RegistrationToken(ctx context.Context, owner, repo, token string) (GitHubRunnerRegistrationToken, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runners/registration-token", c.baseURL, url.PathEscape(owner), url.PathEscape(repo))
	var out GitHubRunnerRegistrationToken
	if err := c.do(ctx, http.MethodPost, endpoint, nil, token, http.StatusCreated, &out); err != nil {
		return GitHubRunnerRegistrationToken{}, err
	}
	if out.Token == "" {
		return GitHubRunnerRegistrationToken{}, errors.New("github runner registration token response missing token")
	}
	return out, nil
}

func (c *httpGitHubRunnerClient) RemoveRunner(ctx context.Context, owner, repo string, runnerID int64, token string) error {
	if runnerID <= 0 {
		return errors.New("runner_id must be positive")
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runners/%d", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), runnerID)
	return c.doRunnerDelete(ctx, endpoint, token)
}

func (c *httpGitHubRunnerClient) OrgRegistrationToken(ctx context.Context, organization, token string) (GitHubRunnerRegistrationToken, error) {
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runners/registration-token", c.baseURL, url.PathEscape(organization))
	var out GitHubRunnerRegistrationToken
	if err := c.do(ctx, http.MethodPost, endpoint, nil, token, http.StatusCreated, &out); err != nil {
		return GitHubRunnerRegistrationToken{}, err
	}
	if out.Token == "" {
		return GitHubRunnerRegistrationToken{}, errors.New("github runner registration token response missing token")
	}
	return out, nil
}

func (c *httpGitHubRunnerClient) GenerateOrgJITConfig(ctx context.Context, req GitHubRunnerJITConfigRequest, token string) (GitHubRunnerJITConfig, error) {
	result, err := runnertransport.GenerateJIT(ctx, runnertransport.JITRequest{
		Organization:  req.Organization,
		RunnerName:    req.RunnerName,
		RunnerGroupID: req.RunnerGroupID,
		Labels:        req.Labels,
	}, func(ctx context.Context, organization string, body runnertransport.JITBody) (runnertransport.JITResponse, error) {
		endpoint := fmt.Sprintf("%s/orgs/%s/actions/runners/generate-jitconfig", c.baseURL, url.PathEscape(organization))
		var response runnertransport.JITResponse
		err := c.do(ctx, http.MethodPost, endpoint, body, token, http.StatusCreated, &response)
		return response, err
	})
	return GitHubRunnerJITConfig{
		RunnerID:         result.RunnerID,
		RunnerName:       result.RunnerName,
		EncodedJITConfig: result.EncodedJITConfig,
	}, err
}

func (c *httpGitHubRunnerClient) RemoveOrgRunner(ctx context.Context, organization string, runnerID int64, token string) error {
	if runnerID <= 0 {
		return errors.New("runner_id must be positive")
	}
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runners/%d", c.baseURL, url.PathEscape(organization), runnerID)
	return c.doRunnerDelete(ctx, endpoint, token)
}

func (c *httpGitHubRunnerClient) GetOrgRunner(ctx context.Context, organization string, runnerID int64, token string) (GitHubOrgRunner, error) {
	if runnerID <= 0 {
		return GitHubOrgRunner{}, errors.New("runner_id must be positive")
	}
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runners/%d", c.baseURL, url.PathEscape(organization), runnerID)
	var response struct {
		ID     int64  `json:"id"`
		Name   string `json:"name"`
		Status string `json:"status"`
		Busy   bool   `json:"busy"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
	}
	if err := c.do(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &response); err != nil {
		return GitHubOrgRunner{}, err
	}
	if response.ID != runnerID {
		return GitHubOrgRunner{}, fmt.Errorf("GitHub organization runner response id %d does not match requested runner_id %d", response.ID, runnerID)
	}
	runner := GitHubOrgRunner{ID: response.ID, Name: response.Name, Status: response.Status, Busy: response.Busy, Labels: make([]string, 0, len(response.Labels))}
	for _, label := range response.Labels {
		runner.Labels = append(runner.Labels, label.Name)
	}
	return runner, nil
}

func (c *httpGitHubRunnerClient) PreflightOrg(ctx context.Context, req GitHubRunnerProviderPreflightRequest, token string) (GitHubRunnerProviderPreflight, error) {
	if err := validateApprovedDispatchPreflight(req, nil); err != nil {
		return GitHubRunnerProviderPreflight{}, err
	}
	if req.ExpectedHeadSHA == "" && (req.ExpectedRunnerGroupID != 0 || req.ExpectedRepositoryID != 0) {
		return GitHubRunnerProviderPreflight{}, errors.New("incomplete strict identity")
	}
	if req.ExpectedHeadSHA != "" {
		if err := ValidateStrictPilotRevision(req.Ref, req.ExpectedHeadSHA); err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
		if req.ExpectedRunnerGroupID <= 0 || req.ExpectedRepositoryID <= 0 {
			return GitHubRunnerProviderPreflight{}, errors.New("strict immutable identities are required")
		}
		if err := c.verifyStrictPilotGroup(ctx, req, token); err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
		if req.Repository == "" || req.Workflow == "" || req.RunnerGroup == "" {
			return GitHubRunnerProviderPreflight{}, errors.New("strict preflight identity is required")
		}
	}
	if req.DispatchContract != "" && (req.Repository == "" || req.Workflow == "" || req.RunnerGroup == "") {
		return GitHubRunnerProviderPreflight{}, errors.New("approved dispatch preflight identity is required")
	}
	repositoryName := ""
	resolvedWorkflowPath := ""
	resolvedRefSHA := ""
	if strings.TrimSpace(req.Repository) != "" {
		owner, repo, _, err := parseRepository(req.Repository)
		if err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
		if !strings.EqualFold(owner, strings.TrimSpace(req.Organization)) {
			return GitHubRunnerProviderPreflight{}, fmt.Errorf("%w: repository owner %q must match organization %q", errRepositoryOrganizationMismatch, owner, req.Organization)
		}
		repositoryName = repo
	}
	permissionsEndpoint := fmt.Sprintf("%s/orgs/%s/actions/permissions", c.baseURL, url.PathEscape(req.Organization))
	var permissions struct {
		EnabledRepositories string `json:"enabled_repositories"`
	}
	if err := c.do(ctx, http.MethodGet, permissionsEndpoint, nil, token, http.StatusOK, &permissions); err != nil {
		return GitHubRunnerProviderPreflight{}, fmt.Errorf("query organization Actions permissions: %w", err)
	}
	actionsEnabled := !strings.EqualFold(strings.TrimSpace(permissions.EnabledRepositories), "none") && strings.TrimSpace(permissions.EnabledRepositories) != ""
	if strings.EqualFold(strings.TrimSpace(permissions.EnabledRepositories), "selected") {
		actionsEnabled = false
		endpoint := fmt.Sprintf("%s/orgs/%s/actions/permissions/repositories?per_page=100", c.baseURL, url.PathEscape(req.Organization))
		var pagination githubPaginationGuard
		for endpoint != "" {
			if err := pagination.visit(endpoint); err != nil {
				return GitHubRunnerProviderPreflight{}, err
			}
			var selected struct {
				Repositories []struct {
					FullName string `json:"full_name"`
				} `json:"repositories"`
			}
			headers, err := c.doRaw(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &selected)
			if err != nil {
				return GitHubRunnerProviderPreflight{}, fmt.Errorf("query selected Actions repositories: %w", err)
			}
			for _, repository := range selected.Repositories {
				if strings.EqualFold(repository.FullName, req.Repository) {
					actionsEnabled = true
				}
			}
			endpoint, err = c.nextPage(headers.Get("Link"))
			if err != nil {
				return GitHubRunnerProviderPreflight{}, err
			}
		}
	}
	if repositoryName != "" {
		owner, repo, _, _ := parseRepository(req.Repository)
		repositoryPermissionsEndpoint := fmt.Sprintf("%s/repos/%s/%s/actions/permissions", c.baseURL, url.PathEscape(owner), url.PathEscape(repo))
		var repositoryPermissions struct {
			Enabled bool `json:"enabled"`
		}
		if err := c.do(ctx, http.MethodGet, repositoryPermissionsEndpoint, nil, token, http.StatusOK, &repositoryPermissions); err != nil {
			return GitHubRunnerProviderPreflight{}, fmt.Errorf("query repository Actions permissions: %w", err)
		}
		actionsEnabled = actionsEnabled && repositoryPermissions.Enabled
		if strings.TrimSpace(req.Workflow) != "" && strings.TrimSpace(req.Ref) != "" {
			if req.ExpectedHeadSHA != "" {
				if err := c.verifyStrictPilotRef(ctx, owner, repo, req.Ref, req.ExpectedHeadSHA, token); err != nil {
					return GitHubRunnerProviderPreflight{}, err
				}
			}
			workflowPath, resolvedSHA, workflowAndRefAllowed, err := c.workflowAndRefAllowed(ctx, owner, repo, req.Workflow, req.Ref, token)
			if err != nil {
				return GitHubRunnerProviderPreflight{}, err
			}
			actionsEnabled = actionsEnabled && workflowAndRefAllowed
			resolvedWorkflowPath = workflowPath
			resolvedRefSHA = resolvedSHA
			if req.DispatchContract != "" && (!workflowAndRefAllowed || resolvedSHA != req.ApprovedDispatchHeadSHA) {
				return GitHubRunnerProviderPreflight{}, errors.New("approved dispatch preflight revision drift")
			}
			if req.ExpectedHeadSHA != "" {
				if !workflowAndRefAllowed || resolvedSHA != req.ExpectedHeadSHA {
					return GitHubRunnerProviderPreflight{}, errors.New("strict preflight revision drift")
				}
				if err := c.verifyStrictPilotRef(ctx, owner, repo, req.Ref, req.ExpectedHeadSHA, token); err != nil {
					return GitHubRunnerProviderPreflight{}, err
				}
			}
		}
	}
	selfHostedEndpoint := fmt.Sprintf("%s/orgs/%s/actions/permissions/self-hosted-runners", c.baseURL, url.PathEscape(req.Organization))
	var selfHostedPermissions struct {
		EnabledRepositories string `json:"enabled_repositories"`
	}
	if err := c.do(ctx, http.MethodGet, selfHostedEndpoint, nil, token, http.StatusOK, &selfHostedPermissions); err != nil {
		return GitHubRunnerProviderPreflight{}, fmt.Errorf("query organization self-hosted runner permissions: %w", err)
	}
	selfHostedAllowed := strings.EqualFold(selfHostedPermissions.EnabledRepositories, "all")
	if strings.EqualFold(selfHostedPermissions.EnabledRepositories, "selected") {
		endpoint := selfHostedEndpoint + "/repositories?per_page=100"
		var pagination githubPaginationGuard
		for endpoint != "" {
			if err := pagination.visit(endpoint); err != nil {
				return GitHubRunnerProviderPreflight{}, err
			}
			var selected struct {
				Repositories []struct {
					FullName string `json:"full_name"`
				} `json:"repositories"`
			}
			headers, err := c.doRaw(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &selected)
			if err != nil {
				return GitHubRunnerProviderPreflight{}, fmt.Errorf("query selected self-hosted runner repositories: %w", err)
			}
			for _, repository := range selected.Repositories {
				if strings.EqualFold(repository.FullName, req.Repository) {
					selfHostedAllowed = true
				}
			}
			endpoint, err = c.nextPage(headers.Get("Link"))
			if err != nil {
				return GitHubRunnerProviderPreflight{}, err
			}
		}
	}

	runnerGroupQuery := url.Values{"per_page": []string{"100"}}
	if repositoryName != "" {
		runnerGroupQuery.Set("visible_to_repository", repositoryName)
	}
	runnerGroupEndpoint := fmt.Sprintf("%s/orgs/%s/actions/runner-groups?%s", c.baseURL, url.PathEscape(req.Organization), runnerGroupQuery.Encode())
	runnerGroupAllowed := false
	strictGroupMatches := 0
	var runnerGroupID int64
	var runnerGroupPagination githubPaginationGuard
	for runnerGroupEndpoint != "" {
		if err := runnerGroupPagination.visit(runnerGroupEndpoint); err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
		var groups struct {
			RunnerGroups []struct {
				ID                    int64    `json:"id"`
				Name                  string   `json:"name"`
				RestrictedToWorkflows bool     `json:"restricted_to_workflows"`
				SelectedWorkflows     []string `json:"selected_workflows"`
			} `json:"runner_groups"`
		}
		headers, err := c.doRaw(ctx, http.MethodGet, runnerGroupEndpoint, nil, token, http.StatusOK, &groups)
		if err != nil {
			return GitHubRunnerProviderPreflight{}, fmt.Errorf("query organization runner groups: %w", err)
		}
		for _, group := range groups.RunnerGroups {
			if !strings.EqualFold(group.Name, req.RunnerGroup) {
				continue
			}
			if req.ExpectedHeadSHA != "" {
				strictGroupMatches++
				if !group.RestrictedToWorkflows {
					continue
				}
			}
			if !group.RestrictedToWorkflows {
				runnerGroupAllowed = true
				runnerGroupID = group.ID
				continue
			}
			workflow := req.Workflow
			if resolvedWorkflowPath != "" {
				workflow = resolvedWorkflowPath
			}
			if selectedWorkflowsAllow(group.SelectedWorkflows, req.Repository, workflow, req.Ref) {
				runnerGroupAllowed = true
				runnerGroupID = group.ID
			}
		}
		runnerGroupEndpoint, err = c.nextPage(headers.Get("Link"))
		if err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
	}

	if req.ExpectedHeadSHA != "" && (strictGroupMatches != 1 || !runnerGroupAllowed || runnerGroupID != req.ExpectedRunnerGroupID) {
		return GitHubRunnerProviderPreflight{}, errors.New("strict pilot group authorization refused")
	}
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runners?per_page=100", c.baseURL, url.PathEscape(req.Organization))
	seen := map[string]string{}
	conflictSet := map[string]string{}
	checked := 0
	runnerCount := 0
	labelsObserved := 0
	labelsTruncated := false
	requestedRunnerName := strings.TrimSpace(req.RunnerName)
	var runnerPagination githubPaginationGuard
	for endpoint != "" {
		if err := runnerPagination.visit(endpoint); err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
		var out struct {
			TotalCount int `json:"total_count"`
			Runners    []struct {
				Name   string `json:"name"`
				Labels []struct {
					Name string `json:"name"`
				} `json:"labels"`
			} `json:"runners"`
		}
		headers, err := c.doRaw(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &out)
		if err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
		if out.TotalCount > checked {
			checked = out.TotalCount
		}
		runnerCount += len(out.Runners)
		for _, runner := range out.Runners {
			runnerName := strings.TrimSpace(runner.Name)
			if runnerName != "" && requestedRunnerName != "" && strings.EqualFold(runnerName, requestedRunnerName) {
				conflictSet[strings.ToLower(requestedRunnerName)] = requestedRunnerName
			}
			for _, label := range runner.Labels {
				name := strings.TrimSpace(label.Name)
				if name == "" {
					continue
				}
				labelsObserved++
				canonical := strings.ToLower(name)
				if requestedRunnerName != "" && strings.EqualFold(name, requestedRunnerName) {
					conflictSet[strings.ToLower(requestedRunnerName)] = requestedRunnerName
				}
				if _, exists := seen[canonical]; exists || len(seen) < maxPreflightExistingLabels {
					seen[canonical] = name
				} else {
					labelsTruncated = true
				}
			}
		}
		endpoint, err = c.nextPage(headers.Get("Link"))
		if err != nil {
			return GitHubRunnerProviderPreflight{}, err
		}
	}
	if checked == 0 {
		checked = runnerCount
	}
	existing := make([]string, 0, len(seen))
	for _, name := range seen {
		existing = append(existing, name)
	}
	conflicts := make([]string, 0, len(conflictSet))
	for _, name := range conflictSet {
		conflicts = append(conflicts, name)
	}
	sort.Strings(existing)
	sort.Strings(conflicts)
	return GitHubRunnerProviderPreflight{
		Organization:            req.Organization,
		RunnerGroup:             req.RunnerGroup,
		RunnerGroupID:           runnerGroupID,
		Ref:                     req.Ref,
		ResolvedWorkflowPath:    resolvedWorkflowPath,
		ResolvedRefSHA:          resolvedRefSHA,
		ExistingLabels:          existing,
		ConflictingLabels:       conflicts,
		LabelsObserved:          labelsObserved,
		ExistingLabelsTruncated: labelsTruncated,
		RunnerCountChecked:      checked,
		ActionsEnabled:          actionsEnabled,
		SelfHostedAllowed:       selfHostedAllowed && runnerGroupAllowed,
	}, nil
}

func (c *httpGitHubRunnerClient) workflowAndRefAllowed(ctx context.Context, owner, repo, workflow, ref, token string) (string, string, bool, error) {
	workflowEndpoint := fmt.Sprintf("%s/repos/%s/%s/actions/workflows/%s", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(strings.TrimSpace(workflow)))
	var workflowMetadata struct {
		ID    int64  `json:"id"`
		Path  string `json:"path"`
		State string `json:"state"`
	}
	if _, err := c.doRawAllowed(ctx, http.MethodGet, workflowEndpoint, nil, token, []int{http.StatusOK, http.StatusNotFound}, &workflowMetadata); err != nil {
		return "", "", false, fmt.Errorf("query repository workflow: %w", err)
	}
	if workflowMetadata.ID <= 0 || !strings.EqualFold(strings.TrimSpace(workflowMetadata.State), "active") {
		return "", "", false, nil
	}
	resolvedWorkflowPath := strings.TrimSpace(workflowMetadata.Path)
	requestedWorkflow := strings.TrimPrefix(strings.TrimSpace(workflow), ".github/workflows/")
	if _, err := strconv.ParseInt(requestedWorkflow, 10, 64); err != nil && strings.TrimPrefix(resolvedWorkflowPath, ".github/workflows/") != requestedWorkflow {
		return "", "", false, nil
	}
	resolvedSHA, allowed, err := c.repositoryRefExists(ctx, owner, repo, ref, token)
	return resolvedWorkflowPath, resolvedSHA, allowed, err
}

func (c *httpGitHubRunnerClient) repositoryRefExists(ctx context.Context, owner, repo, ref, token string) (string, bool, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", false, nil
	}
	if isFullGitSHA(ref) {
		endpoint := fmt.Sprintf("%s/repos/%s/%s/commits/%s", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(ref))
		var commit struct {
			SHA string `json:"sha"`
		}
		if _, err := c.doRawAllowed(ctx, http.MethodGet, endpoint, nil, token, []int{http.StatusOK, http.StatusNotFound}, &commit); err != nil {
			return "", false, fmt.Errorf("resolve repository commit: %w", err)
		}
		return commit.SHA, strings.EqualFold(commit.SHA, ref), nil
	}
	if explicit, ok := strings.CutPrefix(ref, "refs/"); ok {
		return c.gitReferenceExists(ctx, owner, repo, explicit, token)
	}
	branchSHA, branch, err := c.gitReferenceExists(ctx, owner, repo, "heads/"+ref, token)
	if err != nil {
		return "", false, err
	}
	tagSHA, tag, err := c.gitReferenceExists(ctx, owner, repo, "tags/"+ref, token)
	if err != nil {
		return "", false, err
	}
	if branch == tag {
		return "", false, nil
	}
	if branch {
		return branchSHA, true, nil
	}
	return tagSHA, true, nil
}

func (c *httpGitHubRunnerClient) gitReferenceExists(ctx context.Context, owner, repo, ref, token string) (string, bool, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/git/ref/%s", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(ref))
	var reference struct {
		Ref    string `json:"ref"`
		Object struct {
			Type string `json:"type"`
			SHA  string `json:"sha"`
		} `json:"object"`
	}
	if _, err := c.doRawAllowed(ctx, http.MethodGet, endpoint, nil, token, []int{http.StatusOK, http.StatusNotFound}, &reference); err != nil {
		return "", false, fmt.Errorf("resolve repository ref %q: %w", ref, err)
	}
	if reference.Ref == "" || reference.Object.SHA == "" {
		return "", false, nil
	}
	return c.resolveGitObjectCommitSHA(ctx, owner, repo, reference.Object.Type, reference.Object.SHA, token)
}

func (c *httpGitHubRunnerClient) resolveGitObjectCommitSHA(ctx context.Context, owner, repo, objectType, objectSHA, token string) (string, bool, error) {
	const maxAnnotatedTagDepth = 8
	seen := make(map[string]struct{}, maxAnnotatedTagDepth)
	for range maxAnnotatedTagDepth {
		objectType = strings.ToLower(strings.TrimSpace(objectType))
		objectSHA = strings.TrimSpace(objectSHA)
		if objectSHA == "" {
			return "", false, nil
		}
		if objectType == "" || objectType == "commit" {
			return objectSHA, true, nil
		}
		if objectType != "tag" {
			return "", false, fmt.Errorf("repository ref resolves to unsupported Git object type %q", objectType)
		}
		canonicalSHA := strings.ToLower(objectSHA)
		if _, exists := seen[canonicalSHA]; exists {
			return "", false, errors.New("annotated tag resolution contains a cycle")
		}
		seen[canonicalSHA] = struct{}{}
		endpoint := fmt.Sprintf("%s/repos/%s/%s/git/tags/%s", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(objectSHA))
		var tag struct {
			Object struct {
				Type string `json:"type"`
				SHA  string `json:"sha"`
			} `json:"object"`
		}
		if _, err := c.doRawAllowed(ctx, http.MethodGet, endpoint, nil, token, []int{http.StatusOK, http.StatusNotFound}, &tag); err != nil {
			return "", false, fmt.Errorf("resolve annotated tag %q: %w", objectSHA, err)
		}
		objectType = tag.Object.Type
		objectSHA = tag.Object.SHA
	}
	return "", false, fmt.Errorf("annotated tag resolution exceeds %d objects", maxAnnotatedTagDepth)
}

func (c *httpGitHubRunnerClient) GetWorkflowRun(ctx context.Context, owner, repo string, runID int64, token string) (GitHubWorkflowRun, error) {
	if runID <= 0 {
		return GitHubWorkflowRun{}, errors.New("run_id must be positive")
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), runID)
	var out GitHubWorkflowRun
	if err := c.do(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &out); err != nil {
		return GitHubWorkflowRun{}, err
	}
	if out.ID != runID {
		return GitHubWorkflowRun{}, fmt.Errorf("GitHub workflow run response id %d does not match requested run_id %d", out.ID, runID)
	}
	return out, nil
}

func selectedWorkflowsAllow(selectedWorkflows []string, repository, workflow, ref string) bool {
	workflowPath := strings.TrimPrefix(strings.TrimSpace(workflow), ".github/workflows/")
	workflowRef := strings.TrimSpace(ref)
	targets := make(map[string]struct{}, 2)
	switch {
	case strings.HasPrefix(workflowRef, "refs/"), isFullGitSHA(workflowRef):
		targets[workflowPath+"@"+workflowRef] = struct{}{}
	default:
		targets[workflowPath+"@refs/heads/"+workflowRef] = struct{}{}
		targets[workflowPath+"@refs/tags/"+workflowRef] = struct{}{}
	}
	matches := make(map[string]struct{}, len(targets))
	for _, selected := range selectedWorkflows {
		selectedRepository, selectedTarget, ok := splitSelectedWorkflow(selected)
		if !ok || !strings.EqualFold(selectedRepository, strings.TrimSuffix(strings.TrimSpace(repository), "/")) {
			continue
		}
		if _, ok := targets[selectedTarget]; ok {
			matches[selectedTarget] = struct{}{}
		}
	}
	return len(matches) == 1
}

func splitSelectedWorkflow(selected string) (string, string, bool) {
	const workflowDirectory = "/.github/workflows/"
	selectedRepository, selectedTarget, ok := strings.Cut(strings.TrimSpace(selected), workflowDirectory)
	return selectedRepository, selectedTarget, ok
}

func isFullGitSHA(value string) bool {
	if len(value) != 40 {
		return false
	}
	for _, char := range value {
		switch {
		case char >= '0' && char <= '9':
		case char >= 'a' && char <= 'f':
		case char >= 'A' && char <= 'F':
		default:
			return false
		}
	}
	return true
}

func (c *httpGitHubRunnerClient) DispatchWorkflow(ctx context.Context, owner, repo, workflow, ref string, inputs map[string]string, expectedWorkflowPath, expectedHeadSHA, token string) (GitHubWorkflowDispatch, error) {
	if strings.TrimSpace(ref) == "" {
		ref = "main"
	}
	if !isFullGitSHA(expectedHeadSHA) {
		return GitHubWorkflowDispatch{}, errors.New("expected_head_sha must be a full Git commit SHA")
	}
	wantWorkflow := strings.TrimPrefix(strings.TrimSpace(expectedWorkflowPath), ".github/workflows/")
	if wantWorkflow == "" {
		return GitHubWorkflowDispatch{}, errors.New("expected_workflow_path is required")
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/workflows/%s/dispatches", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(workflow))
	body := githubWorkflowDispatchRequest{Ref: ref, Inputs: inputs}
	var out GitHubWorkflowDispatch
	client := c.httpClient
	if client == nil {
		client = http.DefaultClient
	}
	// Dispatch is non-idempotent. Refuse redirect replay without changing the
	// shared client's verification, cleanup, or other request behavior.
	dispatchClient := *client
	dispatchClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return errors.New("GitHub workflow dispatch redirects are forbidden")
	}
	if _, err := c.doRawAllowedWithClient(ctx, http.MethodPost, endpoint, body, token, []int{http.StatusOK}, &out, &dispatchClient); err != nil {
		return GitHubWorkflowDispatch{}, err
	}
	if out.WorkflowRunID <= 0 || strings.TrimSpace(out.RunURL) == "" || strings.TrimSpace(out.HTMLURL) == "" {
		return GitHubWorkflowDispatch{}, errors.New("GitHub workflow dispatch response missing run identity")
	}
	var run GitHubWorkflowRun
	var verificationErr error
	for attempt := 0; attempt < workflowDispatchVerificationAttempts; attempt++ {
		run, verificationErr = c.GetWorkflowRun(ctx, owner, repo, out.WorkflowRunID, token)
		if verificationErr == nil {
			break
		}
		if attempt == workflowDispatchVerificationAttempts-1 {
			break
		}
		timer := time.NewTimer(workflowDispatchVerificationRetryInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			verificationErr = errors.Join(verificationErr, ctx.Err())
			attempt = workflowDispatchVerificationAttempts - 1
		}
	}
	if verificationErr != nil {
		out.Verification = "uncertain"
		return out, fmt.Errorf("%w: %v", errWorkflowDispatchVerificationUncertain, verificationErr)
	}
	runPath, _, _ := strings.Cut(strings.TrimSpace(run.Path), "@")
	if strings.TrimPrefix(runPath, ".github/workflows/") != wantWorkflow || !strings.EqualFold(strings.TrimSpace(run.HeadSHA), expectedHeadSHA) {
		return GitHubWorkflowDispatch{}, fmt.Errorf("dispatched workflow run identity does not match authorized workflow and head SHA")
	}
	out.ValidatedHeadSHA = strings.ToLower(expectedHeadSHA)
	out.Verification = "verified"
	return out, nil
}

func (c *httpGitHubRunnerClient) ListWorkflowRuns(ctx context.Context, owner, repo, workflow string, createdAfter time.Time, token string) ([]GitHubWorkflowRun, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/workflows/%s/runs", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(workflow))
	query := url.Values{}
	query.Set("event", "workflow_dispatch")
	query.Set("per_page", "20")
	if !createdAfter.IsZero() {
		query.Set("created", ">="+createdAfter.UTC().Format(time.RFC3339))
	}
	endpoint += "?" + query.Encode()
	runs := make([]GitHubWorkflowRun, 0)
	var pagination githubPaginationGuard
	for endpoint != "" {
		if err := pagination.visit(endpoint); err != nil {
			return nil, err
		}
		var out struct {
			WorkflowRuns []GitHubWorkflowRun `json:"workflow_runs"`
		}
		headers, err := c.doRaw(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &out)
		if err != nil {
			return nil, err
		}
		runs = append(runs, out.WorkflowRuns...)
		endpoint, err = c.nextPage(headers.Get("Link"))
		if err != nil {
			return nil, err
		}
	}
	return runs, nil
}

func (c *httpGitHubRunnerClient) ListWorkflowRunJobs(ctx context.Context, owner, repo string, runID int64, token string) ([]GitHubWorkflowJob, error) {
	if runID <= 0 {
		return nil, errors.New("run_id must be positive")
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d/jobs?per_page=100", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), runID)
	jobs := make([]GitHubWorkflowJob, 0)
	var pagination githubPaginationGuard
	for endpoint != "" {
		if err := pagination.visit(endpoint); err != nil {
			return nil, err
		}
		var out struct {
			Jobs []GitHubWorkflowJob `json:"jobs"`
		}
		headers, err := c.doRaw(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &out)
		if err != nil {
			return nil, err
		}
		for _, job := range out.Jobs {
			if job.RunID == 0 {
				job.RunID = runID
			}
			jobs = append(jobs, job)
		}
		endpoint, err = c.nextPage(headers.Get("Link"))
		if err != nil {
			return nil, err
		}
	}
	return jobs, nil
}

func (c *httpGitHubRunnerClient) do(ctx context.Context, method, endpoint string, body any, token string, wantStatus int, out any) error {
	_, err := c.doRaw(ctx, method, endpoint, body, token, wantStatus, out)
	return err
}

func (c *httpGitHubRunnerClient) doRaw(ctx context.Context, method, endpoint string, body any, token string, wantStatus int, out any) (http.Header, error) {
	return c.doRawAllowed(ctx, method, endpoint, body, token, []int{wantStatus}, out)
}

func (c *httpGitHubRunnerClient) doRunnerDelete(ctx context.Context, endpoint, token string) error {
	_, err := c.doRawAllowed(ctx, http.MethodDelete, endpoint, nil, token, []int{http.StatusNoContent, http.StatusNotFound}, nil)
	return err
}

func (c *httpGitHubRunnerClient) doRawAllowed(ctx context.Context, method, endpoint string, body any, token string, wantStatuses []int, out any) (http.Header, error) {
	return c.doRawAllowedWithClient(ctx, method, endpoint, body, token, wantStatuses, out, c.httpClient)
}

func (c *httpGitHubRunnerClient) doRawAllowedWithClient(ctx context.Context, method, endpoint string, body any, token string, wantStatuses []int, out any, client *http.Client) (http.Header, error) {
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("github token is required")
	}
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal github runner request: %w", err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return nil, fmt.Errorf("build github runner request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", "workflow-plugin-github")
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("github runner request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	ok := false
	for _, status := range wantStatuses {
		if resp.StatusCode == status {
			ok = true
			break
		}
	}
	if !ok {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 2048))
		return nil, fmt.Errorf("github runner request returned %s", resp.Status)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.Header, nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return nil, fmt.Errorf("decode github runner response: %w", err)
	}
	return resp.Header, nil
}

func githubNextLink(header string) string {
	for part := range strings.SplitSeq(header, ",") {
		part = strings.TrimSpace(part)
		if !strings.Contains(part, `rel="next"`) {
			continue
		}
		start := strings.IndexByte(part, '<')
		end := strings.IndexByte(part, '>')
		if start >= 0 && end > start+1 {
			return part[start+1 : end]
		}
	}
	return ""
}

func (c *httpGitHubRunnerClient) nextPage(linkHeader string) (string, error) {
	next := githubNextLink(linkHeader)
	if next == "" {
		return "", nil
	}
	base, err := url.Parse(c.baseURL)
	if err != nil || base.Scheme == "" || base.Host == "" {
		return "", errors.New("configured GitHub API URL is invalid")
	}
	reference, err := url.Parse(next)
	if err != nil {
		return "", fmt.Errorf("parse GitHub pagination link: %w", err)
	}
	resolved := base.ResolveReference(reference)
	if resolved.User != nil || !strings.EqualFold(resolved.Scheme, base.Scheme) || !strings.EqualFold(resolved.Host, base.Host) {
		return "", fmt.Errorf("GitHub pagination origin %q does not match configured API origin %q", resolved.Scheme+"://"+resolved.Host, base.Scheme+"://"+base.Host)
	}
	return resolved.String(), nil
}

func validateJITRunnerIdentity(workflow, ref, runnerName, runnerGroup string, labels []string) error {
	if strings.TrimSpace(workflow) == "" || strings.TrimSpace(ref) == "" || strings.TrimSpace(runnerName) == "" || strings.TrimSpace(runnerGroup) == "" {
		return fmt.Errorf("%w: workflow, ref, runner_name, and runner_group are required", errInvalidJITIdentity)
	}
	remainder, ok := strings.CutPrefix(runnerName, "wfc-")
	if !ok {
		return fmt.Errorf("%w: runner_name must use the wfc environment prefix", errInvalidJITIdentity)
	}
	environment, suffix, ok := strings.Cut(remainder, "-ghp-linux-")
	if !ok || environment == "" || suffix == "" {
		return fmt.Errorf("%w: runner_name must identify an environment-scoped Linux GitHub provider runner", errInvalidJITIdentity)
	}
	expected := map[string]struct{}{
		"self-hosted":            {},
		"linux":                  {},
		runnerName:               {},
		"wfc-ghp-" + environment: {},
		"wfc-ghp-ephemeral":      {},
	}
	if len(labels) != len(expected) {
		return fmt.Errorf("%w: labels must be the exact provider-owned runner label set", errInvalidJITIdentity)
	}
	seen := make(map[string]struct{}, len(labels))
	for _, label := range labels {
		if _, ok := expected[label]; !ok {
			return fmt.Errorf("%w: label %q is not provider-owned", errInvalidJITIdentity, label)
		}
		if _, duplicated := seen[label]; duplicated {
			return fmt.Errorf("%w: label %q is duplicated", errInvalidJITIdentity, label)
		}
		seen[label] = struct{}{}
	}
	return nil
}

func parseOrganization(organization string) (string, error) {
	organization = strings.TrimSpace(organization)
	if organization == "" {
		return "", errors.New("organization is required")
	}
	if strings.Contains(organization, "/") || strings.ContainsAny(organization, " \t\r\n") || strings.Contains(organization, "..") {
		return "", errors.New("organization contains invalid characters")
	}
	return organization, nil
}

func canonicalOrganization(organization string) string {
	return strings.ToLower(strings.TrimSpace(organization))
}

func parseRepository(repository string) (string, string, string, error) {
	repository = strings.TrimSpace(repository)
	owner, repo, ok := strings.Cut(repository, "/")
	if !ok || owner == "" || repo == "" || strings.Contains(repo, "/") {
		return "", "", "", errors.New("repository must be owner/name")
	}
	if strings.ContainsAny(repository, " \t\r\n") || strings.Contains(repository, "..") {
		return "", "", "", errors.New("repository contains invalid characters")
	}
	return owner, repo, canonicalRepository(repository), nil
}

func canonicalRepository(repository string) string {
	owner, repo, _ := strings.Cut(repository, "/")
	return strings.ToLower(owner) + "/" + strings.ToLower(repo)
}
