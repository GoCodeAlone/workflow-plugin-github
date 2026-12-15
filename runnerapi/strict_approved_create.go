package runnerapi

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// NewStrictApprovedCreate retains numeric repository/group and workflow identity
// pins while composing the existing single-use approved creation lifecycle.
// expectedWorkflowPath and target are trusted reviewed configuration. The
// resolver must independently establish installation custody. The caller still
// owns durable admission and reconciliation; GitHub preflight and creation are
// not an atomic operation against concurrent GitHub policy/ref changes.
func NewStrictApprovedCreate(binding InstallationBinding, target GitHubRunnerProviderPreflightRequest, expectedWorkflowPath string, resolve InstallationCredentialResolver, transport http.RoundTripper) (*ApprovedCreate, error) {
	id, err := strconv.ParseInt(target.Workflow, 10, 64)
	filename, ok := strings.CutPrefix(expectedWorkflowPath, ".github/workflows/")
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != target.Workflow || !ok || filename == "" ||
		strings.TrimSpace(filename) != filename || strings.ContainsAny(filename, "/\\\x00\r\n\t") || strings.Contains(filename, "..") ||
		!(strings.HasSuffix(filename, ".yml") || strings.HasSuffix(filename, ".yaml")) ||
		target.ExpectedRepositoryID <= 0 || target.ExpectedRunnerGroupID <= 0 ||
		target.ExpectedHeadSHA != target.ApprovedDispatchHeadSHA ||
		ValidateStrictPilotRevision(target.Ref, target.ExpectedHeadSHA) != nil || transport == nil {
		return nil, ErrApprovedCreateRefused
	}
	// The public validator intentionally rejects combined strict/approved input.
	// Only this private adapter translates views, retaining every original pin.
	approved := target
	approved.ExpectedRepositoryID, approved.ExpectedRunnerGroupID = 0, 0
	approved.ExpectedHeadSHA = ""
	c, err := NewApprovedCreate(binding, approved, resolve, strictCreateEvidenceTransport{transport})
	if err != nil {
		return nil, err
	}
	strict := target
	strict.Labels = slices.Clone(target.Labels)
	strict.DispatchContract, strict.ApprovedDispatchHeadSHA = "", ""
	strict.Workflow = filename
	client := c.client.(*httpGitHubRunnerClient)
	c.client = &strictApprovedCreateClient{GitHubRunnerClient: client, http: client, target: strict, workflowID: id, workflowPath: expectedWorkflowPath}
	return c, nil
}

// Reuse the reviewed bounded evidence reader for GETs. JIT POST handling stays
// in the existing transport and creation lifecycle (including unknown outcome).
type strictCreateEvidenceTransport struct{ base http.RoundTripper }

func (t strictCreateEvidenceTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodGet {
		return (approvedDispatchEvidenceTransport{base: t.base}).RoundTrip(r)
	}
	return t.base.RoundTrip(r)
}

type strictApprovedCreateClient struct {
	GitHubRunnerClient
	http         *httpGitHubRunnerClient
	target       GitHubRunnerProviderPreflightRequest
	workflowID   int64
	workflowPath string
	ready        bool
}

func (c *strictApprovedCreateClient) verifyWorkflow(ctx context.Context, token string) error {
	owner, repo, _, err := parseRepository(c.target.Repository)
	if err != nil {
		return ErrApprovedCreateRefused
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/workflows/%d", c.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), c.workflowID)
	var out struct {
		ID    int64  `json:"id"`
		Path  string `json:"path"`
		State string `json:"state"`
	}
	if c.http.do(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &out) != nil || out.ID != c.workflowID || out.Path != c.workflowPath || out.State != "active" {
		return ErrApprovedCreateRefused
	}
	return nil
}
func (c *strictApprovedCreateClient) PreflightOrg(ctx context.Context, _ GitHubRunnerProviderPreflightRequest, token string) (GitHubRunnerProviderPreflight, error) {
	c.ready = false
	if err := c.verifyWorkflow(ctx, token); err != nil {
		return GitHubRunnerProviderPreflight{}, err
	}
	request := c.target
	request.Labels = slices.Clone(c.target.Labels)
	out, err := c.http.PreflightOrg(ctx, request, token)
	if err != nil || out.RunnerGroupID != c.target.ExpectedRunnerGroupID || out.ResolvedWorkflowPath != c.workflowPath || out.ResolvedRefSHA != c.target.ExpectedHeadSHA || out.Ref != c.target.Ref {
		return GitHubRunnerProviderPreflight{}, ErrApprovedCreateRefused
	}
	if err := c.verifyWorkflow(ctx, token); err != nil {
		return GitHubRunnerProviderPreflight{}, err
	}
	c.ready = true
	return out, nil
}
func (c *strictApprovedCreateClient) GenerateOrgJITConfig(ctx context.Context, req GitHubRunnerJITConfigRequest, token string) (GitHubRunnerJITConfig, error) {
	ready := c.ready
	c.ready = false
	if !ready || ctx.Err() != nil || req.Organization != c.target.Organization || req.RunnerName != c.target.RunnerName || req.RunnerGroupID != c.target.ExpectedRunnerGroupID || !slices.Equal(req.Labels, c.target.Labels) {
		return GitHubRunnerJITConfig{}, ErrApprovedCreateRefused
	}
	return c.http.GenerateOrgJITConfig(ctx, req, token)
}
