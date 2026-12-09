package internal

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ValidateStrictPilotRevision separates branch authorization from immutable input.
// This opt-in contract deliberately has no branch, tag, or SHA fallback.
func ValidateStrictPilotRevision(ref, expectedSHA string) error {
	if ref != "refs/heads/main" || !isFullGitSHA(expectedSHA) || expectedSHA != strings.ToLower(expectedSHA) {
		return errors.New("strict pilot requires refs/heads/main and a lowercase full expected head SHA")
	}
	return nil
}

func (c *httpGitHubRunnerClient) verifyStrictPilotRef(ctx context.Context, owner, repo, ref, sha, token string) error {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/git/ref/heads/main", c.baseURL, url.PathEscape(owner), url.PathEscape(repo))
	var got struct {
		Ref    string `json:"ref"`
		Object struct {
			Type string `json:"type"`
			SHA  string `json:"sha"`
		} `json:"object"`
	}
	if err := c.do(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &got); err != nil {
		return err
	}
	if got.Ref != ref || got.Object.Type != "commit" || got.Object.SHA != sha {
		return errors.New("strict pilot branch identity or revision drift")
	}
	return nil
}

// Zero means absent only. Invalid supplied values remain nonzero and fail closed.
func strictIDArg(args map[string]any, key string) int64 {
	value, ok := args[key]
	if !ok || value == nil || value == "" {
		return 0
	}
	if text, ok := value.(string); ok {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || n <= 0 || strconv.FormatInt(n, 10) != text {
			return -1
		}
		return n
	}
	n, err := int64Arg(args, key)
	if err != nil || n <= 0 {
		return -1
	}
	return n
}

func (c *httpGitHubRunnerClient) verifyStrictPilotGroup(ctx context.Context, req GitHubRunnerProviderPreflightRequest, token string) error {
	var repository struct {
		ID       int64  `json:"id"`
		FullName string `json:"full_name"`
		Private  *bool  `json:"private"`
	}
	if err := c.do(ctx, http.MethodGet, c.baseURL+"/repos/"+req.Repository, nil, token, http.StatusOK, &repository); err != nil {
		return err
	}
	if repository.ID != req.ExpectedRepositoryID || !strings.EqualFold(repository.FullName, req.Repository) || repository.Private == nil || !*repository.Private {
		return errors.New("strict private repository identity mismatch")
	}
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runner-groups/%d", c.baseURL, url.PathEscape(req.Organization), req.ExpectedRunnerGroupID)
	var group struct {
		ID           int64    `json:"id"`
		Name         string   `json:"name"`
		Visibility   string   `json:"visibility"`
		AllowsPublic *bool    `json:"allows_public_repositories"`
		Restricted   *bool    `json:"restricted_to_workflows"`
		Selected     []string `json:"selected_workflows"`
	}
	if err := c.do(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &group); err != nil {
		return err
	}
	expected := strings.TrimPrefix(req.Workflow, ".github/workflows/") + "@" + req.Ref
	selectedRepo, selectedWorkflow, selectedOK := "", "", false
	if len(group.Selected) == 1 {
		selectedRepo, selectedWorkflow, selectedOK = splitSelectedWorkflow(group.Selected[0])
	}
	if group.ID != req.ExpectedRunnerGroupID || group.Name != req.RunnerGroup || group.Visibility != "selected" || group.AllowsPublic == nil || *group.AllowsPublic || group.Restricted == nil || !*group.Restricted || len(group.Selected) != 1 || !selectedOK || !strings.EqualFold(selectedRepo, req.Repository) || selectedWorkflow != expected {
		return errors.New("strict singleton group policy mismatch")
	}
	var selected struct {
		Total        int `json:"total_count"`
		Repositories []struct {
			ID       int64  `json:"id"`
			FullName string `json:"full_name"`
			Private  *bool  `json:"private"`
		} `json:"repositories"`
	}
	headers, err := c.doRaw(ctx, http.MethodGet, endpoint+"/repositories?per_page=100", nil, token, http.StatusOK, &selected)
	if err != nil {
		return err
	}
	if headers.Get("Link") != "" || selected.Total != 1 || len(selected.Repositories) != 1 {
		return errors.New("strict repository selection is not singleton")
	}
	got := selected.Repositories[0]
	if got.ID != req.ExpectedRepositoryID || !strings.EqualFold(got.FullName, req.Repository) || got.Private == nil || !*got.Private {
		return errors.New("strict group repository identity mismatch")
	}
	return nil
}

func (c *httpGitHubRunnerClient) ListWorkflowRunAttemptJobs(ctx context.Context, owner, repo string, runID, attempt int64, token string) ([]GitHubWorkflowJob, error) {
	if runID <= 0 || attempt <= 0 {
		return nil, errors.New("exact run and attempt required")
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/actions/runs/%d/attempts/%d/jobs?per_page=100", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), runID, attempt)
	var out struct {
		Total int                 `json:"total_count"`
		Jobs  []GitHubWorkflowJob `json:"jobs"`
	}
	headers, err := c.doRaw(ctx, http.MethodGet, endpoint, nil, token, http.StatusOK, &out)
	if err != nil {
		return nil, err
	}
	if headers.Get("Link") != "" || out.Total != len(out.Jobs) || out.Total > 100 {
		return nil, errors.New("attempt jobs incomplete or over budget")
	}
	seen := map[int64]bool{}
	for _, job := range out.Jobs {
		if job.ID <= 0 || job.RunID != runID || seen[job.ID] {
			return nil, errors.New("attempt job identity missing or ambiguous")
		}
		seen[job.ID] = true
	}
	return out.Jobs, nil
}
