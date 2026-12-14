package runnerapi

import (
	"context"
	"errors"
	"strings"
)

const ApprovedDispatchContractV1 = "github.runner_dispatch.approved-head.v1"

func validateApprovedDispatchIdentity(contract, sha, ref string) error {
	if contract != ApprovedDispatchContractV1 || !isFullGitSHA(sha) || sha != strings.ToLower(sha) || ref != "refs/heads/main" {
		return errors.New("approved dispatch requires its exact contract, refs/heads/main, and a lowercase full approved SHA")
	}
	return nil
}

func validateApprovedDispatchPreflight(req GitHubRunnerProviderPreflightRequest, result *GitHubRunnerProviderPreflight) error {
	if req.DispatchContract == "" && req.ApprovedDispatchHeadSHA == "" {
		return nil
	}
	if err := validateApprovedDispatchIdentity(req.DispatchContract, req.ApprovedDispatchHeadSHA, req.Ref); err != nil {
		return err
	}
	if req.ExpectedHeadSHA != "" || req.ExpectedRunnerGroupID != 0 || req.ExpectedRepositoryID != 0 {
		return errors.New("approved dispatch cannot be combined with strict preflight identity")
	}
	if result != nil && (result.Ref != req.Ref || result.ResolvedRefSHA != req.ApprovedDispatchHeadSHA) {
		return errors.New("approved dispatch preflight revision drift")
	}
	return nil
}

// ApprovedDispatchExpectedSHA compares observed evidence, then returns the
func (c *httpGitHubRunnerClient) DispatchApprovedWorkflow(ctx context.Context, owner, repo, workflow, ref string, inputs map[string]string, expectedWorkflowPath, contract, approvedSHA, token string) (GitHubWorkflowDispatch, error) {
	if err := validateApprovedDispatchIdentity(contract, approvedSHA, ref); err != nil {
		return GitHubWorkflowDispatch{}, err
	}
	path, observedSHA, allowed, err := c.workflowAndRefAllowed(ctx, owner, repo, workflow, ref, token)
	if err != nil {
		return GitHubWorkflowDispatch{}, err
	}
	if !allowed || observedSHA != approvedSHA || strings.TrimPrefix(path, ".github/workflows/") != strings.TrimPrefix(expectedWorkflowPath, ".github/workflows/") {
		return GitHubWorkflowDispatch{}, errors.New("approved dispatch revision drift before POST")
	}
	// A mutable ref can still move between this read and POST. This is not an
	// atomic GitHub compare-and-dispatch operation; retain exact run validation.
	return c.DispatchWorkflow(ctx, owner, repo, workflow, ref, inputs, expectedWorkflowPath, approvedSHA, token)
}
