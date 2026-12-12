package internal

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

// ApprovedDispatchContractV1 negotiates dispatch semantics; it is not authentication.
// The admitting caller must bind this tuple and the provider bytes to its task.
const ApprovedDispatchContractV1 = "github.runner_dispatch.approved-head.v1"

func validateApprovedDispatchIdentity(contract, sha, ref string) error {
	if contract != ApprovedDispatchContractV1 || !isFullGitSHA(sha) || sha != strings.ToLower(sha) || ref != "refs/heads/main" {
		return errors.New("approved dispatch requires its exact contract, refs/heads/main, and a lowercase full approved SHA")
	}
	return nil
}

func ValidateApprovedDispatchRequest(req EphemeralRunnerJobRequest) error {
	if req.DispatchContract == "" && req.ApprovedDispatchHeadSHA == "" {
		return nil
	}
	if err := validateApprovedDispatchIdentity(req.DispatchContract, req.ApprovedDispatchHeadSHA, req.Ref); err != nil {
		return err
	}
	if req.Mode != EphemeralRunnerJobModeDispatchThenWait || req.ExpectedHeadSHA != "" || req.ExpectedRunAttempt != 0 || req.ExpectedRunnerGroupID != 0 || req.ExpectedRepositoryID != 0 || req.WorkflowRunID != 0 || req.WorkflowJobID != 0 {
		return errors.New("approved dispatch cannot be combined with attachment identity")
	}
	return nil
}

// Preserve field presence until validation: a malformed supplied tuple must not
// be normalized into an absent, legacy request.
func approvedDispatchArgs(args map[string]any) (string, string, error) {
	contractValue, hasContract := args["dispatch_contract"]
	shaValue, hasSHA := args["approved_dispatch_head_sha"]
	if !hasContract && !hasSHA {
		return "", "", nil
	}
	contract, contractOK := contractValue.(string)
	sha, shaOK := shaValue.(string)
	ref, refOK := args["ref"].(string)
	if !hasContract || !hasSHA || !contractOK || !shaOK || !refOK {
		return "", "", errors.New("approved dispatch tuple must contain strings")
	}
	if err := validateApprovedDispatchIdentity(contract, sha, ref); err != nil {
		return "", "", err
	}
	return contract, sha, nil
}

// The direct module API receives a map rather than the HTTP raw object. Check
// caller key presence before stringArg/strictIDArg can erase or normalize it.
func approvedDispatchMethodArgs(args map[string]any, dispatch bool) (string, string, error) {
	for key := range args {
		for _, canonical := range []string{"dispatch_contract", "approved_dispatch_head_sha"} {
			if key != canonical && strings.EqualFold(key, canonical) {
				return "", "", errors.New("approved dispatch argument key is not canonical")
			}
		}
	}
	contract, sha, err := approvedDispatchArgs(args)
	if err != nil || contract == "" {
		return contract, sha, err
	}
	for key := range args {
		for _, strict := range []string{"expected_head_sha", "expected_run_attempt", "expected_runner_group_id", "expected_repository_id", "workflow_run_id", "workflow_job_id"} {
			if !strings.EqualFold(key, strict) {
				continue
			}
			if dispatch && key == "expected_head_sha" {
				if expected, ok := args[key].(string); ok && expected == sha {
					continue
				}
			}
			return "", "", errors.New("approved dispatch cannot include attachment arguments")
		}
	}
	if dispatch {
		if expected, ok := args["expected_head_sha"].(string); !ok || expected != sha {
			return "", "", errors.New("approved dispatch expected SHA conflicts")
		}
	}
	return contract, sha, nil
}

func withApprovedDispatchArgs(args map[string]any, contract, sha json.RawMessage) map[string]any {
	for key, raw := range map[string]json.RawMessage{"dispatch_contract": contract, "approved_dispatch_head_sha": sha} {
		if len(raw) != 0 {
			var value any
			// The outer decoder already checked syntax. Retain null/non-string
			// values so approvedDispatchArgs refuses instead of taking legacy.
			if err := json.Unmarshal(raw, &value); err != nil {
				value = nil
			}
			args[key] = value
		}
	}
	return args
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
// approved input unchanged. Legacy callers keep their existing observed SHA.
func ApprovedDispatchExpectedSHA(req EphemeralRunnerJobRequest, preflight *GitHubRunnerProviderPreflight) (string, error) {
	if err := ValidateApprovedDispatchRequest(req); err != nil {
		return "", err
	}
	if preflight == nil {
		return "", errors.New("dispatch preflight is required")
	}
	if req.DispatchContract == "" {
		return preflight.ResolvedRefSHA, nil
	}
	if preflight.Ref != req.Ref || preflight.ResolvedRefSHA != req.ApprovedDispatchHeadSHA {
		return "", errors.New("approved dispatch preflight revision drift")
	}
	return req.ApprovedDispatchHeadSHA, nil
}

type approvedWorkflowDispatcher interface {
	DispatchApprovedWorkflow(context.Context, string, string, string, string, map[string]string, string, string, string, string) (GitHubWorkflowDispatch, error)
}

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
