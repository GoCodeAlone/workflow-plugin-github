// Package runnertransport provides typed transport primitives.
// Callers must establish authorization and approved-target preflight before
// invoking these primitives. They do not grant lifecycle or cleanup authority.
package runnertransport

import (
	"context"
	"errors"
	"strings"
)

type JITRequest struct {
	Organization  string
	RunnerName    string
	RunnerGroupID int64
	Labels        []string
}

type JITBody struct {
	Name          string   `json:"name"`
	RunnerGroupID int64    `json:"runner_group_id"`
	WorkFolder    string   `json:"work_folder"`
	Labels        []string `json:"labels"`
}

type JITResponse struct {
	Runner struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	} `json:"runner"`
	EncodedJITConfig string `json:"encoded_jit_config"`
}

// JITExchange performs one creation request. Authentication and endpoint
// selection belong to the trusted adapter, not to JITRequest.
// An exchange error never authorizes a retry.
type JITExchange func(context.Context, string, JITBody) (JITResponse, error)

type JITResult struct {
	RunnerID         int64
	RunnerName       string
	EncodedJITConfig string
}

// GenerateJIT preserves the existing provider request and response checks.
// It invokes exchange at most once and retains a known runner ID when a
// successful HTTP response fails identity/configuration validation.
func GenerateJIT(
	ctx context.Context,
	req JITRequest,
	exchange JITExchange,
) (JITResult, error) {
	if strings.TrimSpace(req.Organization) == "" ||
		strings.TrimSpace(req.RunnerName) == "" {
		return JITResult{}, errors.New("organization and runner_name are required")
	}
	if req.RunnerGroupID <= 0 {
		return JITResult{}, errors.New("runner_group_id must be positive")
	}
	if exchange == nil {
		return JITResult{}, errors.New("JIT exchange is required")
	}
	body := JITBody{
		Name:          req.RunnerName,
		RunnerGroupID: req.RunnerGroupID,
		WorkFolder:    "_work",
		Labels:        append([]string(nil), req.Labels...),
	}
	response, err := exchange(ctx, req.Organization, body)
	if err != nil {
		return JITResult{}, err
	}
	if response.Runner.ID <= 0 ||
		response.Runner.Name != req.RunnerName ||
		strings.TrimSpace(response.EncodedJITConfig) == "" {
		validationErr := errors.New(
			"github JIT config response missing exact runner identity or encoded configuration",
		)
		if response.Runner.ID <= 0 {
			return JITResult{}, validationErr
		}
		return JITResult{
			RunnerID: response.Runner.ID, RunnerName: response.Runner.Name,
		}, validationErr
	}
	return JITResult{
		RunnerID:         response.Runner.ID,
		RunnerName:       response.Runner.Name,
		EncodedJITConfig: response.EncodedJITConfig,
	}, nil
}
