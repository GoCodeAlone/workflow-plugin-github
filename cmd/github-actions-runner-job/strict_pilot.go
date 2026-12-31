package main

import (
	"context"
	"errors"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
	"net/http"
	"net/url"
)

func (d *runnerDriver) strictPilotBeforeJIT(ctx context.Context, mode internal.EphemeralRunnerJobMode, spec internal.EphemeralRunnerJobSpec) error {
	req := d.req
	if req.ExpectedHeadSHA == "" && req.ExpectedRunAttempt == 0 && req.ExpectedRunnerGroupID == 0 && req.ExpectedRepositoryID == 0 {
		if capturedAuthorityConfigured() {
			return errors.New("captured pilot requires strict tuple")
		}
		return nil
	}
	if err := internal.ValidateStrictPilotRevision(req.Ref, req.ExpectedHeadSHA); err != nil {
		return err
	}
	if req.ExpectedRunnerGroupID <= 0 || req.ExpectedRepositoryID <= 0 {
		return errors.New("strict group/repository identity missing")
	}
	if mode != internal.EphemeralRunnerJobModeAttachToQueued || req.ExpectedRunAttempt <= 0 || req.WorkflowRunID <= 0 || req.WorkflowJobID <= 0 {
		return errors.New("strict pilot requires exact queued run, attempt, and job")
	}
	body := struct {
		Repository            string   `json:"repository"`
		Workflow              string   `json:"workflow"`
		Ref                   string   `json:"ref"`
		ExpectedRunnerGroupID int64    `json:"expected_runner_group_id,omitempty"`
		ExpectedRepositoryID  int64    `json:"expected_repository_id,omitempty"`
		ExpectedHeadSHA       string   `json:"expected_head_sha"`
		RunnerName            string   `json:"runner_name"`
		RunnerGroup           string   `json:"runner_group"`
		Labels                []string `json:"labels"`
	}{req.Repository, req.Workflow, req.Ref, req.ExpectedRunnerGroupID, req.ExpectedRepositoryID, req.ExpectedHeadSHA, spec.RunnerName, spec.RunnerGroup, spec.Labels}
	var preflight internal.GitHubRunnerProviderPreflight
	path := "/v1/actions/orgs/" + url.PathEscape(req.Organization) + "/runners/preflight"
	if err := d.sidecar.do(ctx, http.MethodPost, path, body, http.StatusOK, &preflight); err != nil {
		return err
	}
	if err := validateJITPreflight(req, spec, &preflight); err != nil {
		return err
	}
	if preflight.ExistingLabelsTruncated {
		return errors.New("strict preflight label evidence is incomplete")
	}
	return d.validateQueuedAttachedGitHubJob(ctx, spec, preflight.ResolvedWorkflowPath, preflight.ResolvedRefSHA)
}
