package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// These are operator process inputs, never task JSON. Both absent retains legacy
// behavior; partial/unknown input refuses, never falls back to path inference.
func capturedAuthorityConfigured() bool {
	return os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256") != "" || os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME") != ""
}
func (d *runnerDriver) capturedAuthorityBeforeAttach(ctx context.Context) (bool, error) {
	if !capturedAuthorityConfigured() {
		return false, nil
	}
	bad := errors.New("captured authority unavailable")
	digest := os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256")
	name := os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME")
	if len(digest) != 71 || !strings.HasPrefix(digest, "sha256:") || name == "" || strings.TrimSpace(name) != name || len(name) > 256 {
		return false, bad
	}
	for _, c := range digest[7:] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false, bad
		}
	}
	if d.sidecar == nil || d.sidecar.http == nil {
		return false, bad
	}
	u, err := url.Parse(d.sidecar.baseURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return false, bad
	}
	if t, ok := d.sidecar.http.Transport.(*http.Transport); ok && t.TLSClientConfig != nil && t.TLSClientConfig.InsecureSkipVerify {
		return false, bad
	}
	// Retain existing trusted transport/CA, but decline every redirect locally.
	c := *d.sidecar
	h := *c.http
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.http = &h
	q := internal.CapturedAuthorityForRequest(d.req, digest, name)
	var out internal.CapturedAuthorityResponse
	if c.do(ctx, http.MethodPost, internal.CapturedAuthorityPath, q, http.StatusOK, &out) != nil || out.Status != "captured-authority-only-not-job-eligibility" || out.RequestHash != internal.CapturedAuthorityRequestHash(q) {
		return false, bad
	}
	d.capturedProof = &capturedPreJITProof{requestKey: d.capturedRequestKey(), client: d.sidecar, validUntil: time.Now().Add(30 * time.Second)}
	return true, nil
}

// Retained process-local evidence belongs only to the same request/client and
// successful JIT acknowledgment. It cannot be reused for another registration.
type capturedPreJITProof struct {
	registrationID int64
	acknowledged   bool
	requestKey     string
	client         *providerSidecarClient
	validUntil     time.Time
}

func (d *runnerDriver) capturedRequestKey() string {
	b, _ := json.Marshal(struct {
		Request          internal.EphemeralRunnerJobRequest
		Digest, Selector string
	}{d.req, os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256"), os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME")})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Called only after orgJITConfig validated the response and acknowledgeOrgJIT
// succeeded on the same authenticated channel. No server authority is reopened.
func (d *runnerDriver) validateAcknowledgedAttached(ctx context.Context, spec internal.EphemeralRunnerJobSpec, registration internal.GitHubRunnerJITRegistration) error {
	if !capturedAuthorityConfigured() {
		return d.validateQueuedAttachedGitHubJob(ctx, spec, registration.Preflight.ResolvedWorkflowPath, registration.Preflight.ResolvedRefSHA)
	}
	proof := d.capturedProof
	d.capturedProof = nil
	if proof == nil || proof.client != d.sidecar || proof.requestKey != d.capturedRequestKey() || !time.Now().Before(proof.validUntil) || ctx.Err() != nil || registration.RunnerID <= 0 || !proof.acknowledged || proof.registrationID != registration.RunnerID || registration.RunnerName != spec.RunnerName || registration.OwnershipToken != "" || registration.Preflight == nil {
		return errors.New("post-JIT captured session mismatch or expired")
	}
	return d.validateQueuedAttachedWithEvidence(ctx, spec, registration.Preflight.ResolvedWorkflowPath, registration.Preflight.ResolvedRefSHA, true)
}
