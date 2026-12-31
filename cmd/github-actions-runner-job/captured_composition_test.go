//go:build pilotcompositiontest

package main

import (
	"context"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCapturedRealProviderPostJIT(t *testing.T) {
	for _, kind := range []string{"positive-replay", "stale", "request-drift", "registration-drift"} {
		t.Run(kind, func(t *testing.T) {
			h, req, spec, digest, count := internal.NewSyntheticCapturedComposition(t)
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", digest)
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME", "approved-job")
			d := &runnerDriver{req: req, runnerDir: t.TempDir()}
			acks := 0
			reads := 0
			d.sidecar = &providerSidecarClient{baseURL: "https://fixture.invalid", token: "synthetic-provider", http: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == internal.CapturedAuthorityPath {
					reads++
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if strings.HasSuffix(r.URL.Path, "/ack") && w.Code == 204 {
					acks++
					switch kind {
					case "stale":
						d.capturedProof.validUntil = time.Now().Add(-time.Minute)
					case "request-drift":
						d.req.WorkflowJobID++
					case "registration-drift":
						d.capturedProof.registrationID++
					}
				}
				return w.Result(), nil
			})}}
			result, err := d.RunGitHubJob(context.Background(), internal.EphemeralRunnerJobModeAttachToQueued, spec)
			if err == nil {
				t.Fatal("fixture must stop before child: no runner executable")
			}
			if count() != 1 || acks != 1 || reads != 1 {
				t.Fatalf("registrations=%d acks=%d reads=%d err=%v", count(), acks, reads, err)
			}
			if kind == "positive-replay" {
				if result.WorkflowVerificationStatus != "verified" {
					t.Fatalf("did not reach post-JIT: %v", err)
				}
				if e := d.validateAcknowledgedAttached(context.Background(), spec, internal.GitHubRunnerJITRegistration{RunnerID: 77, RunnerName: spec.RunnerName}); e == nil {
					t.Fatal("post-JIT evidence replay accepted")
				}
				_, err = d.RunGitHubJob(context.Background(), internal.EphemeralRunnerJobModeAttachToQueued, spec)
				if err == nil || count() != 1 {
					t.Fatal("replay registered")
				}
			} else if result.WorkflowVerificationStatus == "verified" {
				t.Fatal("post-JIT mismatch accepted")
			}
		})
	}
}
