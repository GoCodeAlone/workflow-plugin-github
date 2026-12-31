package main

import (
	"context"
	"encoding/json"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestCapturedAuthorityDriverBoundary(t *testing.T) {
	for _, kind := range []string{"positive", "wrong-response", "refused", "partial", "http", "unset"} {
		t.Run(kind, func(t *testing.T) {
			digest := "sha256:" + strings.Repeat("a", 64)
			name := "approved-job"
			if kind == "partial" {
				name = ""
			}
			if kind == "unset" {
				digest = ""
				name = ""
			}
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", digest)
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME", name)
			calls := 0
			d := runnerDriver{req: internal.EphemeralRunnerJobRequest{Repository: "owner/repo", Workflow: "pilot.yml", Ref: "refs/heads/main", ExpectedHeadSHA: strings.Repeat("b", 40), WorkflowRunID: 1, ExpectedRunAttempt: 1, ExpectedRepositoryID: 2, ExpectedRunnerGroupID: 12, TaskID: "task", WorkerID: "worker"}}
			d.sidecar = &providerSidecarClient{baseURL: "https://fixture.invalid", token: "synthetic-provider", http: &http.Client{Transport: strictPilotTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Path != internal.CapturedAuthorityPath || r.Header.Get("Authorization") != "Bearer synthetic-provider" {
					t.Fatal("wrong endpoint/auth")
				}
				var q internal.CapturedAuthorityRequest
				if json.NewDecoder(r.Body).Decode(&q) != nil || q.TaskID != "task" || q.Selector != name {
					t.Fatal("lost binding")
				}
				out := internal.CapturedAuthorityResponse{Status: "captured-authority-only-not-job-eligibility", RequestHash: internal.CapturedAuthorityRequestHash(q)}
				if kind == "wrong-response" {
					out.RequestHash = "wrong"
				}
				code := 200
				if kind == "refused" {
					code = 403
				}
				b, _ := json.Marshal(out)
				return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(string(b))), Header: make(http.Header)}, nil
			})}}
			if kind == "http" {
				d.sidecar.baseURL = "http://fixture.invalid"
			}
			ok, err := d.capturedAuthorityBeforeAttach(context.Background())
			if kind == "positive" {
				if !ok || err != nil || calls != 1 {
					t.Fatal("positive", err)
				}
			} else if kind == "unset" {
				if ok || err != nil || calls != 0 {
					t.Fatal("legacy")
				}
			} else if ok || err == nil {
				t.Fatal("accepted", kind)
			}
		})
	}
}
