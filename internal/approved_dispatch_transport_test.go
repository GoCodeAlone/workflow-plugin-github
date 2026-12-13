package internal

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

type approvedDispatchRoundTrip func(*http.Request) (*http.Response, error)

func (f approvedDispatchRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// No listener, real GitHub request, runner process or credential is used.
// This exercises the actual ref resolver and dispatch/run-verification methods.
func TestApprovedDispatchTransportBoundary(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, tc := range []struct {
		name, refSHA, runSHA string
		wantPosts            int
		wantOK               bool
	}{
		{"exact", sha, sha, 1, true},
		{"drift-before-post", strings.Repeat("b", 40), sha, 0, false},
		{"drift-after-read", sha, strings.Repeat("b", 40), 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posts, reads := 0, 0
			client := &httpGitHubRunnerClient{baseURL: "https://github.invalid", httpClient: &http.Client{Transport: approvedDispatchRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "github.invalid" {
					t.Fatal("unexpected destination")
				}
				var body string
				switch {
				case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/actions/workflows/pilot.yml"):
					reads++
					body = `{"id":1,"state":"active","path":".github/workflows/pilot.yml"}`
				case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/git/ref/heads/main"):
					reads++
					body = `{"ref":"refs/heads/main","object":{"type":"commit","sha":"` + tc.refSHA + `"}}`
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/dispatches"):
					posts++
					if reads != 2 {
						t.Fatal("POST preceded exact ref read")
					}
					var v struct {
						Ref              string            `json:"ref"`
						Inputs           map[string]string `json:"inputs"`
						ReturnRunDetails bool              `json:"return_run_details"`
					}
					if err := json.NewDecoder(r.Body).Decode(&v); err != nil || v.Ref != "refs/heads/main" {
						t.Fatalf("dispatch body %v", err)
					}
					body = `{"workflow_run_id":7,"run_url":"https://github.invalid/runs/7","html_url":"https://github.invalid/run/7"}`
				case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/actions/runs/7"):
					body = `{"id":7,"path":".github/workflows/pilot.yml@refs/heads/main","head_sha":"` + tc.runSHA + `"}`
				default:
					t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}}
			got, err := client.DispatchApprovedWorkflow(context.Background(), "fixture", "repo", "pilot.yml", "refs/heads/main", nil, ".github/workflows/pilot.yml", ApprovedDispatchContractV1, sha, "synthetic")
			if (err == nil) != tc.wantOK || posts != tc.wantPosts {
				t.Fatalf("error=%v posts=%d", err, posts)
			}
			if tc.wantOK && got.ValidatedHeadSHA != sha {
				t.Fatal("approved SHA not returned")
			}
		})
	}
}
