package internal

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v69/github"
)

func TestDeploymentCreateDefaultContextAndReceipt(t *testing.T) {
	const token = "synthetic-deployment-token"
	const sha = "0123456789abcdef0123456789abcdef01234567"
	const otherSHA = "abcdef0123456789abcdef0123456789abcdef01"
	const fixtureOrigin = "https://api.github.com"
	const receiptURL = fixtureOrigin + "/repos/example/fixture/deployments/7"
	receipt := func(id int64, environment, ref, commit, apiURL string) string {
		value, err := json.Marshal(map[string]any{"id": id, "environment": environment, "ref": ref, "sha": commit, "url": apiURL})
		if err != nil {
			t.Fatal(err)
		}
		return string(value)
	}
	for _, tc := range []struct {
		name        string
		autoMerge   *bool
		ref         string
		status      int
		body        string
		wantSuccess bool
		wantError   string
		apiPrefix   string
		wantURLPath string
		userinfo    bool
		downgrade   bool
		wrongPort   bool
	}{
		{name: "default_all_contexts", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), wantSuccess: true},
		{name: "explicit_no_auto_merge", autoMerge: github.Ptr(false), ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), wantSuccess: true},
		{name: "explicit_auto_merge_created", autoMerge: github.Ptr(true), ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), wantSuccess: true},
		{name: "explicit_auto_merge_branch_only", autoMerge: github.Ptr(true), ref: "main", status: 202, body: `{"message":"Auto-merged branch"}`, wantError: "branch merge response received; deployment not created"},
		{name: "unexpected_merge_disabled", autoMerge: github.Ptr(false), ref: "main", status: 202, body: `{"message":"Auto-merged branch"}`, wantError: "unexpected branch merge response"},
		{name: "status_context_failure", ref: "main", status: 409, body: `{"message":"Required context failed"}`, wantError: "create deployment refused"},
		{name: "validation_failure", ref: "main", status: 422, body: `{"message":"Validation failed"}`, wantError: "create deployment refused"},
		{name: "unconfirmed_server_error", ref: "main", status: 500, body: `{"message":"synthetic-deployment-token"}`, wantError: "outcome unknown"},
		{name: "unexpected_success_status", ref: "main", status: 200, body: receipt(7, "preview-a", "main", sha, receiptURL), wantError: "outcome unknown"},
		{name: "missing_body", ref: "main", status: 201, wantError: "outcome unknown"},
		{name: "empty_body_object", ref: "main", status: 201, body: "{}", wantError: "invalid creation receipt"},
		{name: "zero_identity", ref: "main", status: 201, body: receipt(0, "preview-a", "main", sha, receiptURL), wantError: "invalid creation receipt"},
		{name: "wrong_environment", ref: "main", status: 201, body: receipt(7, "other", "main", sha, receiptURL), wantError: "invalid creation receipt"},
		{name: "wrong_ref", ref: "main", status: 201, body: receipt(7, "preview-a", "different", sha, receiptURL), wantError: "invalid creation receipt"},
		{name: "missing_sha", ref: "main", status: 201, body: receipt(7, "preview-a", "main", "", receiptURL), wantError: "invalid creation receipt"},
		{name: "zero_sha", ref: "main", status: 201, body: receipt(7, "preview-a", "main", strings.Repeat("0", 40), receiptURL), wantError: "invalid creation receipt"},
		{name: "missing_url", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, ""), wantError: "invalid creation receipt"},
		{name: "repo_casefold", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/repos/EXAMPLE/FIXTURE/deployments/7"), wantSuccess: true, wantURLPath: "/repos/EXAMPLE/FIXTURE/deployments/7"},
		{name: "enterprise_base_path", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/api/v3/repos/example/fixture/deployments/7"), wantSuccess: true, apiPrefix: "/api/v3", wantURLPath: "/api/v3/repos/example/fixture/deployments/7"},
		{name: "foreign_origin", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, "https://foreign.invalid/repos/example/fixture/deployments/7"), wantError: "invalid creation receipt"},
		{name: "downgrade_origin", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), downgrade: true, wantError: "invalid creation receipt"},
		{name: "wrong_origin_port", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), wrongPort: true, wantError: "invalid creation receipt"},
		{name: "wrong_owner", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/repos/other/fixture/deployments/7"), wantError: "invalid creation receipt"},
		{name: "wrong_repo", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/repos/example/other/deployments/7"), wantError: "invalid creation receipt"},
		{name: "wrong_id", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/repos/example/fixture/deployments/8"), wantError: "invalid creation receipt"},
		{name: "wrong_enterprise_prefix", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), apiPrefix: "/api/v3", wantError: "invalid creation receipt"},
		{name: "with_userinfo", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL), userinfo: true, wantError: "invalid creation receipt"},
		{name: "with_query", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL+"?secret="+token), wantError: "invalid creation receipt"},
		{name: "with_empty_query", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL+"?"), wantError: "invalid creation receipt"},
		{name: "with_fragment", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL+"#"+token), wantError: "invalid creation receipt"},
		{name: "with_empty_fragment", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, receiptURL+"#"), wantError: "invalid creation receipt"},
		{name: "encoded_separator", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/repos/example%2Ffixture/deployments/7"), wantError: "invalid creation receipt"},
		{name: "dot_segment", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, fixtureOrigin+"/repos/example/other/../fixture/deployments/7"), wantError: "invalid creation receipt"},
		{name: "relative_url", ref: "main", status: 201, body: receipt(7, "preview-a", "main", sha, "/repos/example/fixture/deployments/7"), wantError: "invalid creation receipt"},
		{name: "exact_commit", ref: sha, status: 201, body: receipt(7, "preview-a", sha, sha, receiptURL), wantSuccess: true},
		{name: "different_commit", ref: sha, status: 201, body: receipt(7, "preview-a", sha, otherSHA, receiptURL), wantError: "commit identity mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			wantAutoMerge := tc.autoMerge != nil && *tc.autoMerge
			var server *httptest.Server
			server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodPost || r.URL.Path != tc.apiPrefix+"/repos/example/fixture/deployments" || r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("unexpected actual SDK deployment request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				var payload map[string]any
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Error("invalid actual SDK deployment body")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if _, present := payload["required_contexts"]; present {
					t.Error("deployment request disabled or overrode default required status contexts")
				}
				if payload["auto_merge"] != wantAutoMerge || payload["environment"] != "preview-a" || payload["ref"] != tc.ref || payload["description"] != "fixture description" {
					t.Error("deployment request changed explicit policy or target")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				origin := server.URL
				if tc.userinfo {
					origin = strings.Replace(origin, "https://", "https://"+token+"@", 1)
				}
				if tc.downgrade {
					origin = strings.Replace(origin, "https://", "http://", 1)
				}
				if tc.wrongPort {
					endpoint, err := url.Parse(origin)
					if err != nil {
						t.Error("invalid fixture origin")
						return
					}
					endpoint.Host = net.JoinHostPort(endpoint.Hostname(), "1")
					origin = endpoint.String()
				}
				_, _ = w.Write([]byte(strings.ReplaceAll(tc.body, fixtureOrigin, origin)))
			}))
			defer server.Close()
			cfg := map[string]any{"owner": "{{.owner}}", "repo": "{{.repo}}", "ref": tc.ref, "environment": "preview-a", "description": "fixture description", "token": token}
			if tc.autoMerge != nil {
				cfg["auto_merge"] = *tc.autoMerge
			}
			instance, err := (&githubPlugin{}).CreateStep("step.gh_deployment_create", "deploy", cfg)
			if err != nil {
				t.Fatal(err)
			}
			step, ok := instance.(*deploymentCreateStep)
			if !ok {
				t.Fatal("registered step implementation changed")
			}
			step.newClient = func(got string) *SDKClient {
				if got != token {
					t.Error("wrong synthetic token in SDK boundary")
				}
				client := github.NewClient(server.Client()).WithAuthToken(got)
				endpoint, err := url.Parse(server.URL + tc.apiPrefix + "/")
				if err != nil {
					t.Fatal(err)
				}
				client.BaseURL = endpoint
				return &SDKClient{GH: client}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result, err := step.Execute(ctx, map[string]any{"owner": "example", "repo": "fixture"}, nil, nil, nil, nil)
			if err != nil || result == nil {
				t.Fatalf("unexpected step result: %v", err)
			}
			if requests.Load() != 1 {
				t.Errorf("actual SDK request count=%d, want 1", requests.Load())
			}
			raw, err := json.Marshal(result.Output)
			if err != nil || strings.Contains(string(raw), token) {
				t.Error("raw synthetic credential escaped output")
			}
			if tc.wantSuccess {
				wantPath := tc.wantURLPath
				if wantPath == "" {
					wantPath = "/repos/example/fixture/deployments/7"
				}
				if result.StopPipeline || result.Output["deployment_id"] != int64(7) || result.Output["environment"] != "preview-a" || result.Output["ref"] != tc.ref || result.Output["sha"] != sha || result.Output["url"] != server.URL+wantPath {
					t.Error("positive exact created deployment receipt lost")
				}
			} else {
				msg, ok := result.Output["error"].(string)
				if !result.StopPipeline || result.Output["deployment_id"] != nil || !ok || !strings.Contains(msg, tc.wantError) {
					t.Error("unconfirmed deployment result did not stop with the expected safe category")
				}
			}
		})
	}
}

func TestDeploymentCreateRefusesUnsupportedContextPolicyAndInvalidAutoMerge(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		value     any
	}{
		{"empty_contexts", "required_contexts", []any{}},
		{"nonempty_unsupported_contexts", "required_contexts", []any{"ci"}},
		{"null_contexts", "required_contexts", nil},
		{"string_auto_merge", "auto_merge", "true"},
		{"numeric_auto_merge", "auto_merge", 1},
		{"null_auto_merge", "auto_merge", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := map[string]any{"owner": "example", "repo": "fixture", "environment": "preview-a", "token": "synthetic"}
			cfg[tc.key] = tc.value
			if _, err := (&githubPlugin{}).CreateStep("step.gh_deployment_create", "deploy", cfg); err == nil {
				t.Error("unsupported status context override or invalid auto-merge setting accepted")
			}
		})
	}
}

// The exact resolved owner/repository must be one path segment each, before
// constructing the SDK client. No URI syntax in a name can redirect a POST.
func TestDeploymentCreateRefusesInvalidResolvedRepositoryPath(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		value       any
	}{
		{"owner_slash", "owner", "other/fixture"},
		{"repo_encoded_slash", "repo", "other%2Ffixture"},
		{"repo_query", "repo", "fixture?secret=synthetic"},
		{"repo_fragment", "repo", "fixture#other"},
		{"repo_parent", "repo", ".."},
		{"repo_backslash", "repo", "other\\fixture"},
		{"missing_resolved_owner", "owner", ""},
		{"nonstring_resolved_repo", "repo", 42},
		{"nested_resolved_owner", "owner", "{{.other}}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := map[string]any{"owner": "example", "repo": "fixture", "environment": "preview-a", "token": "synthetic"}
			cfg[tc.field] = "{{.identity}}"
			instance, err := (&githubPlugin{}).CreateStep("step.gh_deployment_create", "deploy", cfg)
			if err != nil {
				t.Fatal(err)
			}
			step := instance.(*deploymentCreateStep)
			step.newClient = func(string) *SDKClient { t.Fatal("invalid repository reached SDK client"); return nil }
			result, err := step.Execute(context.Background(), map[string]any{"identity": tc.value, "other": "other"}, nil, nil, nil, nil)
			if err != nil || result == nil || !result.StopPipeline {
				t.Fatal("invalid repository identity not refused")
			}
		})
	}
}
