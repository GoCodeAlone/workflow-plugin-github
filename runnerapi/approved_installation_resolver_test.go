package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestApprovedInstallationResolverPinnedExchange(t *testing.T) {
	for _, mode := range []string{"ok", "wrong_account", "wrong_generation", "suspended", "redirect", "wrong_org", "extra_permission", "missing_permission", "extra_repo", "all_repos", "duplicate_key", "expired"} {
		t.Run(mode, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			calls := 0
			transport := approvedCreateTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
					t.Fatal("unexpected destination or auth")
				}
				code := http.StatusOK
				payload := `{"id":3,"app_id":1,"target_id":2,"target_type":"Organization","suspended_at":null,"account":{"id":2,"type":"Organization","login":"Example"}}`
				if calls == 1 {
					if r.Method != "GET" || r.URL.Path != "/app/installations/3" {
						t.Fatal("unexpected metadata request")
					}
					switch mode {
					case "wrong_account":
						payload = strings.Replace(payload, `"account":{"id":2`, `"account":{"id":99`, 1)
					case "suspended":
						payload = strings.Replace(payload, "null", `"2020-01-01T00:00:00Z"`, 1)
					case "wrong_org":
						payload = strings.Replace(payload, "Example", "Other", 1)
					case "redirect":
						code = http.StatusFound
					}
				} else {
					if calls != 2 || r.Method != "POST" || r.URL.Path != "/app/installations/3/access_tokens" {
						t.Fatal("unexpected token request")
					}
					body, _ := io.ReadAll(r.Body)
					if string(body) != `{"repository_ids":[10],"permissions":{"actions":"write"}}` {
						t.Fatal("scope was not narrowed")
					}
					code = http.StatusCreated
					payload = `{"token":"synthetic-token","expires_at":"2099-01-01T00:00:00Z","repository_selection":"selected","repositories":[{"id":10}],"permissions":{"actions":"write","metadata":"read"}}`
				}
				if calls == 2 {
					switch mode {
					case "extra_permission":
						payload = strings.Replace(payload, `"metadata":"read"`, `"metadata":"write"`, 1)
					case "missing_permission":
						payload = strings.Replace(payload, `"actions":"write",`, "", 1)
					case "extra_repo":
						payload = strings.Replace(payload, `{"id":10}`, `{"id":10},{"id":11}`, 1)
					case "all_repos":
						payload = strings.Replace(payload, "selected", "all", 1)
					case "duplicate_key":
						payload = strings.Replace(payload, `"actions":"write"`, `"actions":"read","actions":"write"`, 1)
					case "expired":
						payload = strings.Replace(payload, "2099", "2020", 1)
					}
				}
				return &http.Response{StatusCode: code, Header: http.Header{"Location": []string{"https://example.invalid/"}}, Body: io.NopCloser(strings.NewReader(payload))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(b, "Example", []int64{10}, map[string]string{"actions": "write"}, func(context.Context) (string, error) { return "synthetic-jwt", nil }, transport)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "wrong_generation" {
				b.Generation++
			}
			credential, err := resolve(context.Background(), b)
			if mode == "ok" {
				if err != nil || calls != 2 || credential.organization != "Example" {
					t.Fatal("pinned exchange refused")
				}
				return
			}
			wantCalls := 1
			switch mode {
			case "extra_permission", "missing_permission", "extra_repo", "all_repos", "duplicate_key", "expired":
				wantCalls = 2
			}
			if mode == "wrong_generation" {
				wantCalls = 0
			}
			if err == nil || credential.token != "" || calls != wantCalls {
				t.Fatal("refusal was not fail closed")
			}
		})
	}
}

func TestApprovedUniqueJSONRejectsUnicodeMemberAliases(t *testing.T) {
	for _, payload := range []string{`{"permiſſions":{}}`, `{"ID":1,"id":2}`} {
		if approvedUniqueJSON([]byte(payload)) {
			t.Fatalf("unexpected admission for %s", payload)
		}
	}
	if !approvedUniqueJSON([]byte(`{"name":"café","nested":{"id":1}}`)) {
		t.Fatal("ASCII member names with Unicode values should remain valid")
	}
}

func TestApprovedInstallationResolverNonoccupancyReadGrantProvenance(t *testing.T) {
	for _, write := range []string{"", "actions", "contents", "administration", "organization_self_hosted_runners"} {
		name := write
		if name == "" {
			name = "all-read"
		}
		t.Run(name, func(t *testing.T) {
			binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "fixture"}
			perms := map[string]string{"actions": "read", "contents": "read", "administration": "read", "organization_self_hosted_runners": "read"}
			if write != "" {
				perms[write] = "write"
			}
			calls := 0
			transport := approvedCreateTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
					t.Fatal("unexpected resolver destination/auth")
				}
				if calls == 1 {
					if r.Method != http.MethodGet || r.URL.Path != "/app/installations/3" {
						t.Fatal("unexpected installation metadata request")
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"id":3,"app_id":1,"target_id":2,"target_type":"Organization","suspended_at":null,"account":{"id":2,"type":"Organization","login":"example"}}`))}, nil
				}
				if calls != 2 || r.Method != http.MethodPost || r.URL.Path != "/app/installations/3/access_tokens" {
					t.Fatal("unexpected token exchange")
				}
				var got struct {
					RepositoryIDs []int64           `json:"repository_ids"`
					Permissions   map[string]string `json:"permissions"`
				}
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || len(got.RepositoryIDs) != 1 || got.RepositoryIDs[0] != 10 || len(got.Permissions) != len(perms) {
					t.Fatal("incorrect selected token scope")
				}
				for k, v := range perms {
					if got.Permissions[k] != v {
						t.Fatal("requested grants changed")
					}
				}
				data, err := json.Marshal(map[string]any{"token": "synthetic-token", "expires_at": "2099-01-01T00:00:00Z",
					"repository_selection": "selected", "repositories": []map[string]any{{"id": 10}}, "permissions": perms})
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(binding, "example", []int64{10}, perms, func(context.Context) (string, error) { return "synthetic-jwt", nil }, transport)
			if err != nil {
				t.Fatal(err)
			}
			credential, err := resolve(t.Context(), binding)
			if err != nil || calls != 2 || credential.scope == nil {
				t.Fatal("exact grant custody not retained")
			}
			scope := RunnerGroupNonoccupancyScope{Organization: "example", GroupID: 50, GroupName: "approved",
				Repository: "example/private", RepositoryID: 10, WorkflowID: 20, WorkflowPath: ".github/workflows/ci.yml",
				Ref: "refs/heads/main", RunnerAliases: []string{}}
			resourceCalls := 0
			resourceUnavailable := approvedCreateTestTransport(func(*http.Request) (*http.Response, error) {
				resourceCalls++
				return nil, errors.New("fixture resource unavailable")
			})
			got, err := ObserveRunnerGroupNonoccupancy(t.Context(), binding, scope, func(context.Context, InstallationBinding) (InstallationCredential, error) { return credential, nil }, resourceUnavailable)
			if err == nil || got != (RunnerGroupNonoccupancy{}) {
				t.Fatal("incomplete resource observation accepted")
			}
			if write == "" && resourceCalls != 1 {
				t.Fatal("verified all-read scope did not reach observation")
			}
			if write != "" && resourceCalls != 0 {
				t.Fatal("write-granted credential reached provider resource")
			}
		})
	}
}
