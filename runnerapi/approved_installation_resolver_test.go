package runnerapi

import (
	"context"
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
