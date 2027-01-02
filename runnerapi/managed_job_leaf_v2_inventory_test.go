package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// Prospective test-only seam. No registration authority, no durable CAS, no
// real credential, no POST. Replace only this adapter after design review.
type v2InventoryFixtureResult struct {
	RequestDigest, PolicyDigest string
	PriorIDs                    []int64
	ObservedID                  int64
}

func observeV2InventoryFixture(ctx context.Context, raw []byte, p ManagedJobLeafV2Policy, c InstallationCredential, tr http.RoundTripper, fixtureRunnerRead bool, prior []int64, observedID int64) (v2InventoryFixtureResult, error) {
	// Synthetic fixture simulates the already verified private resolver scope;
	// the actual helper never accepts a caller-provided boolean.
	if c.scope != nil {
		c.scope.runnersRead = fixtureRunnerRead
	}
	got, err := observeManagedJobLeafV2Inventory(ctx, raw, p, c, tr, prior, observedID)
	return v2InventoryFixtureResult(got), err
}

func TestManagedJobLeafV2InventoryCustody(t *testing.T) {
	const groups = "/orgs/example/actions/runner-groups"
	const org = "/orgs/example/actions/runners"
	const members = groups + "/50/runners"
	const groupRepos = groups + "/50/repositories"
	const marker = "wfc-job-v2-10-30-2-build"
	bind := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	cases := []struct {
		name, path string
		post       bool
		want       error
	}{
		{"pre-complete", "", false, nil}, {"pre-reversed", "", false, nil}, {"post-complete", "", true, nil}, {"post-reversed", "", true, nil},
		{"pre-actual-shape", "", false, nil}, {"post-actual-shape", "", true, nil}, {"pre-foreign-inherited", "", false, nil},
		{"group-count", groups, false, ErrQueuedDemandIncomplete}, {"group-duplicate-id", groups, false, ErrQueuedDemandUncertain}, {"group-duplicate-name", groups, false, ErrQueuedDemandUncertain},
		{"group-default", groups, false, ErrQueuedDemandUncertain}, {"group-inherited", groups, false, ErrQueuedDemandUncertain}, {"group-wrong-name", groups, false, ErrQueuedDemandUncertain},
		{"group-missing-visible", groups, false, ErrQueuedDemandUncertain}, {"group-visible-mismatch", groups, false, ErrQueuedDemandUncertain}, {"group-unknown-visible", groups, false, ErrQueuedDemandUncertain}, {"group-duplicate-local-default", groups, false, ErrQueuedDemandUncertain}, {"group-ambiguous-inherited-name", groups, false, ErrQueuedDemandUncertain},
		{"group-missing-workflow", groups, false, ErrQueuedDemandUncertain}, {"group-foreign-repository", groupRepos, false, ErrQueuedDemandUncertain},
		{"org-partial", org, false, ErrQueuedDemandIncomplete}, {"group-partial", members, false, ErrQueuedDemandIncomplete}, {"org-duplicate-id", org, false, ErrQueuedDemandUncertain}, {"org-missing-busy", org, false, ErrQueuedDemandUncertain}, {"org-invalid-status", org, false, ErrQueuedDemandUncertain}, {"org-invalid-label-type", org, false, ErrQueuedDemandUncertain}, {"org-duplicate-label-alias", org, false, ErrQueuedDemandUncertain}, {"org-duplicate-label-id", org, false, ErrQueuedDemandUncertain}, {"org-nonascii-label", org, false, ErrQueuedDemandUncertain},
		{"org-null-label-id", org, false, ErrQueuedDemandUncertain}, {"org-missing-label-id", org, false, ErrQueuedDemandUncertain}, {"org-negative-label-id", org, false, ErrQueuedDemandUncertain}, {"org-zero-duplicate-label", org, false, ErrQueuedDemandUncertain},
		{"foreign-marker-name", org, false, ErrQueuedDemandUncertain}, {"foreign-marker-label", org, false, ErrQueuedDemandUncertain}, {"foreign-runner-name", org, false, ErrQueuedDemandUncertain}, {"foreign-runner-label", org, false, ErrQueuedDemandUncertain},
		{"group-member-absent-org", members, false, ErrQueuedDemandUncertain}, {"group-member-mismatch", members, false, ErrQueuedDemandUncertain}, {"group-member-label-id-mismatch", members, false, ErrQueuedDemandUncertain},
		{"pagination", org, false, ErrQueuedDemandIncomplete}, {"redirect", org, false, ErrQueuedDemandUnavailable}, {"rate-limit", org, false, ErrQueuedDemandRateLimited}, {"cancel-read", org, false, context.Canceled},
		{"post-existing-id", "", true, ErrQueuedDemandUncertain}, {"post-wrong-name", org, true, ErrQueuedDemandUncertain}, {"post-missing-membership", members, true, ErrQueuedDemandUncertain}, {"post-extra-label", org, true, ErrQueuedDemandUncertain}, {"post-missing-marker", org, true, ErrQueuedDemandUncertain}, {"post-marker-case", org, true, ErrQueuedDemandUncertain}, {"post-duplicate-label-id", org, true, ErrQueuedDemandUncertain}, {"post-online", org, true, ErrQueuedDemandUncertain}, {"post-busy", org, true, ErrQueuedDemandUncertain}, {"post-other-marker", org, true, ErrQueuedDemandUncertain}, {"post-duplicate-id", org, true, ErrQueuedDemandUncertain},
		{"missing-runner-read-grant", "", false, ErrQueuedDemandUnavailable}, {"expired-scope", "", false, ErrQueuedDemandUnavailable}, {"wrong-binding", "", false, ErrQueuedDemandUnavailable}, {"wrong-repo-scope", "", false, ErrQueuedDemandUnavailable}, {"pre-canceled", "", false, context.Canceled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawMap := jobLeafV2Fixture("build", marker)
			rawMap["repository"] = "example/private"
			raw := jobLeafV2Raw(t, rawMap)
			compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
			if err != nil {
				t.Fatal(err)
			}
			p := ManagedJobLeafV2Policy{Binding: bind, Repository: "example/private", RepositoryID: 10, WorkflowID: 20, GroupID: 50, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved", BlobID: strings.Repeat("a", 40), SHA256: strings.Repeat("b", 64), Slots: map[string]string{"build": "Build"}, BaseLabels: []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}}
			_, digest, ok := freezeManagedJobLeafV2Policy(p, compiled)
			if !ok {
				t.Fatal("invalid selected policy fixture")
			}
			c := InstallationCredential{binding: bind, organization: "example", token: "synthetic-inventory", expires: time.Now().Add(time.Minute), scope: &installationCredentialScope{repositoryIDs: []int64{10}, actionsRead: true, contentsRead: true}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var prior []int64
			var observedID int64
			if tc.post {
				prior = []int64{11, 22}
				observedID = 33
			}
			switch tc.name {
			case "expired-scope":
				c.expires = time.Now().Add(-time.Minute)
			case "wrong-binding":
				c.binding.Generation++
			case "wrong-repo-scope":
				c.scope.repositoryIDs = []int64{10, 11}
			case "pre-canceled":
				cancel()
			case "post-existing-id":
				observedID = 11
			}
			reads := map[string]int{}
			delivered := false
			mutations := 0
			labels := func(names []string) []map[string]any {
				out := make([]map[string]any, 0, len(names))
				for i, n := range names {
					kind := "custom"
					if strings.EqualFold(n, "self-hosted") || strings.EqualFold(n, "linux") || strings.EqualFold(n, "X64") {
						kind = "read-only"
					}
					id := i + 1
					if strings.HasSuffix(tc.name, "actual-shape") || tc.name == "org-zero-duplicate-label" {
						id = 0
					}
					out = append(out, map[string]any{"id": id, "name": n, "type": kind})
				}
				return out
			}
			runner := func(id int64, name string, names []string) map[string]any {
				return map[string]any{"id": id, "name": name, "status": "offline", "busy": false, "os": "unknown", "labels": labels(names)}
			}
			targetGroup := func() map[string]any {
				return map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": []string{"example/private/.github/workflows/ci.yml@refs/heads/main"}, "default": false, "inherited": false}
			}
			otherGroup := func() map[string]any {
				return map[string]any{"id": 1, "name": "Default", "visibility": "all", "allows_public_repositories": false, "restricted_to_workflows": false, "selected_workflows": []string{}, "default": true, "inherited": false}
			}
			list := func(key string, rows []map[string]any) map[string]any {
				if strings.HasSuffix(tc.name, "reversed") {
					slices.Reverse(rows)
				}
				return map[string]any{"total_count": len(rows), key: rows}
			}
			tr := observationRoundTripper(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet {
					mutations++
					t.Fatal("non-GET inventory effect")
				}
				if req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.Header.Get("Authorization") != "Bearer synthetic-inventory" || req.Header.Get("X-GitHub-Api-Version") != "2026-03-10" || req.Header.Get("Accept") != "application/vnd.github+json" || req.Body != nil {
					t.Fatal("unexpected strict observation request")
				}
				path := req.URL.Path
				q := req.URL.Query()
				visible := q.Get("visible_to_repository") != ""
				expected := 2
				if visible {
					expected++
					if path != groups || len(q["visible_to_repository"]) != 1 || (q.Get("visible_to_repository") != "private" && q.Get("visible_to_repository") != "example/private") {
						t.Fatal("wrong visible group scope")
					}
				}
				if len(q) != expected || len(q["page"]) != 1 || q.Get("page") != "1" || len(q["per_page"]) != 1 || q.Get("per_page") != "100" {
					t.Fatal("wrong exact bounded page query")
				}
				key := path
				if visible {
					key += "?visible"
				}
				reads[key]++
				if reads[key] != 1 {
					t.Fatalf("unexpected repeated observation %s", key)
				}
				headers := make(http.Header)
				status := http.StatusOK
				var doc map[string]any
				switch path {
				case groups:
					g, o := targetGroup(), otherGroup()
					rows := []map[string]any{g, o}
					switch tc.name {
					case "group-count":
						if !visible {
							delivered = true
						}
					case "group-duplicate-id":
						delivered = true
						o["id"] = 50
					case "group-duplicate-name":
						delivered = true
						o["name"] = "APPROVED"
					case "group-default":
						delivered = true
						g["default"] = true
					case "group-inherited":
						delivered = true
						g["inherited"] = true
					case "group-wrong-name":
						delivered = true
						g["name"] = "wrong"
					case "pre-foreign-inherited":
						o["inherited"] = true
					case "pre-actual-shape", "post-actual-shape", "group-duplicate-local-default", "group-ambiguous-inherited-name":
						if !visible {
							inherited := otherGroup()
							inherited["id"] = 3
							inherited["inherited"] = true
							if tc.name == "group-duplicate-local-default" {
								inherited["inherited"] = false
								delivered = true
							}
							if tc.name == "group-ambiguous-inherited-name" {
								inherited["name"] = "approved"
								inherited["default"] = false
								delivered = true
							}
							rows = append(rows, inherited)
						}
					case "group-missing-workflow":
						delivered = true
						delete(g, "selected_workflows")
					case "group-missing-visible":
						if visible {
							delivered = true
							rows = []map[string]any{o}
						}
					case "group-visible-mismatch":
						if visible {
							delivered = true
							g["name"] = "wrong"
						}
					case "group-unknown-visible":
						if visible {
							delivered = true
							o["id"] = 99
						}
					}
					if visible && q.Get("visible_to_repository") == "example/private" {
						rows = []map[string]any{}
					}
					doc = list("runner_groups", rows)
					if tc.name == "group-count" && !visible {
						doc["total_count"] = 3
					}
				case groupRepos:
					id := 10
					if tc.name == "group-foreign-repository" {
						delivered = true
						id = 12
					}
					doc = list("repositories", []map[string]any{{"id": id, "full_name": "example/private", "private": true, "fork": false, "owner": map[string]any{"id": 2}}})
				case org, members:
					a := runner(11, "unrelated", p.BaseLabels)
					b := runner(22, "other-group", p.BaseLabels)
					rows := []map[string]any{a}
					if path == org {
						rows = append(rows, b)
					}
					if tc.post {
						rows = append(rows, runner(33, compiled.Spec.RunnerName, compiled.Spec.Labels))
					}
					consistentPost := slices.Contains([]string{"post-wrong-name", "post-extra-label", "post-missing-marker", "post-marker-case", "post-duplicate-label-id", "post-online", "post-busy"}, tc.name)
					if path == tc.path || consistentPost {
						delivered = true
						switch tc.name {
						case "org-duplicate-id":
							b["id"] = 11
						case "org-missing-busy":
							delete(b, "busy")
						case "org-invalid-status":
							b["status"] = "unknown"
						case "org-invalid-label-type":
							b["labels"].([]map[string]any)[0]["type"] = "invalid"
						case "org-duplicate-label-id":
							b["labels"].([]map[string]any)[1]["id"] = b["labels"].([]map[string]any)[0]["id"]
						case "org-duplicate-label-alias", "org-zero-duplicate-label":
							b["labels"] = labels([]string{"linux", "LINUX"})
						case "org-null-label-id":
							b["labels"].([]map[string]any)[0]["id"] = nil
						case "org-missing-label-id":
							delete(b["labels"].([]map[string]any)[0], "id")
						case "org-negative-label-id":
							b["labels"].([]map[string]any)[0]["id"] = -1
						case "org-nonascii-label":
							b["labels"] = labels([]string{"línux"})
						case "foreign-marker-name":
							b["name"] = strings.ToUpper(marker)
						case "foreign-marker-label":
							b["labels"] = labels([]string{strings.ToUpper(marker)})
						case "foreign-runner-name":
							b["name"] = strings.ToUpper(compiled.Spec.RunnerName)
						case "foreign-runner-label":
							b["labels"] = labels([]string{strings.ToUpper(compiled.Spec.RunnerName)})
						case "group-member-absent-org":
							a["id"] = 99
						case "group-member-mismatch":
							a["busy"] = true
						case "group-member-label-id-mismatch":
							a["labels"].([]map[string]any)[0]["id"] = 0
						case "pagination":
							headers.Set("Link", "<https://api.github.com/next>; rel=\"next\"")
						case "redirect":
							status = http.StatusFound
							headers.Set("Location", "https://not-authorized.invalid")
						case "rate-limit":
							status = http.StatusTooManyRequests
						case "cancel-read":
							cancel()
						case "post-wrong-name":
							rows[len(rows)-1]["name"] = "different"
						case "post-missing-membership":
							rows = rows[:len(rows)-1]
						case "post-extra-label":
							rows[len(rows)-1]["labels"] = labels(append(slices.Clone(compiled.Spec.Labels), "extra"))
						case "post-missing-marker":
							names := slices.DeleteFunc(slices.Clone(compiled.Spec.Labels), func(n string) bool { return n == marker })
							rows[len(rows)-1]["labels"] = labels(names)
						case "post-marker-case":
							names := slices.Clone(compiled.Spec.Labels)
							for i, n := range names {
								if n == marker {
									names[i] = strings.ToUpper(n)
								}
							}
							rows[len(rows)-1]["labels"] = labels(names)
						case "post-duplicate-label-id":
							ls := rows[len(rows)-1]["labels"].([]map[string]any)
							ls[1]["id"] = ls[0]["id"]
						case "post-online":
							rows[len(rows)-1]["status"] = "online"
						case "post-busy":
							rows[len(rows)-1]["busy"] = true
						case "post-other-marker":
							b["labels"] = labels([]string{marker})
						case "post-duplicate-id":
							b["id"] = 33
						}
					}
					doc = list("runners", rows)
					if path == tc.path && (tc.name == "org-partial" || tc.name == "group-partial") {
						doc["total_count"] = len(rows) + 1
					}
				default:
					t.Fatalf("unexpected endpoint %s", path)
				}
				data, e := json.Marshal(doc)
				if e != nil {
					t.Fatal(e)
				}
				return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(strings.NewReader(string(data))), ContentLength: int64(len(data)), Request: req}, nil
			})
			got, err := observeV2InventoryFixture(ctx, raw, p, c, tr, tc.name != "missing-runner-read-grant", prior, observedID)
			if mutations != 0 {
				t.Fatal("mutation attempted")
			}
			if tc.want != nil {
				if tc.path != "" && !delivered {
					t.Error("required actual synthetic fault was never delivered")
				}
				if !errors.Is(err, tc.want) || errors.Is(err, ErrQueuedDemandAbsent) || !reflect.DeepEqual(got, v2InventoryFixtureResult{}) {
					t.Errorf("expected typed fail-closed zero result: %v", err)
				}
				if tc.path == "" && len(reads) != 0 {
					t.Error("invalid preflight reached network")
				}
				return
			}
			if err != nil {
				t.Fatalf("prospective inventory refused: %v", err)
			}
			want := v2InventoryFixtureResult{RequestDigest: compiled.RequestDigest, PolicyDigest: digest, PriorIDs: []int64{11, 22}, ObservedID: observedID}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("wrong exact sanitized inventory result")
			}
			for _, key := range []string{groups, groups + "?visible", groupRepos, org, members} {
				if reads[key] != 1 {
					t.Errorf("missing complete independent read %s", key)
				}
			}
			if len(reads) != 5 {
				t.Error("unexpected inventory scope")
			}
		})
	}
}

// The baseline adapter claimed no grant; this reads only the actual verified
// private projection.
// The existing resolver below performs its normal exact synthetic exchange.
// The inventory verifier does not invoke that exchange or issue a token.
func inventoryRunnerReadProjectionFixture(c InstallationCredential) bool {
	return c.scope != nil && c.scope.runnersRead
}

func TestManagedJobLeafV2InventoryVerifiedRunnerPermissionProjection(t *testing.T) {
	const key = "organization_self_hosted_runners"
	cases := []struct {
		name, requested, returned, requestedLevel, returnedLevel string
		want, refused                                            bool
	}{
		{"read", key, key, "read", "read", true, false},
		{"write", key, key, "write", "write", true, false},
		{"omitted", "", "", "", "", false, false},
		{"unknown-name", "organization_self_hosted_runner", "organization_self_hosted_runner", "read", "read", false, false},
		{"missing-return", key, "", "read", "", false, true},
		{"unknown-return-level", key, key, "read", "unknown", false, true},
		{"unrequested-return", "", key, "", "read", false, true},
		{"mismatched-level", key, key, "read", "write", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			requested := map[string]string{"actions": "read", "contents": "read"}
			returned := map[string]string{"actions": "read", "contents": "read", "metadata": "read"}
			if tc.requested != "" {
				requested[tc.requested] = tc.requestedLevel
			}
			if tc.returned != "" {
				returned[tc.returned] = tc.returnedLevel
			}
			calls := 0
			tr := observationRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-jwt" || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("unexpected synthetic resolver authority")
				}
				code := http.StatusOK
				var payload []byte
				switch calls {
				case 1:
					if r.Method != http.MethodGet || r.URL.Path != "/app/installations/3" {
						t.Fatal("unexpected resolver metadata request")
					}
					payload = []byte(`{"id":3,"app_id":1,"target_id":2,"target_type":"Organization","suspended_at":null,"account":{"id":2,"type":"Organization","login":"example"}}`)
				case 2:
					if r.Method != http.MethodPost || r.URL.Path != "/app/installations/3/access_tokens" {
						t.Fatal("unexpected synthetic exchange request")
					}
					var actual struct {
						RepositoryIDs []int64           `json:"repository_ids"`
						Permissions   map[string]string `json:"permissions"`
					}
					if json.NewDecoder(r.Body).Decode(&actual) != nil || !reflect.DeepEqual(actual.RepositoryIDs, []int64{10}) || !reflect.DeepEqual(actual.Permissions, requested) {
						t.Fatal("unexpected requested grant")
					}
					code = http.StatusCreated
					payload, _ = json.Marshal(map[string]any{"token": "synthetic-token", "expires_at": "2099-01-01T00:00:00Z", "repository_selection": "selected", "repositories": []map[string]any{{"id": 10}}, "permissions": returned})
				default:
					t.Fatal("unexpected repeated synthetic exchange")
				}
				return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(payload)))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(b, "example", []int64{10}, requested, func(context.Context) (string, error) { return "synthetic-jwt", nil }, tr)
			if err != nil {
				t.Fatalf("resolver setup: %v", err)
			}
			c, err := resolve(t.Context(), b)
			if calls != 2 {
				t.Fatal("synthetic receipt not delivered")
			}
			if tc.refused {
				if !errors.Is(err, ErrApprovedCreateRefused) || c.token != "" || inventoryRunnerReadProjectionFixture(c) {
					t.Fatal("invalid receipt accepted")
				}
				return
			}
			if err != nil || c.scope == nil || !c.scope.actionsRead || !c.scope.contentsRead || !reflect.DeepEqual(c.scope.repositoryIDs, []int64{10}) {
				t.Fatal("existing exact scoped exchange failed")
			}
			if inventoryRunnerReadProjectionFixture(c) != tc.want {
				t.Fatal("verified runner-read projection differs")
			}
		})
	}
}
