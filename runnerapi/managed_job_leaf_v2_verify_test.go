package runnerapi

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Test-only contract shapes. The original baseline deliberately denied after
// compiling real v2 input. Now only this adapter binds to the verifier.
// No negative may pass merely because of an error: each must reach its
// actual synthetic response, except the explicit preflight controls.
type v2VerifyFixturePolicy struct {
	Binding                              InstallationBinding
	Repository                           string
	RepositoryID, WorkflowID, GroupID    int64
	Path, Ref, GroupName, BlobID, SHA256 string
	Slots                                map[string]string
	BaseLabels                           []string
}
type v2VerifyFixtureCredential struct {
	Binding                   InstallationBinding
	Organization, Token       string
	RepositoryIDs             []int64
	ActionsRead, ContentsRead bool
	Expires                   time.Time
}
type v2VerifyFixtureResult struct {
	Target                                     QueuedJobTarget
	RequestDigest, BlobID, SHA256, PolicyDigest string
	GroupID                                    int64
	ObservedAt                                 time.Time
}

func verifyV2Fixture(ctx context.Context, raw []byte, p v2VerifyFixturePolicy, c v2VerifyFixtureCredential, tr http.RoundTripper) (v2VerifyFixtureResult, error) {
	credential := InstallationCredential{binding: c.Binding, organization: c.Organization, token: c.Token, expires: c.Expires, scope: &installationCredentialScope{repositoryIDs: c.RepositoryIDs, actionsRead: c.ActionsRead, contentsRead: c.ContentsRead}}
	result, err := VerifyManagedJobLeafV2(ctx, raw, ManagedJobLeafV2Policy(p), credential, tr)
	if err != nil {
		return v2VerifyFixtureResult{}, err
	}
	if result.PolicyDigest == "" {
		return v2VerifyFixtureResult{}, ErrQueuedDemandUncertain
	}
	return v2VerifyFixtureResult{Target: result.Target, RequestDigest: result.RequestDigest, BlobID: result.BlobID, SHA256: result.SHA256, PolicyDigest: result.PolicyDigest, GroupID: result.GroupID, ObservedAt: result.ObservedAt}, nil
}

func TestManagedJobLeafV2VerifySourceAndCensus(t *testing.T) {
	// Independent synthetic authority; no private source or real credential.
	slots := []string{"build", "test", "validate", "migration"}
	names := []string{"Build", "Test", "Validate", "Migration"}
	base := []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}
	source := "name: Ordinary synthetic CI\non: [push, workflow_dispatch]\njobs:\n"
	for i, slot := range slots {
		source += fmt.Sprintf("  %s:\n    name: %s\n    runs-on:\n      group: approved\n      labels: [self-hosted, linux, X64, wfc-ghp-staging, wfc-ghp-ephemeral, 'wfc-job-v2-${{ github.repository_id }}-${{ github.run_id }}-${{ github.run_attempt }}-%s']\n    steps:\n      - run: echo synthetic\n", slot, names[i], slot)
	}
	blob := fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("blob %d\x00%s", len(source), source))))
	sha := fmt.Sprintf("%x", sha256.Sum256([]byte(source)))
	rootTree, githubTree, workflowsTree := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("3", 40)
	head := strings.Repeat("a", 40)
	alternateRoot := strings.Repeat("4", 40)
	bind := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	const repo = "/repos/example/private"
	const group = "/orgs/example/actions/runner-groups/50"
	const runs = repo + "/actions/runs"
	const commit = repo + "/git/commits/"
	const trees = repo + "/git/trees/"
	const contents = repo + "/contents/.github/workflows/ci.yml"
	const jobs = runs + "/30/attempts/2/jobs"
	modes := []struct{ name, reach string }{
		{"build", ""}, {"test", ""}, {"validate", ""}, {"migration", ""}, {"dispatch", ""}, {"two-runs", ""},
		{"foreign-workflow", runs}, {"late-foreign", runs}, {"generic-subset", jobs}, {"duplicate-slot", jobs},
		{"missing-slot", jobs}, {"wrong-name", jobs}, {"wrong-marker-case", jobs}, {"wrong-label", jobs},
		{"assigned-target", jobs}, {"waiting-target", jobs}, {"partial-jobs", jobs}, {"duplicate-run", runs},
		{"partial-runs", runs}, {"paginated-runs", runs}, {"unsupported-pr", runs}, {"wrong-branch", runs},
		{"wrong-commit", commit + head}, {"wrong-root-tree", trees + rootTree},
		{"root-symlink", trees + rootTree}, {"github-submodule", trees + githubTree},
		{"workflow-symlink", trees + workflowsTree}, {"workflow-executable", trees + workflowsTree},
		{"truncated-tree", trees + workflowsTree}, {"duplicate-tree-entry", trees + workflowsTree},
		{"wrong-blob", trees + workflowsTree}, {"contents-altered", contents}, {"contents-size", contents},
		{"contents-encoding", contents}, {"contents-redirect", contents}, {"group-default", group},
		{"group-foreign-repo", group + "/repositories"}, {"late-run-change", runs + "/30"},
		{"late-tree-root", commit + head}, {"group-whitespace", group},
		{"missing-contents-scope", ""}, {"pre-canceled", ""}, {"wrong-credential-binding", ""}, {"wrong-repository-scope", ""}, {"expired-credential", ""}, {"missing-actions-scope", ""},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			selected := 0
			for i, s := range slots {
				if tc.name == s {
					selected = i
				}
			}
			event := "push"
			if tc.name == "dispatch" {
				event = "workflow_dispatch"
			}
			in := jobLeafV2Fixture(slots[selected], fmt.Sprintf("wfc-job-v2-10-30-2-%s", slots[selected]))
			in["workflow_job_id"] = int64(40 + selected)
			in["workflow_blob_sha256"] = sha
			in["event"] = event
			raw := jobLeafV2Raw(t, in)
			compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
			if err != nil {
				t.Fatalf("fixture compiler control: %v", err)
			}
			policy := v2VerifyFixturePolicy{Binding: bind, Repository: "example/private", RepositoryID: 10, WorkflowID: 20, GroupID: 50, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved", BlobID: blob, SHA256: sha, Slots: map[string]string{}, BaseLabels: append([]string(nil), base...)}
			for i, s := range slots {
				policy.Slots[s] = names[i]
			}
			cred := v2VerifyFixtureCredential{Binding: bind, Organization: "example", Token: "synthetic-p2a", RepositoryIDs: []int64{10}, ActionsRead: true, ContentsRead: tc.name != "missing-contents-scope", Expires: time.Now().Add(time.Minute)}
			switch tc.name {
			case "wrong-credential-binding":
				cred.Binding.Generation++
			case "wrong-repository-scope":
				cred.RepositoryIDs = []int64{10, 11}
			case "expired-credential":
				cred.Expires = time.Now().Add(-time.Second)
			case "missing-actions-scope":
				cred.ActionsRead = false
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.name == "pre-canceled" {
				cancel()
			}
			reads := map[string]int{}
			var readTrace []string
			statusReads := map[string]int{}
			mutationCalls := 0
			faultDelivered := false
			repository := func() map[string]any {
				return map[string]any{"id": 10, "full_name": "example/private", "private": true, "fork": false, "owner": map[string]any{"id": 2}}
			}
			run := func(id int64) map[string]any {
				return map[string]any{"id": id, "repository": repository(), "head_repository": repository(), "workflow_id": 20, "event": event, "run_attempt": 2, "path": policy.Path, "head_branch": "main", "head_sha": head, "status": "in_progress", "conclusion": nil}
			}
			entry := func(path, mode, typ, id string) map[string]any {
				return map[string]any{"path": path, "mode": mode, "type": typ, "sha": id}
			}
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodGet {
					mutationCalls++
					t.Errorf("non-GET verifier call: %s", r.Method)
					return nil, ErrQueuedDemandUncertain
				}
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-p2a" || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("wrong fixed authenticated API boundary")
				}
				if d, ok := r.Context().Deadline(); !ok || time.Until(d) > 30*time.Second {
					t.Fatal("unbounded request")
				}
				// Only the owner/repository components are case-insensitive. Do
				// not normalize source path or arbitrary encoded route aliases.
				path := r.URL.Path
				if r.URL.EscapedPath() != path {
					t.Fatal("noncanonical escaped API path")
				}
				for _, prefix := range []string{repo, "/orgs/example"} {
					if len(path) >= len(prefix) && strings.EqualFold(path[:len(prefix)], prefix) {
						path = prefix + path[len(prefix):]
						break
					}
				}
				reads[path]++
				readTrace = append(readTrace, path)
				header := make(http.Header)
				status := http.StatusOK
				var value any
				switch path {
				case runs:
					q := r.URL.Query()
					key := q.Get("status")
					if len(q) != 3 || len(q["status"]) != 1 || len(q["per_page"]) != 1 || len(q["page"]) != 1 || q.Get("per_page") != "20" || q.Get("page") != "1" || (key != "queued" && key != "in_progress" && key != "requested" && key != "waiting" && key != "pending") {
						t.Fatalf("wrong repo-wide census query: %s", r.URL.RawQuery)
					}
					statusReads[key]++
					rows := []any{}
					if key == "in_progress" {
						a := run(30)
						if tc.name == "unsupported-pr" {
							a["event"] = "pull_request"
						}
						if tc.name == "wrong-branch" {
							a["head_branch"] = "other"
						}
						rows = append(rows, a)
						if tc.name == "two-runs" {
							rows = append(rows, run(31))
						}
						if tc.name == "duplicate-run" {
							rows = append(rows, a)
						}
						if tc.name == "foreign-workflow" || (tc.name == "late-foreign" && statusReads[key] >= 2) {
							x := run(31)
							x["workflow_id"] = 21
							x["path"] = ".github/workflows/other.yml"
							rows = append(rows, x)
						}
						if tc.name != "late-foreign" || statusReads[key] >= 2 {
							if tc.reach == runs {
								faultDelivered = true
							}
						}
					}
					total := len(rows)
					if tc.name == "partial-runs" {
						total++
					}
					if tc.name == "paginated-runs" {
						header.Set("Link", "<https://attacker.invalid/page>; rel=\"next\"")
					}
					if tc.name == "partial-runs" || tc.name == "paginated-runs" {
						faultDelivered = true
					}
					value = map[string]any{"total_count": total, "workflow_runs": rows}
				case runs + "/30", runs + "/31":
					if r.URL.RawQuery != "" {
						t.Fatal("unexpected run query")
					}
					id := int64(30)
					if path == runs+"/31" {
						id = 31
					}
					a := run(id)
					if tc.name == "late-run-change" && id == 30 && reads[path] >= 2 {
						a["run_attempt"] = 3
						faultDelivered = true
					}
					value = a
				case jobs, runs + "/31/attempts/2/jobs":
					if r.URL.RawQuery != "per_page=100" {
						t.Fatal("wrong attempt jobs query")
					}
					id := int64(30)
					if path != jobs {
						id = 31
					}
					rows := []any{}
					// If an implementation incorrectly scans the foreign workflow
					// rather than holding at the run census, its job is genuinely
					// generic-subset compatible, never a synthetic safe sibling.
					if id == 31 && (tc.name == "foreign-workflow" || tc.name == "late-foreign") {
						rows = append(rows, map[string]any{"id": 99, "name": "Foreign generic", "run_id": id, "run_attempt": 2, "head_sha": head, "head_branch": "main", "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": []string{"self-hosted", "linux", "X64"}})
						value = map[string]any{"total_count": len(rows), "jobs": rows}
						break
					}
					for i, s := range slots {
						labels := append(append([]string(nil), base...), fmt.Sprintf("wfc-job-v2-10-%d-2-%s", id, s))
						j := map[string]any{"id": 40 + i + int(id-30)*10, "name": names[i], "run_id": id, "run_attempt": 2, "head_sha": head, "head_branch": "main", "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": labels}
						if id == 30 && i == selected {
							switch tc.name {
							case "wrong-name":
								j["name"] = "Unknown"
							case "wrong-marker-case":
								labels[5] = strings.ToUpper(labels[5])
							case "wrong-label":
								labels[1] = "windows"
							case "assigned-target":
								j["runner_id"] = 99
								j["runner_group_id"] = 50
								j["runner_name"] = "assigned"
								j["runner_group_name"] = "approved"
							case "waiting-target":
								j["status"] = "waiting"
							}
						}
						if tc.name == "missing-slot" && i == 3 {
							continue
						}
						rows = append(rows, j)
						if i == 3 && tc.name == "duplicate-slot" {
							x := map[string]any{}
							for k, v := range j {
								x[k] = v
							}
							x["id"] = 99
							rows = append(rows, x)
						}
						if i == 3 && tc.name == "generic-subset" {
							x := map[string]any{}
							for k, v := range j {
								x[k] = v
							}
							x["id"] = 99
							x["name"] = "Generic"
							x["labels"] = []string{"self-hosted", "linux", "X64"}
							rows = append(rows, x)
						}
					}
					total := len(rows)
					if tc.name == "partial-jobs" {
						total++
					}
					if tc.reach == jobs && path == jobs {
						faultDelivered = true
					}
					value = map[string]any{"total_count": total, "jobs": rows}
				case commit + head:
					if r.URL.RawQuery != "" {
						t.Fatal("unexpected commit query")
					}
					id := head
					if tc.name == "wrong-commit" {
						id = strings.Repeat("f", 40)
						faultDelivered = true
					}
					treeID := rootTree
					if tc.name == "late-tree-root" && reads[path] >= 2 {
						treeID = alternateRoot
						faultDelivered = true
					}
					value = map[string]any{"sha": id, "tree": map[string]any{"sha": treeID}}
				case trees + rootTree, trees + alternateRoot, trees + githubTree, trees + workflowsTree:
					if r.URL.RawQuery != "" {
						t.Fatal("nonrecursive Git tree required")
					}
					id := strings.TrimPrefix(path, trees)
					var item map[string]any
					switch id {
					case rootTree, alternateRoot:
						item = entry(".github", "040000", "tree", githubTree)
						if tc.name == "root-symlink" {
							item = entry(".github", "120000", "blob", blob)
						}
					case githubTree:
						item = entry("workflows", "040000", "tree", workflowsTree)
						if tc.name == "github-submodule" {
							item = entry("workflows", "160000", "commit", head)
						}
					case workflowsTree:
						item = entry("ci.yml", "100644", "blob", blob)
						if tc.name == "workflow-symlink" {
							item["mode"] = "120000"
						}
						if tc.name == "workflow-executable" {
							item["mode"] = "100755"
						}
						if tc.name == "wrong-blob" {
							item["sha"] = strings.Repeat("f", 40)
						}
					}
					rows := []any{item}
					if tc.name == "duplicate-tree-entry" && id == workflowsTree {
						rows = append(rows, item)
					}
					if tc.reach == path {
						faultDelivered = true
					}
					if tc.name == "wrong-root-tree" && id == rootTree {
						id = strings.Repeat("f", 40)
					}
					value = map[string]any{"sha": id, "truncated": tc.name == "truncated-tree" && path == trees+workflowsTree, "tree": rows}
				case contents:
					if r.URL.RawQuery != "ref="+head {
						t.Fatal("not exact immutable contents ref")
					}
					data := source
					if tc.name == "contents-altered" {
						data += "different"
					}
					size := len(data)
					if tc.name == "contents-size" {
						size++
					}
					encoding := "base64"
					if tc.name == "contents-encoding" {
						encoding = "utf-8"
					}
					if tc.name == "contents-redirect" {
						status = http.StatusFound
						header.Set("Location", "https://attacker.invalid/file")
					}
					if tc.reach == path {
						faultDelivered = true
					}
					value = map[string]any{"name": "ci.yml", "path": policy.Path, "type": "file", "sha": blob, "size": size, "encoding": encoding, "content": base64.StdEncoding.EncodeToString([]byte(data))}
				case group:
					if r.URL.RawQuery != "" {
						t.Fatal("unexpected group query")
					}
					if tc.reach == path {
						faultDelivered = true
					}
					selectedWorkflow := "example/private/.github/workflows/ci.yml@refs/heads/main"
					if tc.name == "group-whitespace" {
						selectedWorkflow += " "
					}
					value = map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": []string{selectedWorkflow}, "default": tc.name == "group-default", "inherited": false}
				case group + "/repositories":
					if r.URL.RawQuery != "per_page=100" {
						t.Fatal("unexpected group repository query")
					}
					a := repository()
					if tc.name == "group-foreign-repo" {
						a["id"] = 11
						faultDelivered = true
					}
					value = map[string]any{"total_count": 1, "repositories": []any{a}}
				case repo:
					if r.URL.RawQuery != "" {
						t.Fatal("unexpected repository query")
					}
					value = repository()
				case repo + "/actions/workflows/20":
					if r.URL.RawQuery != "" {
						t.Fatal("unexpected workflow query")
					}
					value = map[string]any{"id": 20, "path": policy.Path, "state": "active"}
				default:
					t.Fatalf("unexpected or workflow-filtered API route: %s", r.URL.Path)
				}
				body, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
			})
			got, err := verifyV2Fixture(ctx, raw, policy, cred, transport)
			if mutationCalls != 0 {
				t.Fatal("verifier attempted mutation")
			}
			positive := tc.reach == "" && (tc.name == "build" || tc.name == "test" || tc.name == "validate" || tc.name == "migration" || tc.name == "dispatch" || tc.name == "two-runs")
			if positive {
				if err != nil {
					t.Fatalf("ordinary v2 selected target refused: %v", err)
				}
				if !reflect.DeepEqual(got.Target, compiled.Target) || got.RequestDigest != compiled.RequestDigest || got.BlobID != blob || got.SHA256 != sha || got.GroupID != 50 || got.ObservedAt.IsZero() {
					t.Fatal("not exact selected observation")
				}
				for _, key := range []string{"queued", "in_progress", "requested", "waiting", "pending"} {
					if statusReads[key] != 2 {
						t.Errorf("not two complete repo-wide observations: %s=%d", key, statusReads[key])
					}
				}
				for _, path := range []string{repo, repo + "/actions/workflows/20", commit + head, trees + rootTree, trees + githubTree, trees + workflowsTree, contents, group, group + "/repositories", jobs} {
					if reads[path] < 2 {
						t.Errorf("missing repeated authority path: %s", path)
					}
				}
				// Each exact run's two job inventories must be bracketed
				// by independent direct run metadata observations (not merely
				// the repository-wide list). Repeated counts alone could let
				// an implementation read all metadata before both job scans.
				// Split by the first census GET of the second pass. Each pass
				// must have all five census GETs before any direct job read.
				split, censusCount := 0, 0
				for i, path := range readTrace {
					if path == runs {
						censusCount++
						if censusCount == 6 {
							split = i
							break
						}
					}
				}
				if split == 0 {
					t.Fatal("missing second independent global census phase")
				}
				for _, phase := range [][]string{readTrace[:split], readTrace[split:]} {
					count := 0
					for _, path := range phase {
						if path == runs {
							count++
						}
						if strings.Contains(path, "/attempts/") && strings.HasSuffix(path, "/jobs") && count != 5 {
							t.Fatal("attempt scan preceded full global census")
						}
					}
					if count != 5 {
						t.Fatal("incomplete global census phase")
					}
				}
				runIDs := []string{"30"}
				if tc.name == "two-runs" {
					runIDs = append(runIDs, "31")
				}
				for _, id := range runIDs {
					runPath := runs + "/" + id
					jobPath := runPath + "/attempts/2/jobs"
					if reads[runPath] < 4 || reads[jobPath] < 2 {
						t.Errorf("missing repeated exact run metadata/jobs: %s", id)
					}
					want := []string{runPath, jobPath, runPath, runPath, jobPath, runPath}
					matched := 0
					for _, path := range readTrace {
						if matched < len(want) && path == want[matched] {
							matched++
						}
					}
					if matched != len(want) {
						t.Errorf("two independently bracketed exact run inventories missing: %s", id)
					}
				}
				t.Run("pure-policy-projection", func(t *testing.T) {
					assertV2PolicyProjection(t, ManagedJobLeafV2Policy(policy), got.PolicyDigest)
				})
				return
			}
			if err == nil || !reflect.DeepEqual(got, v2VerifyFixtureResult{}) {
				t.Fatal("invalid evidence returned authority")
			}
			if tc.reach != "" && !faultDelivered {
				t.Fatalf("refusal did not actually observe injected fault at %s (baseline denial is NOT evidence)", tc.reach)
			}
			if tc.reach == "" && len(reads) != 0 {
				t.Fatal("preflight failure made API reads")
			}
			if strings.Contains(tc.name, "symlink") || tc.name == "github-submodule" || tc.name == "workflow-executable" {
				if reads[contents] != 0 {
					t.Fatal("nonregular source path reached dereferencing Contents API")
				}
			}
		})
	}
}

// Independently exercise the existing resolver's private contents-scope
// projection on synthetic issuance receipts only. No verifier issuance call.
func TestManagedJobLeafV2CredentialContentsProjection(t *testing.T) {
	for _, tc := range []struct {
		name, requested, returned string
		want, refuse              bool
	}{
		{"actions-only", "", "", false, false},
		{"contents-read", "read", "read", true, false},
		{"contents-write", "write", "write", true, false},
		{"missing-contents", "read", "", false, true},
		{"unexpected-contents", "", "read", false, true},
		{"changed-contents-level", "read", "write", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			perms := map[string]string{"actions": "read"}
			if tc.requested != "" {
				perms["contents"] = tc.requested
			}
			calls := 0
			tr := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
					t.Fatal("wrong synthetic resolver route")
				}
				status := http.StatusOK
				var data any
				switch calls {
				case 1:
					if r.Method != "GET" || r.URL.Path != "/app/installations/3" {
						t.Fatal("wrong installation metadata path")
					}
					data = map[string]any{"id": 3, "app_id": 1, "target_id": 2, "target_type": "Organization", "suspended_at": nil, "account": map[string]any{"id": 2, "login": "example", "type": "Organization"}}
				case 2:
					if r.Method != "POST" || r.URL.Path != "/app/installations/3/access_tokens" {
						t.Fatal("wrong existing synthetic resolver issuance path")
					}
					var requested struct {
						RepositoryIDs []int64 `json:"repository_ids"`
						Permissions   map[string]string
					}
					if json.NewDecoder(r.Body).Decode(&requested) != nil || !reflect.DeepEqual(requested.RepositoryIDs, []int64{10}) || !reflect.DeepEqual(requested.Permissions, perms) {
						t.Fatal("resolver broadened requested scope")
					}
					returned := map[string]string{"actions": "read", "metadata": "read"}
					if tc.returned != "" {
						returned["contents"] = tc.returned
					}
					status = http.StatusCreated
					data = map[string]any{"token": "synthetic-p2a", "expires_at": time.Now().Add(time.Minute), "repository_selection": "selected", "repositories": []any{map[string]any{"id": 10}}, "permissions": returned}
				default:
					t.Fatal("extra resolver request")
				}
				body, err := json.Marshal(data)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(b, "example", []int64{10}, perms, func(context.Context) (string, error) { return "synthetic-jwt", nil }, tr)
			if err != nil {
				t.Fatal(err)
			}
			got, err := resolve(t.Context(), b)
			if calls != 2 {
				t.Fatal("missing actual synthetic scope exchange")
			}
			if tc.refuse {
				if err == nil || got.scope != nil || got.token != "" {
					t.Fatal("mismatched permission issued scope")
				}
				return
			}
			if err != nil || got.scope == nil || !got.scope.actionsRead || got.scope.contentsRead != tc.want || !reflect.DeepEqual(got.scope.repositoryIDs, []int64{10}) {
				t.Fatal("contents permission projection differs from exact returned scope")
			}
		})
	}
}
