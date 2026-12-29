package runnerapi

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// Original test-only prospective discovery seam deliberately denied.
// Bind only the adapter to actual discovery. Fault delivery remains mandatory.
type v2DiscoveryFixtureResult struct {
	Target                             QueuedJobTarget
	Slot, BlobID, SHA256, PolicyDigest string
	ObservedAt                         time.Time
}

func discoverV2Fixture(ctx context.Context, p ManagedJobLeafV2Policy, c InstallationCredential, tr http.RoundTripper) (v2DiscoveryFixtureResult, error) {
	got, err := DiscoverManagedJobLeafV2(ctx, p, c, tr)
	return v2DiscoveryFixtureResult(got), err
}

func TestManagedJobLeafV2DiscoverOrdinaryMain(t *testing.T) {
	slots := []string{"build", "test", "validate", "migration"}
	names := []string{"Build", "Test", "Validate", "Migration"}
	base := []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}
	source := "name: Synthetic ordinary discovery\non: [push, workflow_dispatch]\njobs:\n"
	for i, s := range slots {
		source += fmt.Sprintf("  %s:\n    name: %s\n    runs-on:\n      group: approved\n      labels: [self-hosted, linux, X64, wfc-ghp-staging, wfc-ghp-ephemeral, 'wfc-job-v2-${{ github.repository_id }}-${{ github.run_id }}-${{ github.run_attempt }}-%s']\n    steps:\n      - run: echo synthetic\n", s, names[i], s)
	}
	blob := fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("blob %d\x00%s", len(source), source))))
	sha := fmt.Sprintf("%x", sha256.Sum256([]byte(source)))
	head := strings.Repeat("a", 40)
	head30 := strings.Repeat("b", 40)
	rootTree, githubTree, workflowsTree := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("3", 40)
	root30, github30, workflows30 := strings.Repeat("4", 40), strings.Repeat("5", 40), strings.Repeat("6", 40)
	bind := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	const repo = "/repos/example/private"
	const runs = repo + "/actions/runs"
	const group = "/orgs/example/actions/runner-groups/50"
	const contents = repo + "/contents/.github/workflows/ci.yml"
	const run9 = runs + "/9"
	const jobs9 = run9 + "/attempts/3/jobs"
	const run30 = runs + "/30"
	const jobs30 = run30 + "/attempts/2/jobs"
	cases := []struct {
		name, reach      string
		positive, absent bool
	}{
		{"numeric-run-job-order", "", true, false}, {"reversed-lists", "", true, false}, {"assigned-earlier-leaf", "", true, false}, {"later-run-only-eligible", "", true, false},
		{"empty-census", runs, false, true}, {"no-eligible-leaf", jobs9, false, true},
		{"foreign-workflow", runs, false, false}, {"foreign-pr", runs, false, false}, {"foreign-branch", runs, false, false}, {"dispatch-refused", runs, false, false}, {"late-foreign", runs, false, false},
		{"assigned-foreign-group-id", jobs9, false, false}, {"assigned-wrong-group-name", jobs9, false, false}, {"generic-subset", jobs9, false, false}, {"missing-slot", jobs9, false, false}, {"duplicate-slot", jobs9, false, false}, {"duplicate-job-cross-run", jobs30, false, false}, {"wrong-name", jobs9, false, false}, {"marker-case", jobs9, false, false}, {"wrong-attempt-marker", jobs9, false, false}, {"partial-jobs", jobs9, false, false}, {"waiting-job", jobs9, false, false},
		{"partial-runs", runs, false, false}, {"duplicate-runs", runs, false, false}, {"waiting-run", runs, false, false}, {"late-winner-assigned", jobs9, false, false}, {"first-run-change", run9, false, false}, {"late-run-change", run9, false, false}, {"source-drift", contents, false, false}, {"missing-required-group", group, false, false}, {"rate-limited", runs, false, false}, {"unavailable", runs, false, false}, {"redirect", runs, false, false}, {"canceled-during-read", runs, false, false},
		{"bad-base-label", "", false, false}, {"missing-base-label", "", false, false}, {"duplicate-base-label", "", false, false}, {"wrong-policy-source", "", false, false}, {"duplicate-slot-name", "", false, false},
		{"missing-contents-scope", "", false, false}, {"wrong-scope", "", false, false}, {"pre-canceled", "", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := ManagedJobLeafV2Policy{Binding: bind, Repository: "example/private", RepositoryID: 10, WorkflowID: 20, GroupID: 50, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved", BlobID: blob, SHA256: sha, Slots: map[string]string{}, BaseLabels: slices.Clone(base)}
			for i, s := range slots {
				p.Slots[s] = names[i]
			}
			c := InstallationCredential{binding: bind, organization: "example", token: "synthetic-p2b1", expires: time.Now().Add(time.Minute), scope: &installationCredentialScope{repositoryIDs: []int64{10}, actionsRead: true, contentsRead: true}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch tc.name {
			case "bad-base-label":
				p.BaseLabels[3] = "arbitrary-lane"
			case "missing-base-label":
				p.BaseLabels = p.BaseLabels[:4]
			case "duplicate-base-label":
				p.BaseLabels[3] = "SELF-HOSTED"
			case "wrong-policy-source":
				p.SHA256 = "not-a-digest"
			case "duplicate-slot-name":
				p.Slots["test"] = "Build"
			case "missing-contents-scope":
				c.scope.contentsRead = false
			case "wrong-scope":
				c.scope.repositoryIDs = []int64{10, 11}
			case "pre-canceled":
				cancel()
			}
			// Run9 (not lexical 30 before 9), jobs slot-order 15,7,11,12.
			// Numeric winner test7; independent selected compiler policy digest oracle.
			wantRun, wantAttempt, wantJob, wantSlot := int64(9), int64(3), int64(7), "test"
			if tc.name == "assigned-earlier-leaf" {
				wantJob, wantSlot = 11, "validate"
			}
			if tc.name == "later-run-only-eligible" {
				wantRun, wantAttempt, wantJob, wantSlot = 30, 2, 2, "migration"
			}
			var want ManagedQueuedWorkflowV2
			var wantDigest string
			if tc.positive {
				raw := jobLeafV2Fixture(wantSlot, fmt.Sprintf("wfc-job-v2-10-%d-%d-%s", wantRun, wantAttempt, wantSlot))
				raw["repository"] = p.Repository // exact reviewed canonical route spelling
				raw["workflow_run_id"] = wantRun
				raw["expected_run_attempt"] = wantAttempt
				raw["workflow_job_id"] = wantJob
				raw["workflow_blob_sha256"] = sha
				if wantRun == 30 {
					raw["expected_head_sha"] = head30
				}
				var err error
				want, err = CompileManagedQueuedWorkflowInputV2(jobLeafV2Raw(t, raw))
				if err != nil {
					t.Fatalf("existing selected compiler oracle: %v", err)
				}
				_, wantDigest, _ = freezeManagedJobLeafV2Policy(p, want)
				if wantDigest == "" {
					t.Fatal("existing selected policy oracle refused")
				}
			}
			reads := map[string]int{}
			type fixturePhase struct {
				reads, statuses map[string]int
				trace           []string
			}
			var phases []fixturePhase
			mutations := 0
			delivered := false
			deliveredPhase := 0
			fault := func() { delivered = true; deliveredPhase = len(phases) }
			assertComplete := func(phase fixturePhase) {
				for _, status := range []string{"queued", "in_progress", "requested", "waiting", "pending"} {
					if phase.statuses[status] != 1 {
						t.Errorf("phase status %s count=%d, want one", status, phase.statuses[status])
					}
				}
				for _, path := range []string{repo, repo + "/actions/workflows/20", group, group + "/repositories"} {
					if phase.reads[path] != 1 {
						t.Errorf("phase authority %s count=%d, want one", path, phase.reads[path])
					}
				}
				count := 0
				for _, path := range phase.trace {
					if path == runs {
						count++
					}
					if (path == jobs9 || path == jobs30) && count != 5 {
						t.Fatal("jobs read before complete phase census")
					}
				}
				if count != 5 {
					t.Fatal("incomplete phase")
				}
				if tc.name == "empty-census" {
					if phase.reads[jobs9] != 0 || phase.reads[jobs30] != 0 {
						t.Fatal("empty inventory read jobs")
					}
					return
				}
				for _, pair := range [][2]string{{run9, jobs9}, {run30, jobs30}} {
					if phase.reads[pair[0]] != 2 || phase.reads[pair[1]] != 1 {
						t.Errorf("wrong independent run/jobs read counts: %s", pair[0])
					}
					expected := []string{pair[0], pair[1], pair[0]}
					matched := 0
					for _, path := range phase.trace {
						if matched < len(expected) && path == expected[matched] {
							matched++
						}
					}
					if matched != len(expected) {
						t.Fatal("missing per-run independent R/J/R")
					}
				}
				for _, path := range []string{repo + "/git/commits/" + head, repo + "/git/trees/" + rootTree, repo + "/git/trees/" + githubTree, repo + "/git/trees/" + workflowsTree, contents + "?ref=" + head, repo + "/git/commits/" + head30, repo + "/git/trees/" + root30, repo + "/git/trees/" + github30, repo + "/git/trees/" + workflows30, contents + "?ref=" + head30} {
					if phase.reads[path] != 1 {
						t.Errorf("one immutable source custody per distinct head/phase: %s count=%d", path, phase.reads[path])
					}
				}
			}

			repository := func() map[string]any {
				return map[string]any{"id": 10, "full_name": "example/private", "private": true, "fork": false, "owner": map[string]any{"id": 2}}
			}
			run := func(id int64) map[string]any {
				attempt := int64(2)
				if id == 9 {
					attempt = 3
				}
				h := head
				if id == 30 {
					h = head30
				}
				return map[string]any{"id": id, "repository": repository(), "head_repository": repository(), "workflow_id": 20, "event": "push", "run_attempt": attempt, "path": p.Path, "head_branch": "main", "head_sha": h, "status": "in_progress", "conclusion": nil}
			}
			entry := func(path, mode, typ, sha string) map[string]any {
				return map[string]any{"path": path, "mode": mode, "type": typ, "sha": sha}
			}
			tr := attemptJobTestTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet {
					mutations++
					t.Error("non-GET discovery")
					return nil, ErrQueuedDemandUncertain
				}
				if req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.Header.Get("Authorization") != "Bearer synthetic-p2b1" || req.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("wrong fixed authenticated boundary")
				}
				if deadline, ok := req.Context().Deadline(); !ok || time.Until(deadline) > 30*time.Second {
					t.Fatal("unbounded request")
				}
				path := req.URL.Path
				if req.URL.EscapedPath() != path {
					t.Fatal("encoded path alias")
				}
				for _, prefix := range []string{repo, "/orgs/example"} {
					if len(path) >= len(prefix) && strings.EqualFold(path[:len(prefix)], prefix) {
						path = prefix + path[len(prefix):]
						break
					}
				}
				reads[path]++
				// Each phase starts with the fixed repository authority GET,
				// not the second observation of an arbitrary status/endpoint.
				if path == repo {
					if len(phases) == 1 {
						assertComplete(phases[0])
					}
					if len(phases) >= 2 {
						t.Fatal("third authority phase/retry")
					}
					phases = append(phases, fixturePhase{reads: map[string]int{}, statuses: map[string]int{}})
				}
				if len(phases) == 0 {
					t.Fatal("request before phase authority")
				}
				phase := &phases[len(phases)-1]
				key := path
				if path == contents {
					key += "?" + req.URL.RawQuery
				}
				phase.reads[key]++
				phase.trace = append(phase.trace, path)
				if path != runs && path != jobs9 && path != jobs30 && path != contents && path != group+"/repositories" && req.URL.RawQuery != "" {
					t.Fatal("unexpected query")
				}
				var value any
				code := http.StatusOK
				headers := make(http.Header)
				switch path {
				case repo:
					value = repository()
				case repo + "/actions/workflows/20":
					value = map[string]any{"id": 20, "path": p.Path, "state": "active"}
				case group:
					if tc.name == "missing-required-group" {
						fault()
					}
					value = map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": tc.name != "missing-required-group", "selected_workflows": []string{"example/private/.github/workflows/ci.yml@refs/heads/main"}, "default": false, "inherited": false}
				case group + "/repositories":
					if req.URL.RawQuery != "per_page=100" {
						t.Fatal("wrong selected repo query")
					}
					value = map[string]any{"total_count": 1, "repositories": []any{repository()}}
				case runs:
					q := req.URL.Query()
					status := q.Get("status")
					if len(q) != 3 || len(q["status"]) != 1 || len(q["per_page"]) != 1 || len(q["page"]) != 1 || q.Get("per_page") != "20" || q.Get("page") != "1" || !slices.Contains([]string{"queued", "in_progress", "requested", "waiting", "pending"}, status) {
						t.Fatal("not exact unfiltered repository census")
					}
					phase.statuses[status]++
					if phase.statuses[status] != 1 {
						t.Fatal("same status retried within phase")
					}
					switch tc.name {
					case "rate-limited":
						code = http.StatusTooManyRequests
						fault()
					case "unavailable":
						code = http.StatusServiceUnavailable
						fault()
					case "redirect":
						code = http.StatusFound
						headers.Set("Location", "https://attacker.invalid/")
						fault()
					case "canceled-during-read":
						cancel()
						fault()
					}
					rows := []any{}
					if status == "in_progress" && tc.name != "empty-census" {
						a, b := run(30), run(9)
						switch tc.name {
						case "foreign-workflow":
							b["workflow_id"] = 21
							b["path"] = ".github/workflows/foreign.yml"
							fault()
						case "foreign-pr":
							b["event"] = "pull_request"
							fault()
						case "foreign-branch":
							b["head_branch"] = "feat/other"
							fault()
						case "dispatch-refused":
							b["event"] = "workflow_dispatch"
							fault()
						case "late-foreign":
							if len(phases) == 2 {
								b["workflow_id"] = 21
								b["path"] = ".github/workflows/foreign.yml"
								fault()
							}
						case "duplicate-runs":
							rows = append(rows, a)
							fault()
						}
						if tc.name == "reversed-lists" {
							rows = append(rows, b, a)
						} else {
							rows = append(rows, a, b)
						}
					}
					if status == "waiting" && tc.name == "waiting-run" {
						a := run(9)
						a["status"] = "waiting"
						rows = append(rows, a)
						fault()
					}
					total := len(rows)
					if tc.name == "partial-runs" {
						total++
						fault()
					}
					if tc.name == "empty-census" {
						fault()
					}
					value = map[string]any{"total_count": total, "workflow_runs": rows}
				case run9, run30:
					id := int64(9)
					if path == run30 {
						id = 30
					}
					a := run(id)
					if path == run9 && phase.reads[path] == 2 && ((tc.name == "first-run-change" && len(phases) == 1) || (tc.name == "late-run-change" && len(phases) == 2)) {
						if phase.reads[jobs9] != 1 {
							t.Fatal("run drift injection requires exactly one intervening same-phase attempt jobs read")
						}
						a["run_attempt"] = 4
						fault()
					}
					value = a
				case jobs9, jobs30:
					if req.URL.RawQuery != "per_page=100" {
						t.Fatal("wrong exact attempt query")
					}
					id, attempt := int64(9), int64(3)
					h := head
					ids := []int64{15, 7, 11, 12}
					if path == jobs30 {
						id, attempt = 30, 2
						h = head30
						ids = []int64{18, 17, 16, 2}
					}
					rows := []any{}
					for i, slot := range slots {
						labels := append(slices.Clone(base), fmt.Sprintf("wfc-job-v2-10-%d-%d-%s", id, attempt, slot))
						j := map[string]any{"id": ids[i], "name": names[i], "run_id": id, "run_attempt": attempt, "head_sha": h, "head_branch": "main", "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": labels}
						if tc.name == "no-eligible-leaf" || (tc.name == "later-run-only-eligible" && id == 9) || ((tc.name == "assigned-earlier-leaf" || tc.name == "assigned-foreign-group-id" || tc.name == "assigned-wrong-group-name") && id == 9 && i == 1) || (tc.name == "late-winner-assigned" && id == 9 && i == 1 && len(phases) == 2) {
							j["status"] = "in_progress"
							j["runner_id"] = 99
							j["runner_group_id"] = 50
							j["runner_name"] = "existing"
							j["runner_group_name"] = "approved"
							if tc.name == "assigned-foreign-group-id" {
								j["runner_group_id"] = 51
								fault()
							}
							if tc.name == "assigned-wrong-group-name" {
								j["runner_group_name"] = "other"
								fault()
							}
							if tc.name == "late-winner-assigned" || tc.name == "no-eligible-leaf" {
								fault()
							}
						}
						if id == 9 && i == 1 {
							switch tc.name {
							case "generic-subset":
								j["labels"] = []string{"self-hosted", "linux", "X64"}
								fault()
							case "missing-slot":
								fault()
								continue
							case "duplicate-slot":
								j["name"] = "Build"
								fault()
							case "wrong-name":
								j["name"] = "Unreviewed"
								fault()
							case "marker-case":
								labels[5] = strings.ToUpper(labels[5])
								fault()
							case "wrong-attempt-marker":
								labels[5] = "wfc-job-v2-10-9-2-test"
								fault()
							case "waiting-job":
								j["status"] = "waiting"
								fault()
							}
						}
						if tc.name == "duplicate-job-cross-run" && id == 30 && i == 1 {
							j["id"] = 7
							fault()
						}
						rows = append(rows, j)
					}
					if tc.name == "reversed-lists" {
						slices.Reverse(rows)
					}
					total := len(rows)
					if tc.name == "partial-jobs" && id == 9 {
						total++
						fault()
					}
					value = map[string]any{"total_count": total, "jobs": rows}
				case repo + "/git/commits/" + head:
					value = map[string]any{"sha": head, "tree": map[string]any{"sha": rootTree}}
				case repo + "/git/trees/" + rootTree:
					value = map[string]any{"sha": rootTree, "truncated": false, "tree": []any{entry(".github", "040000", "tree", githubTree)}}
				case repo + "/git/trees/" + githubTree:
					value = map[string]any{"sha": githubTree, "truncated": false, "tree": []any{entry("workflows", "040000", "tree", workflowsTree)}}
				case repo + "/git/trees/" + workflowsTree:
					value = map[string]any{"sha": workflowsTree, "truncated": false, "tree": []any{entry("ci.yml", "100644", "blob", blob)}}
				case repo + "/git/commits/" + head30:
					value = map[string]any{"sha": head30, "tree": map[string]any{"sha": root30}}
				case repo + "/git/trees/" + root30:
					value = map[string]any{"sha": root30, "truncated": false, "tree": []any{entry(".github", "040000", "tree", github30)}}
				case repo + "/git/trees/" + github30:
					value = map[string]any{"sha": github30, "truncated": false, "tree": []any{entry("workflows", "040000", "tree", workflows30)}}
				case repo + "/git/trees/" + workflows30:
					value = map[string]any{"sha": workflows30, "truncated": false, "tree": []any{entry("ci.yml", "100644", "blob", blob)}}
				case contents:
					if req.URL.RawQuery != "ref="+head && req.URL.RawQuery != "ref="+head30 {
						t.Fatal("not immutable contents ref")
					}
					b := source
					if tc.name == "source-drift" {
						b += "modified"
						fault()
					}
					value = map[string]any{"name": "ci.yml", "path": p.Path, "type": "file", "sha": blob, "size": len(b), "encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte(b))}
				default:
					t.Fatalf("unexpected or workflow-filtered path: %s", path)
				}
				b, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(string(b))), Header: headers}, nil
			})
			before := time.Now()
			got, err := discoverV2Fixture(ctx, p, c, tr)
			after := time.Now()
			if mutations != 0 {
				t.Fatal("discovery attempted mutation")
			}
			if tc.positive {
				if err != nil {
					t.Fatalf("ordinary candidate discovery refused: %v", err)
				}
				if !reflect.DeepEqual(got.Target, want.Target) || got.Slot != wantSlot || got.BlobID != blob || got.SHA256 != sha || got.PolicyDigest != wantDigest || got.ObservedAt.IsZero() || got.ObservedAt.Before(before) || got.ObservedAt.After(after) {
					t.Fatal("wrong deterministic leaf or policy digest parity")
				}
			} else {
				if err == nil || !reflect.DeepEqual(got, v2DiscoveryFixtureResult{}) {
					t.Fatal("invalid or absent evidence returned candidate")
				}
				wantErr := ErrQueuedDemandUncertain
				switch tc.name {
				case "empty-census", "no-eligible-leaf":
					wantErr = ErrQueuedDemandAbsent
				case "partial-runs", "partial-jobs":
					wantErr = ErrQueuedDemandIncomplete
				case "missing-contents-scope", "wrong-scope", "unavailable", "redirect":
					wantErr = ErrQueuedDemandUnavailable
				case "rate-limited":
					wantErr = ErrQueuedDemandRateLimited
				case "pre-canceled", "canceled-during-read":
					wantErr = context.Canceled
				}
				if !errors.Is(err, wantErr) || (!tc.absent && errors.Is(err, ErrQueuedDemandAbsent)) {
					t.Errorf("wrong typed refusal: got %v want %v", err, wantErr)
				}

				if tc.reach != "" && !delivered {
					t.Fatalf("did not observe actual injected scenario at %s (baseline denial NOT evidence)", tc.reach)
				}
				if tc.reach == "" && len(reads) != 0 {
					t.Fatal("invalid preflight made API reads")
				}
			}
			if tc.name == "late-foreign" || tc.name == "late-winner-assigned" || tc.name == "late-run-change" {
				if len(phases) != 2 || deliveredPhase != 2 {
					t.Fatal("late fault not delivered in distinct second full observation")
				}
				assertComplete(phases[0])
				if tc.name != "late-foreign" {
					for _, status := range []string{"queued", "in_progress", "requested", "waiting", "pending"} {
						if phases[1].statuses[status] != 1 {
							t.Fatal("late attempt fault before second complete global census")
						}
					}
				}
			}
			if tc.name == "first-run-change" && (len(phases) != 1 || deliveredPhase != 1) {
				t.Fatal("first bracketing fault not in first phase")
			}
			if !tc.positive && !tc.absent {
				return
			}
			if len(phases) != 2 {
				t.Fatal("not two distinct authority/census phases")
			}
			for _, phase := range phases {
				assertComplete(phase)
			}
			if tc.positive {
				t.Run("pure-policy-projection", func(t *testing.T) {
					assertV2PolicyProjection(t, p, got.PolicyDigest)
				})
			}

		})
	}
}

// Test the private boundary immediately after a complete, equal snapshot.
// An already expired or changed exact verified scope must authorize neither
// a selected leaf nor a complete-absence conclusion. No clock sleeps.
func TestManagedJobLeafV2DiscoveryFinalCredential(t *testing.T) {
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	policy := ManagedJobLeafV2Policy{Binding: binding, Repository: "example/private", RepositoryID: 10, WorkflowID: 20, GroupID: 50, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved", BlobID: strings.Repeat("a", 40), SHA256: strings.Repeat("b", 64), Slots: map[string]string{"test": "Test"}, BaseLabels: []string{"self-hosted", "linux", "x64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}}
	frozen, digest, ok := freezeManagedJobLeafV2RoutePolicy(policy)
	if !ok {
		t.Fatal("fixture policy refused")
	}
	labels := append(slices.Clone(frozen.BaseLabels), "wfc-job-v2-10-9-3-test")
	for _, outcome := range []string{"candidate", "absence"} {
		t.Run(outcome, func(t *testing.T) {
			for _, state := range []string{"valid", "expired", "wrong-binding", "wrong-scope"} {
				t.Run(state, func(t *testing.T) {
					var snapshot []v2CensusAttempt
					if outcome == "candidate" {
						snapshot = []v2CensusAttempt{{Run: v2CensusRun{RunID: 9, Attempt: 3, Event: "push", Head: strings.Repeat("c", 40), Status: "in_progress"}, Jobs: []v2CensusJob{{ID: 7, Name: "Test", Slot: "test", Status: "queued", Labels: labels}}}}
					}
					credential := InstallationCredential{binding: binding, organization: "example", token: "synthetic", expires: time.Now().Add(time.Minute), scope: &installationCredentialScope{repositoryIDs: []int64{10}, actionsRead: true, contentsRead: true}}
					switch state {
					case "expired":
						credential.expires = time.Now().Add(-time.Second)
					case "wrong-binding":
						credential.binding.Generation++
					case "wrong-scope":
						credential.scope.repositoryIDs = []int64{10, 11}
					}
					got, err := finishManagedJobLeafV2Discovery(t.Context(), frozen, credential, digest, snapshot)
					if state != "valid" {
						if !errors.Is(err, ErrQueuedDemandUnavailable) || !reflect.DeepEqual(got, ManagedJobLeafV2Discovery{}) {
							t.Fatal("stale/changed scope returned authority or absence")
						}
						return
					}
					if outcome == "absence" {
						if !errors.Is(err, ErrQueuedDemandAbsent) || !reflect.DeepEqual(got, ManagedJobLeafV2Discovery{}) {
							t.Fatal("valid complete absence control failed")
						}
						return
					}
					if err != nil || got.Target.JobID != 7 || got.Slot != "test" || got.PolicyDigest != digest || got.ObservedAt.IsZero() {
						t.Fatal("valid candidate control failed")
					}
				})
			}
		})
	}
}
