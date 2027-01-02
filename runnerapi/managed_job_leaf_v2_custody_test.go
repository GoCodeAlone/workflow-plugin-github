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

type v2BoundInventoryFixturePost func(context.Context, []byte, ManagedJobLeafV2Policy, InstallationCredential, int64) (managedJobLeafV2Inventory, error)

// The baseline adapter called the existing naked prior-ID read. This now
// binds the private readback-only observation, never durable authority.
func bindV2InventoryFixture(ctx context.Context, raw []byte, p ManagedJobLeafV2Policy, c InstallationCredential, tr http.RoundTripper) (v2BoundInventoryFixturePost, error) {
	post, err := bindManagedJobLeafV2Inventory(ctx, raw, p, c, tr)
	return v2BoundInventoryFixturePost(post), err
}
func TestManagedJobLeafV2SameLiveInventoryCustody(t *testing.T) {
	const marker = "wfc-job-v2-10-30-2-build"
	const groups = "/orgs/example/actions/runner-groups"
	const org = "/orgs/example/actions/runners"
	const members = groups + "/50/runners"
	const repos = groups + "/50/repositories"
	for _, mode := range []string{"exact", "worker-change", "task-change", "policy-blob-change", "policy-sibling-change", "token-change", "expiry-change", "binding-change", "scope-change", "caller-map-mutation", "post-replay", "canceled-then-retry", "unknown-then-retry", "prior-id", "zero-id"} {
		t.Run(mode, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			input := jobLeafV2Fixture("build", marker)
			input["repository"] = "example/private"
			raw := jobLeafV2Raw(t, input)
			p := ManagedJobLeafV2Policy{Binding: b, Repository: "example/private", RepositoryID: 10, WorkflowID: 20, GroupID: 50, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved", BlobID: strings.Repeat("a", 40), SHA256: strings.Repeat("b", 64), Slots: map[string]string{"build": "Build"}, BaseLabels: []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}}
			c := InstallationCredential{binding: b, organization: "example", token: "synthetic-bound", expires: time.Now().Add(time.Minute), scope: &installationCredentialScope{repositoryIDs: []int64{10}, actionsRead: true, contentsRead: true, runnersRead: true}}
			compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
			if err != nil {
				t.Fatal(err)
			}
			_, digest, ok := freezeManagedJobLeafV2Policy(p, compiled)
			if !ok {
				t.Fatal("invalid policy fixture")
			}
			expected := compiled
			postPhase, failRead := false, false
			reads := map[string]int{}
			total := 0
			expectedToken := c.token
			list := func(key string, rows []map[string]any) map[string]any {
				return map[string]any{"total_count": len(rows), key: rows}
			}
			runner := func(id int64, name string, names []string) map[string]any {
				ls := make([]map[string]any, 0, len(names))
				for i, n := range names {
					kind := "custom"
					if strings.EqualFold(n, "linux") || strings.EqualFold(n, "x64") || strings.EqualFold(n, "self-hosted") {
						kind = "read-only"
					}
					ls = append(ls, map[string]any{"id": i + 1, "name": n, "type": kind})
				}
				return map[string]any{"id": id, "name": name, "status": "offline", "busy": false, "labels": ls}
			}
			tr := observationRoundTripper(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet || req.URL.Scheme != "https" || req.URL.Host != "api.github.com" || req.Header.Get("Authorization") != "Bearer "+expectedToken || req.Header.Get("X-GitHub-Api-Version") != "2026-03-10" || req.Body != nil {
					t.Fatal("unexpected or effectful transport call")
				}
				q := req.URL.Query()
				key := req.URL.Path
				if q.Get("visible_to_repository") != "" {
					if req.URL.Path != groups || q.Get("visible_to_repository") != "private" || len(q["visible_to_repository"]) != 1 {
						t.Fatal("repository visibility filter must be the organization-scoped repository name")
					}
					key += "?visible"
				}
				reads[key]++
				total++
				var doc map[string]any
				switch req.URL.Path {
				case groups:
					doc = list("runner_groups", []map[string]any{{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": []string{"example/private/.github/workflows/ci.yml@refs/heads/main"}, "default": false, "inherited": false}})
				case repos:
					doc = list("repositories", []map[string]any{{"id": 10, "full_name": "example/private", "private": true, "fork": false, "owner": map[string]any{"id": 2}}})
				case org, members:
					rows := []map[string]any{runner(11, "unrelated", p.BaseLabels)}
					if postPhase {
						rows = append(rows, runner(33, expected.Spec.RunnerName, expected.Spec.Labels))
					}
					doc = list("runners", rows)
				default:
					t.Fatal("unexpected path")
				}
				status := http.StatusOK
				if failRead {
					status = http.StatusServiceUnavailable
				}
				data, _ := json.Marshal(doc)
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(data))), ContentLength: int64(len(data))}, nil
			})
			post, err := bindV2InventoryFixture(t.Context(), raw, p, c, tr)
			if err != nil || post == nil {
				t.Fatalf("pre binding failed: %v", err)
			}
			for _, key := range []string{groups, groups + "?visible", repos, org, members} {
				if reads[key] != 1 {
					t.Fatalf("incomplete pre-read %s", key)
				}
			}
			if total != 5 {
				t.Fatal("wrong exact pre count")
			}
			postPhase = true
			postRaw := slices.Clone(raw)
			postP := p
			postC := c
			var wantErr error
			switch mode {
			case "worker-change":
				input["worker_id"] = "other-worker"
				postRaw = jobLeafV2Raw(t, input)
				wantErr = ErrQueuedDemandUncertain
			case "task-change":
				input["task_id"] = "other-task"
				postRaw = jobLeafV2Raw(t, input)
				wantErr = ErrQueuedDemandUncertain
			case "policy-blob-change":
				postP.BlobID = strings.Repeat("c", 40)
				wantErr = ErrQueuedDemandUncertain
			case "policy-sibling-change":
				postP.Slots = map[string]string{"build": "Build", "test": "Test"}
				wantErr = ErrQueuedDemandUncertain
			case "token-change":
				postC.token = "synthetic-other"
				expectedToken = postC.token
				wantErr = ErrQueuedDemandUnavailable
			case "expiry-change":
				postC.expires = postC.expires.Add(time.Minute)
				wantErr = ErrQueuedDemandUnavailable
			case "binding-change":
				postC.binding.Generation++
				postP.Binding = postC.binding
				wantErr = ErrQueuedDemandUncertain
			case "scope-change":
				postC.scope = &installationCredentialScope{repositoryIDs: []int64{10, 11}, contentsRead: true, actionsRead: true, runnersRead: true}
				wantErr = ErrQueuedDemandUnavailable
			case "caller-map-mutation":
				postP.Slots = map[string]string{"build": "Build"}
				p.Slots["test"] = "Test" // stored frozen policy must remain exact; postP is original semantic snapshot
			}
			expected, err = CompileManagedQueuedWorkflowInputV2(postRaw)
			if err != nil {
				t.Fatal("post mutant invalid rather than mismatched")
			}
			var id int64 = 33
			ctx := t.Context()
			if mode == "prior-id" {
				id = 11
				wantErr = ErrQueuedDemandUncertain
			}
			if mode == "zero-id" {
				id = 0
				wantErr = ErrQueuedDemandUncertain
			}
			if mode == "canceled-then-retry" {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
				wantErr = context.Canceled
			}
			if mode == "unknown-then-retry" {
				failRead = true
				wantErr = ErrQueuedDemandUnavailable
			}
			got, err := post(ctx, postRaw, postP, postC, id)
			if wantErr != nil {
				wantCount := 5
				if mode == "unknown-then-retry" {
					wantCount = 6
				}
				if !errors.Is(err, wantErr) || !reflect.DeepEqual(got, managedJobLeafV2Inventory{}) || total != wantCount {
					t.Errorf("wanted exact typed refusal and no extra reads: got err=%v count=%d", err, total)
				}
			} else {
				want := managedJobLeafV2Inventory{RequestDigest: compiled.RequestDigest, PolicyDigest: digest, PriorIDs: []int64{11}, ObservedID: 33}
				if err != nil || !reflect.DeepEqual(got, want) || total != 10 {
					t.Errorf("same-live exact readback failed: err=%v count=%d", err, total)
				}
			}
			if mode == "post-replay" || mode == "canceled-then-retry" || mode == "unknown-then-retry" {
				count := total
				failRead = false
				got, err = post(t.Context(), raw, p, c, 33)
				if !errors.Is(err, ErrQueuedDemandUncertain) || !reflect.DeepEqual(got, managedJobLeafV2Inventory{}) || total != count {
					t.Errorf("consumed same-live observation replayed: err=%v count=%d", err, total)
				}
			}
		})
	}
}
