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
	"sync"
	"testing"
	"time"
)

// Prospective test-only witness spelling. This is NOT canonical DB authority.
// The real integration must project only the existing acquired callback
// admission, and separately prove the committed attempted row in real PG.
type v2CreateFixtureWitness = ManagedJobLeafV2Attempt

type v2CreateFixtureCall func(context.Context, v2CreateFixtureWitness) (ApprovedCreateResult, error)

// Adapter delegates the reviewed prospective fixture to the actual facade.
// The witness is still synthetic caller input; no real database authority.
func newV2CreateFixture(raw []byte, policy ManagedJobLeafV2Policy, witness v2CreateFixtureWitness, resolve InstallationCredentialResolver, transport http.RoundTripper) v2CreateFixtureCall {
	facade, err := NewManagedJobLeafV2Create(raw, policy, witness, resolve, transport)
	if err != nil {
		return func(context.Context, v2CreateFixtureWitness) (ApprovedCreateResult, error) {
			return ApprovedCreateResult{}, err
		}
	}
	return facade.Create
}

type v2CreatePhase struct {
	paths    []string
	statuses map[string]int
}

func TestManagedJobLeafV2CreateFacadeProspective(t *testing.T) {
	const repo = "/repos/example/private"
	const runs = repo + "/actions/runs"
	const runPath = runs + "/30"
	const jobs = runPath + "/attempts/2/jobs"
	const groupList = "/orgs/example/actions/runner-groups"
	const group = groupList + "/50"
	const orgRunners = "/orgs/example/actions/runners"
	const members = group + "/runners"
	const repos = group + "/repositories"
	const contents = repo + "/contents/.github/workflows/ci.yml"
	const postPath = orgRunners + "/generate-jitconfig"
	const marker = "wfc-job-v2-10-30-2-build"
	base := []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}
	source := "name: Synthetic ordinary fixture\non: [push]\njobs:\n  build:\n    name: Build\n    runs-on:\n      group: approved\n      labels: [self-hosted, linux, X64, wfc-ghp-staging, wfc-ghp-ephemeral, 'wfc-job-v2-${{ github.repository_id }}-${{ github.run_id }}-${{ github.run_attempt }}-build']\n    steps:\n      - run: echo synthetic\n"
	blob := fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("blob %d\x00%s", len(source), source))))
	sha := fmt.Sprintf("%x", sha256.Sum256([]byte(source)))
	head := strings.Repeat("a", 40)
	rootTree, githubTree, workflowsTree := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("3", 40)
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	policy := ManagedJobLeafV2Policy{Binding: binding, Repository: "example/private", RepositoryID: 10, WorkflowID: 20, GroupID: 50, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved", BlobID: blob, SHA256: sha, Slots: map[string]string{"build": "Build"}, BaseLabels: slices.Clone(base)}
	for _, mode := range []string{
		"exact", "concurrent-one-winner", "immutable-constructor", "read-only-inventory-control", "read-only", "omitted-write", "wrong-returned-level",
		"wrong-request", "wrong-policy", "wrong-lease", "wrong-org", "wrong-pool", "wrong-credential", "wrong-kind", "wrong-operation", "wrong-enrollment", "wrong-binding", "wrong-generation", "wrong-task", "wrong-worker", "wrong-revision", "wrong-nonce", "pre-canceled",
		"pre-group", "pre-collision", "late-foreign", "late-distinct-foreign", "late-assigned", "wrong-source", "generic-sibling", "generic-competitor",
		"post-timeout", "post-bad-response", "post-redirect", "post-canceled", "post-missing-runner", "post-wrong-name", "post-busy", "post-unavailable",
	} {
		t.Run(mode, func(t *testing.T) {
			input := jobLeafV2Fixture("build", marker)
			input["repository"] = policy.Repository
			input["organization"] = "example"
			input["workflow_job_id"] = int64(40)
			input["workflow_blob_sha256"] = sha
			input["event"] = "push"
			raw := jobLeafV2Raw(t, input)
			compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
			if err != nil {
				t.Fatal("existing exact compiler refused fixture", err)
			}
			_, pd, ok := freezeManagedJobLeafV2Policy(policy, compiled)
			if !ok {
				t.Fatal("existing exact policy refused fixture")
			}
			wantLabels := append(slices.Clone(base), marker, compiled.Spec.RunnerName)
			if len(compiled.Spec.Labels) != 7 || !exactRunnerObservationLabels(compiled.Spec.Labels, wantLabels) {
				t.Fatal("incorrect independent compiled registration label fixture")
			}
			witness := v2CreateFixtureWitness{OperationID: "synthetic-operation", Kind: "jit-attach", LeaseID: "synthetic-lease", OrgID: "synthetic-org", PoolID: "synthetic-pool", CredentialID: "synthetic-worker-credential", EnrollmentID: "synthetic-enrollment", BindingID: "synthetic-binding", WorkerID: compiled.Spec.WorkerID, TaskID: compiled.Spec.TaskID, Installation: binding, Revision: 2, Nonce: "synthetic-attempt-nonce", RequestDigest: compiled.RequestDigest, PolicyDigest: pd}
			attempt := witness
			switch mode {
			case "wrong-request":
				attempt.RequestDigest = strings.Repeat("9", 64)
			case "wrong-policy":
				attempt.PolicyDigest = strings.Repeat("8", 64)
			case "wrong-lease":
				attempt.LeaseID = "other-lease"
			case "wrong-org":
				attempt.OrgID = "other-org"
			case "wrong-pool":
				attempt.PoolID = "other-pool"
			case "wrong-credential":
				attempt.CredentialID = "other-credential"
			case "wrong-kind":
				attempt.Kind = "cleanup"
			case "wrong-operation":
				attempt.OperationID = "other-operation"
			case "wrong-enrollment":
				attempt.EnrollmentID = "other-enrollment"
			case "wrong-binding":
				attempt.BindingID = "other-binding"
			case "wrong-generation":
				attempt.Installation.Generation++
			case "wrong-task":
				attempt.TaskID = "other-task"
			case "wrong-worker":
				attempt.WorkerID = "other-worker"
			case "wrong-revision":
				attempt.Revision++
			case "wrong-nonce":
				attempt.Nonce = "other-nonce"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "pre-canceled" {
				cancel()
			}
			// The caller's synthetic witness is fixed before any resolver
			// invocation. Real canonical commit evidence belongs to Compute.
			var resolverCalls, exchanges, posts int
			var pre, post []string
			var phases []v2CreatePhase
			var delivered bool
			var telemetryMu sync.Mutex
			postEntered, releasePost := make(chan struct{}), make(chan struct{})
			requested := map[string]string{"actions": "read", "contents": "read", "organization_self_hosted_runners": "write"}
			if mode == "read-only" || mode == "read-only-inventory-control" {
				requested["organization_self_hosted_runners"] = "read"
			}
			if mode == "omitted-write" {
				delete(requested, "organization_self_hosted_runners")
			}
			returned := map[string]string{"metadata": "read"}
			for k, v := range requested {
				returned[k] = v
			}
			if mode == "wrong-returned-level" {
				returned["organization_self_hosted_runners"] = "read"
			}
			repository := func() map[string]any {
				return map[string]any{"id": 10, "full_name": "example/private", "private": true, "fork": false, "owner": map[string]any{"id": 2}}
			}
			groupRow := func() map[string]any {
				return map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": []string{"example/private/.github/workflows/ci.yml@refs/heads/main"}, "default": false, "inherited": false}
			}
			list := func(key string, rows []map[string]any) map[string]any {
				return map[string]any{"total_count": len(rows), key: rows}
			}
			runner := func(id int64, name string, labels []string, busy bool) map[string]any {
				ls := make([]map[string]any, 0, len(labels))
				for i, l := range labels {
					kind := "custom"
					if strings.EqualFold(l, "linux") || strings.EqualFold(l, "x64") || strings.EqualFold(l, "self-hosted") {
						kind = "read-only"
					}
					ls = append(ls, map[string]any{"id": i + 1, "name": l, "type": kind})
				}
				return map[string]any{"id": id, "name": name, "status": "offline", "busy": busy, "labels": ls}
			}
			run := func() map[string]any {
				return map[string]any{"id": 30, "repository": repository(), "head_repository": repository(), "workflow_id": 20, "event": "push", "run_attempt": 2, "path": policy.Path, "head_branch": "main", "head_sha": head, "status": "in_progress", "conclusion": nil}
			}
			job := func() map[string]any {
				return map[string]any{"id": 40, "name": "Build", "run_id": 30, "run_attempt": 2, "head_sha": head, "head_branch": "main", "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": append(slices.Clone(base), marker)}
			}
			inventoryWant := []string{groupList, groupList + "?visible", repos, orgRunners, members}
			assertPhase := func(p v2CreatePhase) {
				t.Helper()
				for _, status := range []string{"queued", "in_progress", "requested", "waiting", "pending"} {
					if p.statuses[status] != 1 {
						t.Errorf("final census status %s count %d", status, p.statuses[status])
					}
				}
				for _, path := range []string{repo, repo + "/actions/workflows/20", group, repos, repo + "/git/commits/" + head, repo + "/git/trees/" + rootTree, repo + "/git/trees/" + githubTree, repo + "/git/trees/" + workflowsTree, contents} {
					n := 0
					for _, seen := range p.paths {
						if seen == path {
							n++
						}
					}
					if n != 1 {
						t.Errorf("final census path %s count %d", path, n)
					}
				}
				var bracket []string
				seenStatuses := 0
				for _, path := range p.paths {
					if path == runs {
						seenStatuses++
					}
					if path == runPath || path == jobs {
						bracket = append(bracket, path)
						if seenStatuses != 5 {
							t.Error("R/J/R before complete five-status phase")
						}
					}
				}
				if !slices.Equal(bracket, []string{runPath, jobs, runPath}) {
					t.Error("missing exact per-run bracket")
				}
			}
			tr := observationRoundTripper(func(r *http.Request) (*http.Response, error) {
				telemetryMu.Lock()
				defer telemetryMu.Unlock()
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.URL.EscapedPath() != r.URL.Path || r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Error("unexpected synthetic authority boundary")
					return nil, errors.New("synthetic transport assertion failed")
				}
				path := r.URL.Path
				q := r.URL.Query()
				status := http.StatusOK
				header := make(http.Header)
				var value any
				if path == "/app/installations/3" || path == "/app/installations/3/access_tokens" {
					if resolverCalls != 1 || r.Header.Get("Authorization") != "Bearer synthetic-jwt" {
						t.Error("unexpected resolver ordering or authority")
						return nil, errors.New("synthetic transport assertion failed")
					}
					exchanges++
					if path == "/app/installations/3" {
						if exchanges != 1 || r.Method != http.MethodGet {
							t.Error("incorrect synthetic installation observation")
							return nil, errors.New("synthetic transport assertion failed")
						}
						value = map[string]any{"id": 3, "app_id": 1, "target_id": 2, "target_type": "Organization", "suspended_at": nil, "account": map[string]any{"id": 2, "type": "Organization", "login": "example"}}
					} else {
						var request struct {
							RepositoryIDs []int64           `json:"repository_ids"`
							Permissions   map[string]string `json:"permissions"`
						}
						if exchanges != 2 || r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&request) != nil || !slices.Equal(request.RepositoryIDs, []int64{10}) || !reflect.DeepEqual(request.Permissions, requested) {
							t.Error("synthetic grant changed")
							return nil, errors.New("synthetic transport assertion failed")
						}
						if mode == "wrong-returned-level" {
							delivered = true
						}
						status = http.StatusCreated
						value = map[string]any{"token": "synthetic-jit-token", "expires_at": "2099-01-01T00:00:00Z", "repository_selection": "selected", "repositories": []map[string]any{{"id": 10}}, "permissions": returned}
					}
				} else {
					if exchanges != 2 || r.Header.Get("Authorization") != "Bearer synthetic-jit-token" {
						t.Error("provider I/O before verified synthetic credential")
						return nil, errors.New("synthetic transport assertion failed")
					}
					if _, ok := r.Context().Deadline(); !ok {
						t.Error("unbounded provider I/O")
						return nil, errors.New("synthetic transport assertion failed")
					}
					if path == postPath {
						if r.Method != http.MethodPost || posts != 0 || !slices.Equal(pre, inventoryWant) || len(phases) != 2 {
							t.Error("JIT before exact preinventory and two census phases, or duplicate")
							return nil, errors.New("synthetic transport assertion failed")
						}
						for _, p := range phases {
							assertPhase(p)
						}
						var body struct {
							Name          string   `json:"name"`
							RunnerGroupID int64    `json:"runner_group_id"`
							WorkFolder    string   `json:"work_folder"`
							Labels        []string `json:"labels"`
						}
						if json.NewDecoder(r.Body).Decode(&body) != nil || body.Name != compiled.Spec.RunnerName || body.RunnerGroupID != 50 || body.WorkFolder != "_work" || !slices.Equal(body.Labels, compiled.Spec.Labels) || requested["organization_self_hosted_runners"] != "write" {
							t.Error("wrong or unauthorized exact JIT request")
							return nil, errors.New("synthetic transport assertion failed")
						}
						posts++
						if mode == "concurrent-one-winner" {
							close(postEntered)
							telemetryMu.Unlock()
							select {
							case <-releasePost:
							case <-r.Context().Done():
								telemetryMu.Lock()
								return nil, r.Context().Err()
							}
							telemetryMu.Lock()
						}
						status = http.StatusCreated
						value = map[string]any{"runner": map[string]any{"id": 33, "name": compiled.Spec.RunnerName}, "encoded_jit_config": "synthetic-config"}
						switch mode {
						case "post-timeout":
							delivered = true
							return nil, context.DeadlineExceeded
						case "post-bad-response":
							delivered = true
							value = map[string]any{"runner": map[string]any{"id": 0, "name": compiled.Spec.RunnerName}, "encoded_jit_config": "synthetic-config"}
						case "post-redirect":
							delivered = true
							status = http.StatusFound
							header.Set("Location", "https://attacker.invalid")
						case "post-canceled":
							delivered = true
							cancel()
						}
					} else {
						if r.Method != http.MethodGet || r.Body != nil {
							t.Error("unexpected effectful call")
							return nil, errors.New("synthetic transport assertion failed")
						}
						inventory := len(phases) == 0 || posts > 0
						if path == repo && posts == 0 {
							inventory = false
							phases = append(phases, v2CreatePhase{statuses: map[string]int{}})
						}
						if inventory {
							key := path
							if q.Get("visible_to_repository") != "" {
								key += "?visible"
							}
							if q.Get("per_page") != "100" || q.Get("page") != "1" || len(q["per_page"]) != 1 || len(q["page"]) != 1 || (key == groupList+"?visible" && (len(q) != 3 || len(q["visible_to_repository"]) != 1 || !strings.EqualFold(q.Get("visible_to_repository"), policy.Repository))) || (key != groupList+"?visible" && len(q) != 2) {
								t.Error("incorrect complete inventory query")
								return nil, errors.New("synthetic transport assertion failed")
							}
							if posts == 0 {
								pre = append(pre, key)
							} else {
								post = append(post, key)
							}
							switch path {
							case groupList:
								g := groupRow()
								if mode == "pre-group" && posts == 0 {
									g["default"] = true
									delivered = true
								}
								if mode == "post-unavailable" && posts == 1 {
									status = http.StatusServiceUnavailable
									delivered = true
								}
								value = list("runner_groups", []map[string]any{g})
							case repos:
								value = list("repositories", []map[string]any{repository()})
							case orgRunners, members:
								ls := slices.Clone(base)
								name := "unrelated"
								if mode == "pre-collision" && posts == 0 {
									ls = append(ls, marker)
									delivered = true
								}
								rows := []map[string]any{runner(11, name, ls, false)}
								if posts == 1 && mode != "post-missing-runner" {
									n := compiled.Spec.RunnerName
									if mode == "post-wrong-name" {
										n = "wrong-runner"
										delivered = true
									}
									if mode == "post-busy" {
										delivered = true
									}
									rows = append(rows, runner(33, n, compiled.Spec.Labels, mode == "post-busy"))
								} else if posts == 1 {
									delivered = true
								}
								value = list("runners", rows)
							default:
								t.Errorf("unknown inventory path %s", path)
								return nil, errors.New("synthetic transport assertion failed")
							}
						} else {
							p := &phases[len(phases)-1]
							p.paths = append(p.paths, path)
							switch path {
							case repo:
								value = repository()
							case repo + "/actions/workflows/20":
								value = map[string]any{"id": 20, "path": policy.Path, "state": "active"}
							case group:
								value = groupRow()
							case repos:
								if r.URL.RawQuery != "per_page=100" {
									t.Error("incorrect selected repo query")
									return nil, errors.New("synthetic transport assertion failed")
								}
								value = list("repositories", []map[string]any{repository()})
							case runs:
								k := q.Get("status")
								if !slices.Contains([]string{"queued", "in_progress", "requested", "waiting", "pending"}, k) || len(q) != 3 || len(q["status"]) != 1 || q.Get("per_page") != "20" || len(q["per_page"]) != 1 || q.Get("page") != "1" || len(q["page"]) != 1 {
									t.Error("incorrect repository-wide status query")
									return nil, errors.New("synthetic transport assertion failed")
								}
								p.statuses[k]++
								rows := []map[string]any{}
								if k == "in_progress" {
									x := run()
									if mode == "late-foreign" && len(phases) == 2 {
										assertPhase(phases[0])
										x["workflow_id"] = 21
										delivered = true
									}
									rows = append(rows, x)
									if mode == "late-distinct-foreign" && len(phases) == 2 {
										assertPhase(phases[0])
										foreign := run()
										foreign["id"], foreign["workflow_id"], foreign["path"] = 31, 21, ".github/workflows/other.yml"
										rows = append(rows, foreign)
										delivered = true
									}
								}
								value = list("workflow_runs", rows)
							case runPath:
								value = run()
							case jobs:
								if r.URL.RawQuery != "per_page=100" {
									t.Error("incorrect exact attempt jobs query")
									return nil, errors.New("synthetic transport assertion failed")
								}
								x := job()
								if mode == "late-assigned" && len(phases) == 2 {
									assertPhase(phases[0])
									x["runner_id"], x["runner_group_id"], x["runner_name"], x["runner_group_name"] = 99, 50, "assigned", "approved"
									delivered = true
								}
								if mode == "generic-sibling" {
									x["labels"] = []string{"self-hosted", "linux", "X64"}
									delivered = true
								}
								rows := []map[string]any{x}
								if mode == "generic-competitor" {
									competitor := job()
									competitor["id"], competitor["name"], competitor["labels"] = 41, "Generic", []string{"self-hosted", "linux", "X64"}
									rows = append(rows, competitor)
									delivered = true
								}
								value = list("jobs", rows)
							case repo + "/git/commits/" + head:
								value = map[string]any{"sha": head, "tree": map[string]any{"sha": rootTree}}
							case repo + "/git/trees/" + rootTree, repo + "/git/trees/" + githubTree, repo + "/git/trees/" + workflowsTree:
								id := strings.TrimPrefix(path, repo+"/git/trees/")
								name, typ, modeString, child := ".github", "tree", "040000", githubTree
								if id == githubTree {
									name, child = "workflows", workflowsTree
								} else if id == workflowsTree {
									name, typ, modeString, child = "ci.yml", "blob", "100644", blob
									if mode == "wrong-source" {
										modeString = "120000"
										delivered = true
									}
								}
								if r.URL.RawQuery != "" {
									t.Error("tree read must not recurse")
									return nil, errors.New("synthetic transport assertion failed")
								}
								value = map[string]any{"sha": id, "truncated": false, "tree": []map[string]any{{"path": name, "type": typ, "mode": modeString, "sha": child}}}
							case contents:
								if r.URL.RawQuery != "ref="+head {
									t.Error("incorrect immutable content ref")
									return nil, errors.New("synthetic transport assertion failed")
								}
								value = map[string]any{"name": "ci.yml", "path": policy.Path, "type": "file", "sha": blob, "size": len(source), "encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte(source))}
							default:
								t.Errorf("unknown final census path %s", path)
								return nil, errors.New("synthetic transport assertion failed")
							}
						}
					}
				}
				data, err := json.Marshal(value)
				if err != nil {
					t.Error(err)
					return nil, errors.New("synthetic transport assertion failed")
				}
				return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(string(data))), ContentLength: int64(len(data))}, nil
			})
			resolve, err := NewApprovedInstallationResolver(binding, "example", []int64{10}, requested, func(context.Context) (string, error) { return "synthetic-jwt", nil }, tr)
			if err != nil {
				t.Fatal("existing synthetic resolver setup", err)
			}
			countedResolve := func(ctx context.Context, exact InstallationBinding) (InstallationCredential, error) {
				telemetryMu.Lock()
				resolverCalls++
				count := resolverCalls
				telemetryMu.Unlock()
				if exact != binding || count != 1 {
					t.Error("resolver scope or invocation mismatch")
					return InstallationCredential{}, ErrApprovedCreateRefused
				}
				return resolve(ctx, exact)
			}
			if mode == "read-only-inventory-control" {
				credential, err := countedResolve(ctx, binding)
				if err != nil || credential.scope == nil || !credential.scope.runnersRead {
					t.Fatal("actual existing read grant projection refused")
				}
				reader, err := bindManagedJobLeafV2Inventory(ctx, raw, policy, credential, tr)
				if err != nil || reader == nil || resolverCalls != 1 || exchanges != 2 || !slices.Equal(pre, inventoryWant) || posts != 0 || len(phases) != 0 || len(post) != 0 {
					t.Error("actual read-only GET inventory control failed")
				}
				return
			}
			constructorRaw := slices.Clone(raw)
			constructorPolicy := policy
			constructorPolicy.BaseLabels = slices.Clone(policy.BaseLabels)
			constructorPolicy.Slots = map[string]string{"build": "Build"}
			call := newV2CreateFixture(constructorRaw, constructorPolicy, witness, countedResolve, tr)
			if mode == "immutable-constructor" {
				for i := range constructorRaw {
					constructorRaw[i] = 'x'
				}
				constructorPolicy.BaseLabels[0] = "not-self-hosted"
				constructorPolicy.Slots["build"] = "Different"
				constructorPolicy.Slots["foreign"] = "Foreign"
			}
			var got ApprovedCreateResult
			if mode == "concurrent-one-winner" {
				type result struct {
					value ApprovedCreateResult
					err   error
				}
				work, stop := context.WithTimeout(ctx, 5*time.Second)
				var releaseOnce sync.Once
				release := func() { releaseOnce.Do(func() { close(releasePost) }) }
				defer func() { release(); stop() }()
				first, second := make(chan result, 1), make(chan result, 1)
				var pendingFirst, pendingSecond <-chan result
				invoke := func(ch chan<- result) {
					out := result{err: ErrApprovedCreateRefused}
					defer func() { ch <- out }()
					out.value, out.err = call(work, attempt)
				}
				var failures []string
				pendingFirst = first
				go invoke(first)
				select {
				case <-postEntered:
					pendingSecond = second
					go invoke(second)
					select {
					case r := <-pendingSecond:
						pendingSecond = nil
						if !errors.Is(r.err, ErrApprovedCreateRefused) || r.value != (ApprovedCreateResult{}) {
							failures = append(failures, "competing same-live call returned authority")
						}
					case <-work.Done():
						failures = append(failures, "competing call did not refuse while actual POST held")
					}
				case <-pendingFirst:
					pendingFirst = nil
					failures = append(failures, "prospective first call did not reach actual POST")
				case <-work.Done():
					failures = append(failures, "first call did not reach actual POST")
				}
				release()
				if len(failures) == 0 {
					select {
					case r := <-pendingFirst:
						pendingFirst = nil
						got, err = r.value, r.err
					case <-work.Done():
						failures = append(failures, "first call did not return before deadline")
					}
				}
				// Every path releases once, cancels, and attempts to join
				// every started result not already consumed. A timeout is
				// explicit noncooperative failure, not a joined assertion.
				stop()
				join := time.NewTimer(2 * time.Second)
				defer join.Stop()
				for pendingFirst != nil || pendingSecond != nil {
					select {
					case <-pendingFirst:
						pendingFirst = nil
					case <-pendingSecond:
						pendingSecond = nil
					case <-join.C:
						// Collect any result that arrived concurrently with
						// the deadline before reporting remaining ownership.
						if pendingFirst != nil {
							select {
							case <-pendingFirst:
								pendingFirst = nil
							default:
							}
						}
						if pendingSecond != nil {
							select {
							case <-pendingSecond:
								pendingSecond = nil
							default:
							}
						}
						if pendingFirst != nil || pendingSecond != nil {
							failures = append(failures, fmt.Sprintf("hard timeout joining owned calls: first_pending=%t second_pending=%t", pendingFirst != nil, pendingSecond != nil))
						}
						pendingFirst, pendingSecond = nil, nil
					}
				}
				if len(failures) != 0 {
					t.Fatal(strings.Join(failures, "; "))
				}
			} else {
				got, err = call(ctx, attempt)
			}
			// All prospective reaching-fault rows must show actual transport
			// delivery, never mere arbitrary stub refusal.
			switch {
			case mode == "exact" || mode == "concurrent-one-winner" || mode == "immutable-constructor":
				if err != nil || got.RunnerID != 33 || got.RunnerName != compiled.Spec.RunnerName || got.EncodedJITConfig != "synthetic-config" || resolverCalls != 1 || exchanges != 2 || posts != 1 || !slices.Equal(pre, inventoryWant) || !slices.Equal(post, inventoryWant) || len(phases) != 2 {
					t.Error("exact V2 JIT facade not proven")
				}
			case strings.HasPrefix(mode, "post-"):
				if !errors.Is(err, ErrApprovedCreateUnknown) || got.EncodedJITConfig != "" || posts != 1 || !delivered || resolverCalls != 1 {
					t.Error("post-effect unknown or delivered fault not proven")
				}
				switch mode {
				case "post-missing-runner", "post-wrong-name", "post-busy":
					if !slices.Equal(post, inventoryWant) {
						t.Error("semantic post fault must be present in both complete lists")
					}
				case "post-unavailable":
					if !slices.Equal(post, inventoryWant[:1]) {
						t.Error("post fault was not exact first read")
					}
				default:
					if len(post) != 0 {
						t.Error("unexpected post-read without trustworthy response")
					}
				}
			case strings.HasPrefix(mode, "pre-") && mode != "pre-canceled", mode == "late-foreign", mode == "late-distinct-foreign", mode == "late-assigned", mode == "wrong-source", mode == "generic-sibling", mode == "generic-competitor":
				if !errors.Is(err, ErrApprovedCreateRefused) || got != (ApprovedCreateResult{}) || posts != 0 || !delivered || resolverCalls != 1 {
					t.Error("pre-effect refusal and delivered fault not proven")
				}
				if mode == "pre-group" && !slices.Equal(pre, inventoryWant[:1]) {
					t.Error("wrong group fault was not first exact inventory read")
				}
				if mode == "pre-collision" && !slices.Equal(pre, inventoryWant) {
					t.Error("collision not proven in complete inventory")
				}
				if mode == "late-foreign" || mode == "late-distinct-foreign" || mode == "late-assigned" {
					if len(phases) != 2 {
						t.Error("late fault was not delivered in second phase")
					}
				}
			case mode == "read-only" || mode == "omitted-write" || mode == "wrong-returned-level":
				if !errors.Is(err, ErrApprovedCreateRefused) || got != (ApprovedCreateResult{}) || posts != 0 || resolverCalls != 1 || exchanges != 2 || (mode == "wrong-returned-level" && !delivered) {
					t.Error("actual verified permission refusal not proven")
				}
			default:
				if !errors.Is(err, ErrApprovedCreateRefused) || got != (ApprovedCreateResult{}) || resolverCalls != 0 || exchanges != 0 || posts != 0 || len(pre)+len(post)+len(phases) != 0 {
					t.Error("structural witness refusal after activity")
				}
			}
			activity := func() []int {
				counts := []int{resolverCalls, exchanges, posts, len(pre), len(post), len(phases)}
				for _, p := range phases {
					counts = append(counts, len(p.paths))
				}
				return counts
			}
			before := activity()
			other, repeatErr := call(t.Context(), witness)
			if !errors.Is(repeatErr, ErrApprovedCreateRefused) || other != (ApprovedCreateResult{}) || !slices.Equal(before, activity()) {
				t.Error("same-live attempt replayed")
			}
		})
	}
}
