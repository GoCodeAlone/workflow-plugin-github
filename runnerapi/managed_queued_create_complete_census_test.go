package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type censusCreateCall func(*ManagedQueuedCreate, context.Context) (ApprovedCreateResult, error)

// The old API's behavior is a deliberate compatibility control, not proof
// that a runner assigned the exact selected job or that the sibling is absent.
func TestManagedCompatibleCreateLegacyControl(t *testing.T) {
	testManagedCompatibleCreate(t, "late-subset", false, (*ManagedQueuedCreate).Create)
}

func testManagedCompatibleCreate(t *testing.T, mode string, guard bool, create censusCreateCall) {
	t.Helper()
	raw, err := json.Marshal(managedAttachFixture())
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := CompileManagedQueuedWorkflowInput(raw)
	if err != nil {
		t.Fatal(err)
	}
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "ref"}
	policy := ManagedRunnerGroupPolicy{Organization: "Example", GroupID: 50, GroupName: "approved", Repositories: []ManagedRunnerRepository{
		{Repository: "Example/Private", RepositoryID: 10, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 20, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main"}}},
		{Repository: "Example/Zother", RepositoryID: 11, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 21, Path: ".github/workflows/check.yml", Ref: "refs/heads/main"}}},
	}}
	resolveCalls, posts, groupReads, pointReads := 0, 0, 0, 0
	listReads := map[string]int{}
	censusStarted := false
	resolve := func(_ context.Context, got InstallationBinding) (InstallationCredential, error) {
		resolveCalls++
		if got != binding {
			t.Fatal("wrong installation binding")
		}
		// A second resolver invocation would return another token, and the
		// exact transport guard would reject it. No credential refresh may
		// enter the guarded create between preflight, census and JIT.
		c, err := NewInstallationCredential(binding, "Example", fmt.Sprintf("synthetic-%d", resolveCalls), time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		c.scope = &installationCredentialScope{repositoryIDs: []int64{10, 11}, actionsRead: true}
		return c, nil
	}
	repo := func(id int64, name string) map[string]any {
		return map[string]any{"id": id, "full_name": name, "private": true, "fork": false, "owner": map[string]any{"id": binding.AccountID}}
	}
	workflows := []string{"Example/Private/.github/workflows/ci.yml@refs/heads/main", "Example/Zother/.github/workflows/check.yml@refs/heads/main"}
	run := func(sibling bool) map[string]any {
		repository, id, workflow, path := repo(10, "Example/Private"), 30, 20, ".github/workflows/ci.yml"
		if sibling {
			repository, id, workflow, path = repo(11, "Example/Zother"), 31, 21, ".github/workflows/check.yml"
		}
		return map[string]any{"id": id, "repository": repository, "head_repository": repository, "workflow_id": workflow, "event": "push", "run_attempt": 2, "path": path, "head_branch": "main", "head_sha": strings.Repeat("a", 40), "status": "in_progress", "conclusion": nil}
	}
	job := func(sibling bool, labels []string) map[string]any {
		id, runID := 40, 30
		if sibling {
			id, runID = 41, 31
		}
		return map[string]any{"id": id, "run_id": runID, "run_attempt": 2, "head_sha": strings.Repeat("a", 40), "head_branch": "main", "status": "queued", "conclusion": nil, "labels": labels, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil}
	}
	reply := func(value any, status int) *http.Response {
		contents, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(contents)))}
	}
	transport := managedCreateTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer synthetic-1" {
			t.Fatal("unverified origin or refreshed credential")
		}
		path := strings.ToLower(r.URL.Path)
		if r.Method == http.MethodPost {
			posts++
			if path != "/orgs/example/actions/runners/generate-jitconfig" || r.Body == nil {
				t.Fatal("unexpected external mutation")
			}
			var request struct {
				Name    string   `json:"name"`
				GroupID int64    `json:"runner_group_id"`
				Labels  []string `json:"labels"`
			}
			if json.NewDecoder(r.Body).Decode(&request) != nil || request.Name != compiled.Spec.RunnerName || request.GroupID != 50 || !exactRunnerObservationLabels(compiled.Spec.Labels, request.Labels) {
				t.Fatal("wrong JIT identity")
			}
			if guard && (mode != "selected" && mode != "lost-reply" || listReads["private"] != 5 || listReads["zother"] != 5 || groupReads < 4) {
				t.Error("JIT reached without exact fresh whole-group Selected")
			}
			if mode == "lost-reply" {
				return nil, io.ErrUnexpectedEOF
			}
			return reply(map[string]any{"runner": map[string]any{"id": 999, "name": compiled.Spec.RunnerName}, "encoded_jit_config": "synthetic"}, http.StatusCreated), nil
		}
		if r.Method != http.MethodGet || r.Body != nil {
			t.Fatal("unexpected provider method")
		}
		switch path {
		case "/orgs/example/actions/runner-groups/50":
			groupReads++
			allowed := workflows
			if mode == "late-group-drift" && censusStarted && listReads["zother"] == 5 {
				allowed = append(append([]string(nil), workflows...), "Example/Private/.github/workflows/foreign.yml@refs/heads/main")
			}
			return reply(map[string]any{"id": 50, "name": "approved", "visibility": "selected", "allows_public_repositories": false, "restricted_to_workflows": true, "selected_workflows": allowed}, http.StatusOK), nil
		case "/orgs/example/actions/runner-groups/50/repositories":
			return reply(map[string]any{"total_count": 2, "repositories": []any{repo(10, "Example/Private"), repo(11, "Example/Zother")}}, http.StatusOK), nil
		case "/orgs/example/actions/permissions", "/orgs/example/actions/permissions/self-hosted-runners":
			return reply(map[string]any{"enabled_repositories": "all"}, http.StatusOK), nil
		case "/repos/example/private/actions/permissions":
			return reply(map[string]any{"enabled": true}, http.StatusOK), nil
		case "/repos/example/private/actions/workflows/20":
			return reply(map[string]any{"id": 20, "path": ".github/workflows/ci.yml", "state": "active"}, http.StatusOK), nil
		case "/repos/example/zother/actions/workflows/21":
			return reply(map[string]any{"id": 21, "path": ".github/workflows/check.yml", "state": "active"}, http.StatusOK), nil
		case "/repos/example/private/git/ref/heads/main":
			return reply(map[string]any{"ref": "refs/heads/main", "object": map[string]any{"type": "commit", "sha": strings.Repeat("a", 40)}}, http.StatusOK), nil
		case "/orgs/example/actions/runner-groups":
			return reply(map[string]any{"runner_groups": []any{map[string]any{"id": 50, "name": "approved", "restricted_to_workflows": true, "selected_workflows": workflows}}}, http.StatusOK), nil
		case "/orgs/example/actions/runners":
			return reply(map[string]any{"total_count": 0, "runners": []any{}}, http.StatusOK), nil
		case "/repos/example/private/actions/workflows/20/runs", "/repos/example/zother/actions/workflows/21/runs":
			if pointReads != 1 {
				t.Fatal("census ran before exact point preflight")
			}
			censusStarted = true
			sibling := strings.Contains(path, "/zother/")
			name := "private"
			if sibling {
				name = "zother"
			}
			listReads[name]++
			q := r.URL.Query()
			if len(q) != 2 || q.Get("per_page") != "20" {
				t.Fatal("census was narrowed to a desired branch or event")
			}
			rows := []any{}
			if q.Get("status") == "in_progress" {
				if !sibling && mode != "late-selected-missing" || sibling && (mode == "late-subset" || mode == "late-name" || mode == "late-exact" || mode == "late-selected-missing" || mode == "late-partial") {
					rows = append(rows, run(sibling))
				}
			}
			return reply(map[string]any{"total_count": len(rows), "workflow_runs": rows}, http.StatusOK), nil
		case "/repos/example/private/actions/runs/30", "/repos/example/zother/actions/runs/31":
			return reply(run(strings.Contains(path, "/zother/")), http.StatusOK), nil
		case "/repos/example/private/actions/runs/30/attempts/2/jobs":
			if !censusStarted {
				pointReads++
			}
			return reply(map[string]any{"total_count": 1, "jobs": []any{job(false, compiled.Target.Labels)}}, http.StatusOK), nil
		case "/repos/example/zother/actions/runs/31/attempts/2/jobs":
			if !censusStarted {
				t.Fatal("sibling was queried before fresh census")
			}
			labels := compiled.Target.Labels
			switch mode {
			case "late-subset", "late-selected-missing", "late-partial":
				labels = []string{"self-hosted"}
			case "late-name":
				labels = []string{compiled.Spec.RunnerName}
			}
			total := 1
			if mode == "late-partial" {
				total++
			}
			return reply(map[string]any{"total_count": total, "jobs": []any{job(true, labels)}}, http.StatusOK), nil
		default:
			t.Fatalf("unexpected provider read %s", path)
			return nil, errors.New("unexpected read")
		}
	})
	c, err := NewManagedQueuedCreate(binding, raw, policy, resolve, transport)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := create(c, ctx)
	if pointReads != 1 || resolveCalls != 1 {
		t.Fatalf("did not exercise exact point preflight once and same credential: point=%d resolve=%d", pointReads, resolveCalls)
	}
	switch {
	case !guard || mode == "selected":
		if err != nil || posts != 1 || result.RunnerID != 999 || result.EncodedJITConfig == "" {
			t.Fatalf("valid selected mutation failed: posts=%d err=%v", posts, err)
		}
	case mode == "lost-reply":
		if !errors.Is(err, ErrApprovedCreateUnknown) || posts != 1 || result.EncodedJITConfig != "" {
			t.Fatalf("unknown mutation outcome lost: posts=%d err=%v", posts, err)
		}
	default:
		if !errors.Is(err, ErrApprovedCreateRefused) || posts != 0 || result != (ApprovedCreateResult{}) {
			t.Fatalf("nonunique or uncertain group reached JIT: posts=%d err=%v", posts, err)
		}
	}
	if guard && (listReads["private"] != 5 || listReads["zother"] != 5) {
		t.Fatalf("guard never reached every workflow census: %v", listReads)
	}
	if !guard && len(listReads) != 0 {
		t.Fatal("legacy API behavior changed")
	}
	if _, err := c.Create(ctx); !errors.Is(err, ErrApprovedCreateRefused) {
		t.Fatal("spent facade reopened through legacy API")
	}
	if posts > 1 || resolveCalls != 1 {
		t.Fatal("one-use facade retried")
	}
}

// The new method is prospectively exercised only after it exists; legacy
// characterization above is independently valid on the previous release.
func TestManagedCompatibleCreateFreshCensus(t *testing.T) {
	for _, mode := range []string{"selected", "late-subset", "late-name", "late-exact", "late-selected-missing", "late-partial", "late-group-drift", "lost-reply"} {
		t.Run(mode, func(t *testing.T) {
			testManagedCompatibleCreate(t, mode, true, func(c *ManagedQueuedCreate, ctx context.Context) (ApprovedCreateResult, error) {
				result, err := c.CreateWithCompatibleCensus(ctx)
				if _, repeatErr := c.CreateWithCompatibleCensus(ctx); !errors.Is(repeatErr, ErrApprovedCreateRefused) {
					t.Fatal("spent guarded facade reopened")
				}
				return result, err
			})
		})
	}
}
