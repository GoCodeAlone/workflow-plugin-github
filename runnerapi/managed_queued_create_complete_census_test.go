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
	testManagedCompatibleCreateProfile(t, mode, guard, managedQueuedCreateLinux, create)
}

func testManagedCompatibleCreateProfile(t *testing.T, mode string, guard bool, profile managedQueuedCreateProfile, create censusCreateCall) {
	t.Helper()
	fixture := managedAttachFixture()
	compile := CompileManagedQueuedWorkflowInput
	constructor := NewManagedQueuedCreate
	switch profile {
	case managedQueuedCreateLinux:
	case managedQueuedCreateOwnerTrustedDarwin:
		fixture = ownerTrustedDarwinFixture()
		compile = CompileOwnerTrustedDarwinQueuedWorkflowInput
		constructor = NewOwnerTrustedDarwinQueuedCreate
	case managedQueuedCreateOwnerTrustedWindows:
		fixture = ownerTrustedWindowsFixture()
		compile = CompileOwnerTrustedWindowsQueuedWorkflowInput
		constructor = NewOwnerTrustedWindowsQueuedCreate
	default:
		t.Fatal("unknown profile")
	}
	raw, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := compile(raw)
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
		event := "push"
		if sibling && mode == "late-native-dispatch" {
			event = "workflow_dispatch"
		}
		return map[string]any{"id": id, "repository": repository, "head_repository": repository, "workflow_id": workflow, "event": event, "run_attempt": 2, "path": path, "head_branch": "main", "head_sha": strings.Repeat("a", 40), "status": "in_progress", "conclusion": nil}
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
			if create != nil && pointReads != 1 {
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
				if !sibling && mode != "late-selected-missing" || sibling && (mode == "late-subset" || mode == "late-name" || mode == "late-exact" || mode == "late-selected-missing" || mode == "late-partial" || mode == "late-native-dispatch") {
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
	c, err := constructor(binding, raw, policy, resolve, transport)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if create == nil {
		census, err := c.CensusCompatible(ctx)
		if err != nil || census.Disposition != ManagedCompatibleSelected || census.CompatibleCount != 1 ||
			census.RequestDigest != compiled.RequestDigest || census.PolicyDigest != c.policyDigest ||
			posts != 0 || resolveCalls != 1 || listReads["private"] != 5 || listReads["zother"] != 5 {
			t.Fatalf("native read-only complete census failed: %+v %v", census, err)
		}
		return
	}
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

func TestOwnerTrustedDarwinCreateRequiresFreshCompleteCensus(t *testing.T) {
	for _, mode := range []string{"selected", "late-subset", "late-name", "late-exact", "late-selected-missing", "late-partial", "late-group-drift", "late-native-dispatch", "lost-reply"} {
		t.Run(mode, func(t *testing.T) {
			// Native cannot opt out by choosing the legacy method.
			testManagedCompatibleCreateProfile(t, mode, true, managedQueuedCreateOwnerTrustedDarwin, (*ManagedQueuedCreate).Create)
		})
	}
}

func TestOwnerTrustedDarwinConstructorPolicyBoundary(t *testing.T) {
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "ref"}
	resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
		t.Fatal("constructor or refused operation requested installation credential")
		return InstallationCredential{}, ErrApprovedCreateRefused
	}
	transport := managedCreateTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("constructor or refused operation reached transport")
		return nil, ErrApprovedCreateRefused
	})
	policy := func() ManagedRunnerGroupPolicy {
		return ManagedRunnerGroupPolicy{Organization: "Example", GroupID: 50, GroupName: "approved", Repositories: []ManagedRunnerRepository{
			{Repository: "Example/Private", RepositoryID: 10, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 20, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main"}}},
			{Repository: "Example/Zother", RepositoryID: 11, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 21, Path: ".github/workflows/check.yml", Ref: "refs/heads/main"}}},
		}}
	}
	raw, _ := json.Marshal(ownerTrustedDarwinFixture())
	legacyRaw, _ := json.Marshal(managedAttachFixture())
	native, err := NewOwnerTrustedDarwinQueuedCreate(binding, raw, policy(), resolve, transport)
	if err != nil || native == nil {
		t.Fatalf("matched native policy refused: %v", err)
	}
	legacy, err := NewManagedQueuedCreate(binding, legacyRaw, policy(), resolve, transport)
	if err != nil || legacy == nil || legacy.policyDigest == native.policyDigest {
		t.Fatal("native group authorization aliased protected legacy digest")
	}
	if c, err := NewManagedQueuedCreate(binding, raw, policy(), resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
		t.Fatal("legacy constructor accepted native input")
	}
	if c, err := NewOwnerTrustedDarwinQueuedCreate(binding, legacyRaw, policy(), resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
		t.Fatal("native constructor accepted legacy input")
	}
	other := policy()
	other.Repositories[1].Workflows[0].Ref = "refs/heads/feature"
	if c, err := NewOwnerTrustedDarwinQueuedCreate(binding, raw, other, resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
		t.Fatal("native constructor accepted a group with another branch")
	}
	if c, err := NewManagedQueuedCreate(binding, legacyRaw, other, resolve, transport); c == nil || err != nil {
		t.Fatal("legacy branch-compatible policy unexpectedly narrowed")
	}
	for _, event := range []string{"workflow_dispatch", "pull_request", "pull_request_target"} {
		fixture := ownerTrustedDarwinFixture()
		fixture["event"] = event
		changed, _ := json.Marshal(fixture)
		if c, err := NewOwnerTrustedDarwinQueuedCreate(binding, changed, policy(), resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
			t.Fatal("native non-push request accepted")
		}
	}
}

func TestOwnerTrustedWindowsCreateRequiresFreshCompleteCensus(t *testing.T) {
	for _, mode := range []string{"selected", "late-subset", "late-name", "late-exact", "late-selected-missing", "late-partial", "late-group-drift", "late-native-dispatch", "lost-reply"} {
		t.Run(mode, func(t *testing.T) {
			testManagedCompatibleCreateProfile(t, mode, true, managedQueuedCreateOwnerTrustedWindows, (*ManagedQueuedCreate).Create)
		})
	}
}

func TestOwnerTrustedNativeCensusReadOnly(t *testing.T) {
	for _, profile := range []managedQueuedCreateProfile{managedQueuedCreateOwnerTrustedDarwin, managedQueuedCreateOwnerTrustedWindows} {
		testManagedCompatibleCreateProfile(t, "selected", true, profile, nil)
	}
}

func TestOwnerTrustedWindowsConstructorPolicyBoundary(t *testing.T) {
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "ref"}
	resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
		t.Fatal("constructor or refused operation requested installation credential")
		return InstallationCredential{}, ErrApprovedCreateRefused
	}
	transport := managedCreateTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("constructor or refused operation reached transport")
		return nil, ErrApprovedCreateRefused
	})
	policy := func() ManagedRunnerGroupPolicy {
		return ManagedRunnerGroupPolicy{Organization: "Example", GroupID: 50, GroupName: "approved", Repositories: []ManagedRunnerRepository{
			{Repository: "Example/Private", RepositoryID: 10, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 20, Path: ".github/workflows/ci.yml", Ref: "refs/heads/main"}}},
			{Repository: "Example/Zother", RepositoryID: 11, Workflows: []ManagedRunnerWorkflow{{WorkflowID: 21, Path: ".github/workflows/check.yml", Ref: "refs/heads/main"}}},
		}}
	}
	windowsRaw, _ := json.Marshal(ownerTrustedWindowsFixture())
	darwinRaw, _ := json.Marshal(ownerTrustedDarwinFixture())
	linuxRaw, _ := json.Marshal(managedAttachFixture())
	windows, err := NewOwnerTrustedWindowsQueuedCreate(binding, windowsRaw, policy(), resolve, transport)
	if err != nil || windows == nil {
		t.Fatal("matched Windows policy refused")
	}
	darwin, err := NewOwnerTrustedDarwinQueuedCreate(binding, darwinRaw, policy(), resolve, transport)
	if err != nil || darwin == nil || darwin.policyDigest == windows.policyDigest {
		t.Fatal("Windows and Darwin native policy digests aliased")
	}
	linux, err := NewManagedQueuedCreate(binding, linuxRaw, policy(), resolve, transport)
	if err != nil || linux == nil || linux.policyDigest == windows.policyDigest {
		t.Fatal("Windows native and protected Linux policy digests aliased")
	}
	for _, item := range [][]byte{darwinRaw, linuxRaw} {
		if c, err := NewOwnerTrustedWindowsQueuedCreate(binding, item, policy(), resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
			t.Fatal("Windows native constructor accepted a foreign profile")
		}
	}
	for _, constructor := range []func(InstallationBinding, []byte, ManagedRunnerGroupPolicy, InstallationCredentialResolver, http.RoundTripper) (*ManagedQueuedCreate, error){NewOwnerTrustedDarwinQueuedCreate, NewManagedQueuedCreate} {
		if c, err := constructor(binding, windowsRaw, policy(), resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
			t.Fatal("another profile accepted Windows native request")
		}
	}
	other := policy()
	other.Repositories[1].Workflows[0].Ref = "refs/heads/feature"
	if c, err := NewOwnerTrustedWindowsQueuedCreate(binding, windowsRaw, other, resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
		t.Fatal("Windows native accepted a group with another branch")
	}
	for _, event := range []string{"workflow_dispatch", "pull_request", "pull_request_target"} {
		fixture := ownerTrustedWindowsFixture()
		fixture["event"] = event
		changed, _ := json.Marshal(fixture)
		if c, err := NewOwnerTrustedWindowsQueuedCreate(binding, changed, policy(), resolve, transport); c != nil || !errors.Is(err, ErrApprovedCreateRefused) {
			t.Fatal("Windows native non-push request accepted")
		}
	}
}
