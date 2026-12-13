package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestApprovedDispatchDirectModulePresenceNoCalls(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, method := range []string{"org_jit_config", "dispatch_workflow"} {
		for _, key := range []string{"expected_head_sha", "expected_run_attempt", "expected_runner_group_id", "expected_repository_id", "workflow_run_id", "workflow_job_id"} {
			for valueIndex, value := range []any{nil, "", 0, "malformed", []any{1}, map[string]any{"bad": 1}} {
				t.Run(fmt.Sprintf("%s/%s/%d", method, key, valueIndex), func(t *testing.T) {
					m, client, args := approvedDirectModuleFixture(t, method)
					args[key] = value
					if _, err := m.InvokeMethod(method, args); err == nil {
						t.Fatal("present attachment argument accepted")
					}
					assertApprovedDirectNoCalls(t, client)
				})
			}
		}
		for _, alias := range []string{"Expected_Head_SHA", "WORKFLOW_RUN_ID", "expected_run_atteMpt", "Dispatch_Contract", "diſpatch_contract", "APPROVED_DISPATCH_HEAD_SHA"} {
			t.Run(method+"/alias/"+alias, func(t *testing.T) {
				m, client, args := approvedDirectModuleFixture(t, method)
				args[alias] = nil
				if _, err := m.InvokeMethod(method, args); err == nil {
					t.Fatal("alias accepted")
				}
				assertApprovedDirectNoCalls(t, client)
			})
		}
		t.Run(method+"/exact", func(t *testing.T) {
			m, client, args := approvedDirectModuleFixture(t, method)
			if _, err := m.InvokeMethod(method, args); err != nil {
				t.Fatal(err)
			}
			if method == "org_jit_config" {
				if client.jitRequest.RunnerName == "" || client.seen.ApprovedDispatchHeadSHA != sha || client.approvedCalls != 0 || client.dispatchedRepository != "" {
					t.Fatal("exact JIT tuple lost")
				}
			} else if client.approvedCalls != 1 || client.dispatchedRepository != "" || client.preflightOrganization != "" {
				t.Fatal("protected dispatch took legacy path")
			}
		})
		t.Run(method+"/legacy", func(t *testing.T) {
			m, client, args := approvedDirectModuleFixture(t, method)
			delete(args, "dispatch_contract")
			delete(args, "approved_dispatch_head_sha")
			if _, err := m.InvokeMethod(method, args); err != nil {
				t.Fatal(err)
			}
			if client.approvedCalls != 0 {
				t.Fatal("legacy took protected dispatch path")
			}
			if method == "org_jit_config" && client.jitRequest.RunnerName == "" {
				t.Fatal("legacy JIT did not run")
			}
			if method == "dispatch_workflow" && client.dispatchedRepository == "" {
				t.Fatal("legacy dispatch did not run")
			}
		})
	}
	// Genuine attachment input still reaches the existing preflight contract;
	// this recording client is not a claim of live attachment authorization.
	m, client, args := approvedDirectModuleFixture(t, "org_jit_config")
	delete(args, "dispatch_contract")
	delete(args, "approved_dispatch_head_sha")
	args["expected_head_sha"] = sha
	args["expected_runner_group_id"] = int64(5)
	args["expected_repository_id"] = int64(9)
	if _, err := m.InvokeMethod("org_jit_config", args); err != nil || client.seen.ExpectedHeadSHA != sha || client.seen.ExpectedRunnerGroupID != 5 || client.seen.ExpectedRepositoryID != 9 || client.seen.DispatchContract != "" {
		t.Fatalf("attachment forwarding changed: %v", err)
	}
}

func approvedDirectModuleFixture(t *testing.T, method string) (*githubRunnerProviderModule, *approvedModuleClient, map[string]any) {
	t.Helper()
	sha := strings.Repeat("a", 40)
	client := &approvedModuleClient{fakeRunnerClient: &fakeRunnerClient{preflight: GitHubRunnerProviderPreflight{Organization: "GoCodeAlone", RunnerGroup: "ephemeral", RunnerGroupID: 5, Ref: "refs/heads/main", ResolvedRefSHA: sha, ActionsEnabled: true, SelfHostedAllowed: true}}}
	m, err := newGitHubRunnerProviderModule("provider", map[string]any{"token": "synthetic-github", "provider_token": "synthetic-provider", "organizations": []any{"GoCodeAlone"}, "repositories": []any{"GoCodeAlone/workflow-compute"}, "runner_groups": []any{"ephemeral"}}, client)
	if err != nil {
		t.Fatal(err)
	}
	stopApprovedFixture(t, m)
	args := map[string]any{"provider_token": "synthetic-provider", "organization": "GoCodeAlone", "repository": "GoCodeAlone/workflow-compute", "workflow": "dogfood.yml", "ref": "refs/heads/main", "runner_name": "wfc-stg-ghp-linux-worker-task", "runner_group": "ephemeral", "labels": []string{"self-hosted", "linux", "wfc-stg-ghp-linux-worker-task", "wfc-ghp-stg", "wfc-ghp-ephemeral"}, "dispatch_contract": ApprovedDispatchContractV1, "approved_dispatch_head_sha": sha}
	if method == "dispatch_workflow" {
		args["expected_head_sha"] = sha
		args["expected_workflow_path"] = ".github/workflows/dogfood.yml"
	}
	return m, client, args
}

func assertApprovedDirectNoCalls(t *testing.T, client *approvedModuleClient) {
	t.Helper()
	if client.preflightOrganization != "" || client.jitRequest.RunnerName != "" || client.dispatchedRepository != "" || client.approvedCalls != 0 {
		t.Fatal("refused map reached preflight/JIT/dispatch")
	}
}

func stopApprovedFixture(t *testing.T, m *githubRunnerProviderModule) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := m.Stop(ctx); err != nil {
			t.Errorf("stop owned fixture: %v", err)
		}
	})
}

type approvedModuleClient struct {
	*fakeRunnerClient
	seen          GitHubRunnerProviderPreflightRequest
	approvedCalls int
}

func (c *approvedModuleClient) PreflightOrg(ctx context.Context, r GitHubRunnerProviderPreflightRequest, token string) (GitHubRunnerProviderPreflight, error) {
	c.seen = r
	return c.fakeRunnerClient.PreflightOrg(ctx, r, token)
}
func (c *approvedModuleClient) DispatchApprovedWorkflow(_ context.Context, _, _, _, _ string, _ map[string]string, _, contract, sha, _ string) (GitHubWorkflowDispatch, error) {
	c.approvedCalls++
	if contract != ApprovedDispatchContractV1 || sha != strings.Repeat("a", 40) {
		panic("incorrect approved fixture tuple")
	}
	return GitHubWorkflowDispatch{WorkflowRunID: 7, ValidatedHeadSHA: sha, Verification: "verified"}, nil
}

func TestApprovedDispatchJITRefusalBeforeMutation(t *testing.T) {
	for _, tc := range []struct {
		name, observed    string
		supported, wantOK bool
	}{
		{"exact", strings.Repeat("a", 40), true, true},
		{"mismatch", strings.Repeat("b", 40), true, false},
		{"unsupported", strings.Repeat("a", 40), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeRunnerClient{preflight: GitHubRunnerProviderPreflight{Organization: "GoCodeAlone", RunnerGroup: "ephemeral", RunnerGroupID: 5, Ref: "refs/heads/main", ResolvedRefSHA: tc.observed, ActionsEnabled: true, SelfHostedAllowed: true}}
			protected := &approvedModuleClient{fakeRunnerClient: fake}
			var client GitHubRunnerClient = fake
			if tc.supported {
				client = protected
			}
			module, err := newGitHubRunnerProviderModule("provider", map[string]any{"token": "synthetic-github", "provider_token": "synthetic-provider", "organizations": []any{"GoCodeAlone"}, "repositories": []any{"GoCodeAlone/workflow-compute"}, "runner_groups": []any{"ephemeral"}}, client)
			if err != nil {
				t.Fatal(err)
			}
			stopApprovedFixture(t, module)
			body := map[string]any{"repository": "GoCodeAlone/workflow-compute", "workflow": "dogfood.yml", "ref": "refs/heads/main", "runner_name": "wfc-stg-ghp-linux-worker-task", "runner_group": "ephemeral", "labels": []string{"self-hosted", "linux", "wfc-stg-ghp-linux-worker-task", "wfc-ghp-stg", "wfc-ghp-ephemeral"}, "dispatch_contract": ApprovedDispatchContractV1, "approved_dispatch_head_sha": strings.Repeat("a", 40)}
			raw, _ := json.Marshal(body)
			r := httptest.NewRequest(http.MethodPost, "/v1/actions/orgs/GoCodeAlone/runners/jitconfig", strings.NewReader(string(raw)))
			r.Header.Set("Authorization", "Bearer synthetic-provider")
			w := httptest.NewRecorder()
			module.HTTPHandler().ServeHTTP(w, r)
			if (w.Code == http.StatusCreated) != tc.wantOK {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			if !tc.wantOK && (fake.jitRequest.RunnerName != "" || fake.dispatchedRepository != "" || protected.approvedCalls != 0) {
				t.Fatal("refusal mutated JIT/dispatch")
			}
			if tc.wantOK && (fake.jitRequest.RunnerName == "" || protected.seen.ApprovedDispatchHeadSHA != body["approved_dispatch_head_sha"] || protected.seen.DispatchContract != ApprovedDispatchContractV1) {
				t.Fatal("positive did not carry approved identity before JIT")
			}
		})
	}
}

func TestApprovedDispatchModuleNoLegacyFallback(t *testing.T) {
	for _, supported := range []bool{false, true} {
		t.Run(map[bool]string{false: "unsupported", true: "protected"}[supported], func(t *testing.T) {
			fake := &fakeRunnerClient{}
			protected := &approvedModuleClient{fakeRunnerClient: fake}
			var client GitHubRunnerClient = fake
			if supported {
				client = protected
			}
			m, err := newGitHubRunnerProviderModule("provider", map[string]any{"token": "synthetic-github", "provider_token": "synthetic-provider", "repositories": []any{"GoCodeAlone/workflow-compute"}}, client)
			if err != nil {
				t.Fatal(err)
			}
			stopApprovedFixture(t, m)
			args := map[string]any{"provider_token": "synthetic-provider", "repository": "GoCodeAlone/workflow-compute", "workflow": "dogfood.yml", "ref": "refs/heads/main", "expected_workflow_path": ".github/workflows/dogfood.yml", "expected_head_sha": strings.Repeat("a", 40), "dispatch_contract": ApprovedDispatchContractV1, "approved_dispatch_head_sha": strings.Repeat("a", 40)}
			_, err = m.invokeMethod(t.Context(), "dispatch_workflow", args)
			if (err == nil) != supported || fake.dispatchedRepository != "" {
				t.Fatalf("error=%v legacy=%q", err, fake.dispatchedRepository)
			}
			if supported && protected.approvedCalls != 1 {
				t.Fatal("protected client not used exactly once")
			}
			delete(args, "dispatch_contract")
			delete(args, "approved_dispatch_head_sha")
			if _, err = m.invokeMethod(t.Context(), "dispatch_workflow", args); err != nil || fake.dispatchedRepository == "" {
				t.Fatalf("ordinary call changed: %v", err)
			}
		})
	}
}

func TestApprovedDispatchSidecarAmbiguityNoCalls(t *testing.T) {
	sha := strings.Repeat("a", 40)
	valid := `,"dispatch_contract":"` + ApprovedDispatchContractV1 + `","approved_dispatch_head_sha":"` + sha + `"`
	for _, suffix := range []string{
		`,"dispatch_contract":null`, `,"approved_dispatch_head_sha":null`,
		`,"dispatch_contract":""`, `,"approved_dispatch_head_sha":""`,
		`,"dispatch_contract":null,"approved_dispatch_head_sha":null`, `,"dispatch_contract":"","approved_dispatch_head_sha":""`,
		valid + `,"dispatch_contract":null`, `,"dispatch_contract":null` + valid,
		valid + `,"approved_dispatch_head_sha":""`, `,"approved_dispatch_head_sha":""` + valid,
		valid + `,"dispatch_contract":"` + ApprovedDispatchContractV1 + `"`,
		valid + `,"ref":"refs/heads/main"`,
		`,"Dispatch_Contract":"` + ApprovedDispatchContractV1 + `"`,
		valid + `,"APPROVED_DISPATCH_HEAD_SHA":"` + sha + `"`,
		`,"diſpatch_contract":"` + ApprovedDispatchContractV1 + `"`,
	} {
		for _, jit := range []bool{false, true} {
			t.Run(suffix+map[bool]string{false: "-dispatch", true: "-jit"}[jit], func(t *testing.T) {
				fake := &fakeRunnerClient{preflight: GitHubRunnerProviderPreflight{Organization: "GoCodeAlone", RunnerGroup: "ephemeral", RunnerGroupID: 5, Ref: "refs/heads/main", ResolvedRefSHA: sha, ActionsEnabled: true, SelfHostedAllowed: true}}
				client := &approvedModuleClient{fakeRunnerClient: fake}
				m, err := newGitHubRunnerProviderModule("provider", map[string]any{"token": "synthetic-github", "provider_token": "synthetic-provider", "organizations": []any{"GoCodeAlone"}, "repositories": []any{"GoCodeAlone/workflow-compute"}, "runner_groups": []any{"ephemeral"}}, client)
				if err != nil {
					t.Fatal(err)
				}
				stopApprovedFixture(t, m)
				path := "/v1/actions/repos/GoCodeAlone/workflow-compute/workflows/dogfood.yml/dispatches"
				body := `{"ref":"refs/heads/main","expected_workflow_path":".github/workflows/dogfood.yml","expected_head_sha":"` + sha + `"`
				if jit {
					path = "/v1/actions/orgs/GoCodeAlone/runners/jitconfig"
					body = `{"repository":"GoCodeAlone/workflow-compute","workflow":"dogfood.yml","ref":"refs/heads/main","runner_name":"wfc-stg-ghp-linux-worker-task","runner_group":"ephemeral","labels":["self-hosted","linux","wfc-stg-ghp-linux-worker-task","wfc-ghp-stg","wfc-ghp-ephemeral"]`
				}
				r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body+suffix+`}`))
				r.Header.Set("Authorization", "Bearer synthetic-provider")
				w := httptest.NewRecorder()
				m.HTTPHandler().ServeHTTP(w, r)
				if w.Code != http.StatusBadRequest || fake.preflightOrganization != "" || fake.jitRequest.RunnerName != "" || fake.dispatchedRepository != "" || client.approvedCalls != 0 {
					t.Fatalf("refusal=%d preflight=%q jit=%q legacy=%q protected=%d", w.Code, fake.preflightOrganization, fake.jitRequest.RunnerName, fake.dispatchedRepository, client.approvedCalls)
				}
			})
		}
	}
}
