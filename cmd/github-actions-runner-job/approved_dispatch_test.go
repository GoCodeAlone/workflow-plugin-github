package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
)

type approvedDriverRoundTrip func(*http.Request) (*http.Response, error)

func (f approvedDriverRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestApprovedDispatchDriverWire(t *testing.T) {
	sha := strings.Repeat("a", 40)
	req := internal.EphemeralRunnerJobRequest{Mode: internal.EphemeralRunnerJobModeDispatchThenWait, Organization: "fixture", Repository: "fixture/repo", Workflow: "pilot.yml", Ref: "refs/heads/main", DispatchContract: internal.ApprovedDispatchContractV1, ApprovedDispatchHeadSHA: sha}
	spec := internal.EphemeralRunnerJobSpec{RunnerName: "fixture-owned", RunnerGroup: "fixture"}
	preflight := internal.GitHubRunnerProviderPreflight{Organization: req.Organization, Ref: req.Ref, ResolvedRefSHA: sha, ResolvedWorkflowPath: ".github/workflows/pilot.yml", RunnerGroup: spec.RunnerGroup, RunnerGroupID: 5, ActionsEnabled: true, SelfHostedAllowed: true}
	jit, dispatch := 0, 0
	client := &providerSidecarClient{baseURL: "https://sidecar.invalid", token: "synthetic", http: &http.Client{Transport: approvedDriverRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodPost || r.URL.Host != "sidecar.invalid" {
			t.Fatal("unexpected call")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body["dispatch_contract"] != internal.ApprovedDispatchContractV1 || body["approved_dispatch_head_sha"] != sha {
			t.Fatal("approval lost at sidecar boundary")
		}
		var out any
		status := http.StatusOK
		switch {
		case strings.HasSuffix(r.URL.Path, "/jitconfig"):
			jit++
			status = http.StatusCreated
			out = internal.GitHubRunnerJITRegistration{RunnerID: 7, RunnerName: spec.RunnerName, EncodedJITConfig: "synthetic", OwnershipToken: "synthetic", Preflight: &preflight}
		case strings.HasSuffix(r.URL.Path, "/dispatches"):
			dispatch++
			if body["expected_head_sha"] != sha {
				t.Fatal("dispatch substituted observed SHA")
			}
			out = internal.GitHubWorkflowDispatch{WorkflowRunID: 9, ValidatedHeadSHA: sha, Verification: "verified"}
		default:
			t.Fatal("unexpected sidecar path")
		}
		raw, _ := json.Marshal(out)
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(raw))), Request: r}, nil
	})}}
	registration, err := client.orgJITConfig(t.Context(), req, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateJITPreflight(req, spec, registration.Preflight); err != nil {
		t.Fatal(err)
	}
	expected, err := internal.ApprovedDispatchExpectedSHA(req, registration.Preflight)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.dispatchWorkflowWithApproval(t.Context(), req.Repository, req.Workflow, req.Ref, nil, preflight.ResolvedWorkflowPath, expected, req.DispatchContract, req.ApprovedDispatchHeadSHA); err != nil {
		t.Fatal(err)
	}
	if jit != 1 || dispatch != 1 {
		t.Fatalf("JIT=%d dispatch=%d", jit, dispatch)
	}
	registration.Preflight.ResolvedRefSHA = strings.Repeat("b", 40)
	if err := validateJITPreflight(req, spec, registration.Preflight); err == nil {
		t.Fatal("mismatched returned evidence accepted")
	}
	if _, err = client.dispatchWorkflowWithApproval(t.Context(), req.Repository, req.Workflow, req.Ref, nil, preflight.ResolvedWorkflowPath, strings.Repeat("b", 40), req.DispatchContract, req.ApprovedDispatchHeadSHA); err == nil || dispatch != 1 {
		t.Fatal("conflicting approved SHA sent")
	}
}

func TestApprovedDispatchDriverMismatchBeforeACKOrStart(t *testing.T) {
	sha := strings.Repeat("a", 40)
	req := internal.EphemeralRunnerJobRequest{Mode: internal.EphemeralRunnerJobModeDispatchThenWait, Organization: "fixture", Repository: "fixture/repo", Workflow: "pilot.yml", Ref: "refs/heads/main", DispatchContract: internal.ApprovedDispatchContractV1, ApprovedDispatchHeadSHA: sha}
	spec := internal.EphemeralRunnerJobSpec{RunnerName: "fixture-owned", RunnerGroup: "fixture", Labels: []string{"fixture-owned"}}
	calls := 0
	client := &providerSidecarClient{baseURL: "https://sidecar.invalid", token: "synthetic", http: &http.Client{Transport: approvedDriverRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if !strings.HasSuffix(r.URL.Path, "/jitconfig") {
			t.Fatal("ACK/dispatch after mismatch")
		}
		out := internal.GitHubRunnerJITRegistration{RunnerID: 7, RunnerName: spec.RunnerName, EncodedJITConfig: "synthetic", OwnershipToken: "synthetic", Preflight: &internal.GitHubRunnerProviderPreflight{Organization: req.Organization, Ref: req.Ref, ResolvedRefSHA: strings.Repeat("b", 40), ResolvedWorkflowPath: ".github/workflows/pilot.yml", RunnerGroup: spec.RunnerGroup, RunnerGroupID: 5, ActionsEnabled: true, SelfHostedAllowed: true}}
		raw, _ := json.Marshal(out)
		return &http.Response{StatusCode: http.StatusCreated, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(raw))), Request: r}, nil
	})}}
	d := &runnerDriver{req: req, sidecar: client, runnerDir: t.TempDir()}
	_, err := d.RunGitHubJob(t.Context(), req.Mode, spec)
	if err == nil || !strings.Contains(err.Error(), "approved dispatch preflight revision drift") || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

// These go through the real driver entry point in spec-only mode. Runtime input
// shares the same decoder and cannot acquire a sidecar before it returns.
func TestApprovedDispatchDriverRawBoundary(t *testing.T) {
	base := `{"mode":"dispatch_then_wait","environment":"stg","os":"linux","worker_id":"worker","task_id":"task","organization":"fixture","repository":"fixture/repo","workflow":"pilot.yml","ref":"refs/heads/main","runner_group":"fixture","require_preflight":true`
	valid := `,"dispatch_contract":"github.runner_dispatch.approved-head.v1","approved_dispatch_head_sha":"` + strings.Repeat("a", 40) + `"`
	for _, suffix := range []string{
		`,"dispatch_contract":null`, `,"approved_dispatch_head_sha":null`,
		`,"dispatch_contract":""`, `,"approved_dispatch_head_sha":""`,
		`,"dispatch_contract":null,"approved_dispatch_head_sha":null`,
		`,"dispatch_contract":"","approved_dispatch_head_sha":""`,
		valid + `,"dispatch_contract":null`, `,"dispatch_contract":null` + valid,
		valid + `,"approved_dispatch_head_sha":""`, `,"approved_dispatch_head_sha":""` + valid,
		valid + `,"ref":"refs/heads/main"`, valid + `,"mode":"dispatch_then_wait"`,
		`,"Dispatch_Contract":"github.runner_dispatch.approved-head.v1"`,
		valid + `,"APPROVED_DISPATCH_HEAD_SHA":"` + strings.Repeat("a", 40) + `"`,
		`,"diſpatch_contract":"github.runner_dispatch.approved-head.v1"`,
	} {
		t.Run(suffix, func(t *testing.T) {
			var output bytes.Buffer
			if err := runParsedContext(t.Context(), true, strings.NewReader(base+suffix+`}`), &output); err == nil || !strings.Contains(err.Error(), "approved dispatch") || output.Len() != 0 {
				t.Fatalf("raw refusal: %v output=%q", err, output.String())
			}
			// Exercise the actual decoder-to-sidecar ordering with a recording transport.
			calls := 0
			client := &providerSidecarClient{baseURL: "https://fixture.invalid", http: &http.Client{Transport: approvedDriverRoundTrip(func(*http.Request) (*http.Response, error) { calls++; return nil, io.ErrUnexpectedEOF })}}
			req, err := decodeEphemeralRunnerRequest(json.RawMessage(base + suffix + `}`))
			if err == nil {
				_, _ = client.orgJITConfig(t.Context(), req, internal.EphemeralRunnerJobSpec{})
			}
			if err == nil || calls != 0 {
				t.Fatalf("invalid request reached JIT/POST: error=%v calls=%d", err, calls)
			}
		})
	}
	for _, suffix := range []string{"", valid} {
		var output bytes.Buffer
		if err := runParsedContext(t.Context(), true, strings.NewReader(base+suffix+`}`), &output); err != nil || output.Len() == 0 {
			t.Fatalf("canonical spec positive: %v", err)
		}
	}
}
