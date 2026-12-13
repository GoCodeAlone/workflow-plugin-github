package internal

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestApprovedDispatchMethodRawPresence(t *testing.T) {
	sha := strings.Repeat("a", 40)
	makeArgs := func(dispatch bool) map[string]any {
		args := map[string]any{"dispatch_contract": ApprovedDispatchContractV1, "approved_dispatch_head_sha": sha, "ref": "refs/heads/main"}
		if dispatch {
			args["expected_head_sha"] = sha
		}
		return args
	}
	for _, dispatch := range []bool{false, true} {
		for _, key := range []string{"expected_head_sha", "expected_run_attempt", "expected_runner_group_id", "expected_repository_id", "workflow_run_id", "workflow_job_id"} {
			t.Run(map[bool]string{false: "jit-", true: "dispatch-"}[dispatch]+key, func(t *testing.T) {
				for _, value := range []any{nil, "", 0, int64(0), false, "malformed", []string{"malformed"}, map[string]any{"malformed": true}} {
					args := makeArgs(dispatch)
					args[key] = value
					if _, _, err := approvedDispatchMethodArgs(args, dispatch); err == nil {
						t.Fatalf("present %s was ignored", key)
					}
				}
				args := makeArgs(dispatch)
				args[strings.ToUpper(key)] = nil
				if _, _, err := approvedDispatchMethodArgs(args, dispatch); err == nil {
					t.Fatal("attachment alias was ignored")
				}
			})
		}
		args := makeArgs(dispatch)
		before := makeArgs(dispatch)
		if c, s, e := approvedDispatchMethodArgs(args, dispatch); e != nil || c != ApprovedDispatchContractV1 || s != sha || !reflect.DeepEqual(args, before) {
			t.Fatalf("valid tuple changed: %v", e)
		}
	}
	for _, alias := range []string{"Dispatch_Contract", "diſpatch_contract", "APPROVED_DISPATCH_HEAD_SHA"} {
		if _, _, err := approvedDispatchMethodArgs(map[string]any{alias: "ignored"}, false); err == nil {
			t.Fatal("approval alias downgraded to legacy")
		}
	}
	missing := makeArgs(true)
	delete(missing, "expected_head_sha")
	if _, _, err := approvedDispatchMethodArgs(missing, true); err == nil {
		t.Fatal("missing dispatch alias accepted")
	}
	for _, args := range []map[string]any{{"ref": "main"}, {"expected_head_sha": sha, "expected_run_attempt": int64(1), "workflow_run_id": int64(7)}} {
		copy := map[string]any{}
		for k, v := range args {
			copy[k] = v
		}
		if c, s, e := approvedDispatchMethodArgs(args, false); e != nil || c != "" || s != "" || !reflect.DeepEqual(args, copy) {
			t.Fatalf("legacy map changed: %v", e)
		}
	}
}

func approvedDispatchFixture() EphemeralRunnerJobRequest {
	return EphemeralRunnerJobRequest{Mode: EphemeralRunnerJobModeDispatchThenWait, Ref: "refs/heads/main", DispatchContract: ApprovedDispatchContractV1, ApprovedDispatchHeadSHA: strings.Repeat("a", 40)}
}

func TestApprovedDispatchContract(t *testing.T) {
	valid := approvedDispatchFixture()
	if err := ValidateApprovedDispatchRequest(valid); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*EphemeralRunnerJobRequest){
		"missing-version":   func(r *EphemeralRunnerJobRequest) { r.DispatchContract = "" },
		"unknown-version":   func(r *EphemeralRunnerJobRequest) { r.DispatchContract += ".next" },
		"missing-sha":       func(r *EphemeralRunnerJobRequest) { r.ApprovedDispatchHeadSHA = "" },
		"uppercase-sha":     func(r *EphemeralRunnerJobRequest) { r.ApprovedDispatchHeadSHA = strings.Repeat("A", 40) },
		"short-sha":         func(r *EphemeralRunnerJobRequest) { r.ApprovedDispatchHeadSHA = "aaaa" },
		"short-ref":         func(r *EphemeralRunnerJobRequest) { r.Ref = "main" },
		"attach":            func(r *EphemeralRunnerJobRequest) { r.Mode = EphemeralRunnerJobModeAttachToQueued },
		"strict-sha":        func(r *EphemeralRunnerJobRequest) { r.ExpectedHeadSHA = r.ApprovedDispatchHeadSHA },
		"strict-attempt":    func(r *EphemeralRunnerJobRequest) { r.ExpectedRunAttempt = 1 },
		"strict-group":      func(r *EphemeralRunnerJobRequest) { r.ExpectedRunnerGroupID = 12 },
		"strict-repository": func(r *EphemeralRunnerJobRequest) { r.ExpectedRepositoryID = 34 },
		"existing-run":      func(r *EphemeralRunnerJobRequest) { r.WorkflowRunID = 56 },
		"existing-job":      func(r *EphemeralRunnerJobRequest) { r.WorkflowJobID = 78 },
	} {
		t.Run(name, func(t *testing.T) {
			r := valid
			mutate(&r)
			if err := ValidateApprovedDispatchRequest(r); err == nil {
				t.Fatal("accepted invalid protected request")
			}
		})
	}
	for _, r := range []EphemeralRunnerJobRequest{{Mode: EphemeralRunnerJobModeDispatchThenWait, Ref: "main"}, {Mode: EphemeralRunnerJobModeAttachToQueued, ExpectedHeadSHA: strings.Repeat("a", 40), ExpectedRunAttempt: 1}} {
		if err := ValidateApprovedDispatchRequest(r); err != nil {
			t.Fatalf("legacy changed: %v", err)
		}
	}
}

func TestApprovedDispatchPresenceDoesNotDowngrade(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, raw := range []string{`null`, `""`, `5`, `false`, `{}`, `[]`} {
		for _, field := range []string{"dispatch_contract", "approved_dispatch_head_sha"} {
			t.Run(field+raw, func(t *testing.T) {
				contract, revision := json.RawMessage(`"`+ApprovedDispatchContractV1+`"`), json.RawMessage(`"`+sha+`"`)
				if field == "dispatch_contract" {
					contract = json.RawMessage(raw)
				} else {
					revision = json.RawMessage(raw)
				}
				args := withApprovedDispatchArgs(map[string]any{"ref": "refs/heads/main"}, contract, revision)
				if _, _, err := approvedDispatchArgs(args); err == nil {
					t.Fatal("malformed tuple became legacy")
				}
			})
		}
	}
	if c, s, e := approvedDispatchArgs(withApprovedDispatchArgs(map[string]any{}, nil, nil)); e != nil || c != "" || s != "" {
		t.Fatal("legacy presence changed")
	}
	for _, args := range []map[string]any{{"dispatch_contract": ApprovedDispatchContractV1, "ref": "refs/heads/main"}, {"approved_dispatch_head_sha": sha, "ref": "refs/heads/main"}} {
		if _, _, err := approvedDispatchArgs(args); err == nil {
			t.Fatal("partial tuple accepted")
		}
	}
}

func TestApprovedDispatchEvidenceCannotReplaceApproval(t *testing.T) {
	r := approvedDispatchFixture()
	p := &GitHubRunnerProviderPreflight{Ref: r.Ref, ResolvedRefSHA: r.ApprovedDispatchHeadSHA}
	if got, err := ApprovedDispatchExpectedSHA(r, p); err != nil || got != r.ApprovedDispatchHeadSHA {
		t.Fatalf("positive %q %v", got, err)
	}
	p.ResolvedRefSHA = strings.Repeat("b", 40)
	if _, err := ApprovedDispatchExpectedSHA(r, p); err == nil {
		t.Fatal("observed SHA replaced approval")
	}
	if _, err := ApprovedDispatchExpectedSHA(r, nil); err == nil {
		t.Fatal("absent evidence accepted")
	}
	legacy := EphemeralRunnerJobRequest{}
	if got, err := ApprovedDispatchExpectedSHA(legacy, p); err != nil || got != p.ResolvedRefSHA {
		t.Fatal("legacy changed")
	}
}
