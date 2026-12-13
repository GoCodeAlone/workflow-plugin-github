package internal

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func approvedRawInput(extra string) string {
	return `{"mode":"dispatch_then_wait","ref":"refs/heads/main"` + extra + `}`
}

func approvedRawCases() []string {
	valid := `,"dispatch_contract":"` + ApprovedDispatchContractV1 + `","approved_dispatch_head_sha":"` + strings.Repeat("a", 40) + `"`
	return []string{
		approvedRawInput(`,"dispatch_contract":null`), approvedRawInput(`,"approved_dispatch_head_sha":null`),
		approvedRawInput(`,"dispatch_contract":""`), approvedRawInput(`,"approved_dispatch_head_sha":""`),
		approvedRawInput(`,"dispatch_contract":null,"approved_dispatch_head_sha":null`),
		approvedRawInput(`,"dispatch_contract":"","approved_dispatch_head_sha":""`),
		approvedRawInput(valid + `,"dispatch_contract":null`), approvedRawInput(`,"dispatch_contract":null` + valid),
		approvedRawInput(valid + `,"approved_dispatch_head_sha":""`), approvedRawInput(`,"approved_dispatch_head_sha":""` + valid),
		approvedRawInput(valid + `,"ref":"refs/heads/main"`), approvedRawInput(valid + `,"mode":"dispatch_then_wait"`),
		approvedRawInput(`,"Dispatch_Contract":"` + ApprovedDispatchContractV1 + `"`),
		approvedRawInput(valid + `,"DISPATCH_CONTRACT":"` + ApprovedDispatchContractV1 + `"`),
		approvedRawInput(`,"diſpatch_contract":"` + ApprovedDispatchContractV1 + `"`),
		approvedRawInput(valid + `,"expected_runner_group_id":0`),
		approvedRawInput(valid + `,"expected_head_sha":""`),
		approvedRawInput(valid) + ` {}`, `[]`, `null`,
	}
}

func TestApprovedDispatchRawInputRefusesBeforeTypedDecode(t *testing.T) {
	for i, raw := range approvedRawCases() {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			if err := ValidateApprovedDispatchInputJSON(json.RawMessage(raw)); err == nil {
				t.Fatal("ambiguous input accepted")
			}
		})
	}
	for _, raw := range []string{approvedRawInput(""), approvedRawInput(`,"dispatch_contract":"` + ApprovedDispatchContractV1 + `","approved_dispatch_head_sha":"` + strings.Repeat("a", 40) + `"`), `{"mode":"attach_to_queued","expected_head_sha":"` + strings.Repeat("a", 40) + `"}`} {
		if err := ValidateApprovedDispatchInputJSON(json.RawMessage(raw)); err != nil {
			t.Fatalf("canonical input: %v", err)
		}
	}
}

func TestApprovedDispatchSidecarRawInputRefusesBeforeTypedDecode(t *testing.T) {
	for i, raw := range approvedRawCases() {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			var typed map[string]any
			r := httptest.NewRequest("POST", "/fixture", strings.NewReader(raw))
			w := httptest.NewRecorder()
			if _, err := decodeApprovedDispatchProviderRequest(w, r, &typed, true); err == nil || typed != nil {
				t.Fatal("refusal reached typed endpoint")
			}
		})
	}
	for _, jit := range []bool{false, true} {
		extra := `,"dispatch_contract":"` + ApprovedDispatchContractV1 + `","approved_dispatch_head_sha":"` + strings.Repeat("a", 40) + `"`
		if !jit {
			extra += `,"expected_head_sha":"` + strings.Repeat("a", 40) + `"`
		}
		var typed map[string]any
		r := httptest.NewRequest("POST", "/fixture", strings.NewReader(approvedRawInput(extra)))
		if protected, err := decodeApprovedDispatchProviderRequest(httptest.NewRecorder(), r, &typed, jit); err != nil || !protected || typed["approved_dispatch_head_sha"] != strings.Repeat("a", 40) {
			t.Fatalf("positive jit=%t: %v", jit, err)
		}
	}
}
