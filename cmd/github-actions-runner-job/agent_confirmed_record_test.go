package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestCapturedAgentRecordParserAgreement(t *testing.T) {
	raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	var e dynamicProviderEnvelope
	if json.Unmarshal(raw, &e) != nil {
		t.Fatal("capture envelope refused")
	}
	var r agentConfirmedRecord
	if json.Unmarshal(e.ServerManagedHandoff, &r) != nil {
		t.Fatal("capture record refused")
	}
	launch, err := parseAgentConfirmed(e, r.ACKDeadline.Add(-time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if launch.runnerID != 42 || launch.encodedJIT != "synthetic-transient-jit" || launch.leaseID != e.LeaseID {
		t.Fatal("capture identity changed")
	}
	if strings.Contains(fmt.Sprint(launch), "synthetic-transient-jit") || strings.Contains(fmt.Sprintf("%#v", launch), "synthetic-transient-jit") {
		t.Fatal("launch formatting disclosed material")
	}
}

func TestAgentConfirmedEntryContinuation(t *testing.T) {
	captured, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"valid", "missing_record", "null_record", "old_nine_fields", "unsupported", "expired_lease", "expired_ack", "deadline_elapsed_during_validation", "ack_after_lease", "wrong_operation", "wrong_revision", "wrong_runner", "wrong_nonce", "wrong_worker", "wrong_digest", "wrong_config", "wrong_task", "wrong_runner_name", "null_revision", "duplicate", "case_alias", "trailing", "oversized", "cancelled", "uninstalled", "continuation_error"} {
		t.Run(mode, func(t *testing.T) {
			var outer map[string]any
			if json.Unmarshal(captured, &outer) != nil {
				t.Fatal("fixture")
			}
			record := outer["server_managed_handoff"].(map[string]any)
			binding := record["binding"].(map[string]any)
			ack := record["ack"].(map[string]any)
			handoff := record["handoff"].(map[string]any)
			now := time.Now().UTC()
			record["lease_expires_at"] = now.Add(time.Minute).Format(time.RFC3339Nano)
			record["ack_deadline"] = now.Add(20 * time.Second).Format(time.RFC3339Nano)
			switch mode {
			case "missing_record":
				delete(outer, "server_managed_handoff")
			case "null_record":
				outer["server_managed_handoff"] = nil
			case "old_nine_fields":
				outer["server_managed_handoff"] = handoff
			case "unsupported":
				record["contract"] = "unknown.v9"
			case "expired_lease":
				record["lease_expires_at"] = now.Add(-time.Second).Format(time.RFC3339Nano)
			case "expired_ack":
				record["ack_deadline"] = now.Add(-time.Second).Format(time.RFC3339Nano)
			case "ack_after_lease":
				record["ack_deadline"] = now.Add(time.Hour).Format(time.RFC3339Nano)
			case "wrong_operation":
				ack["operation_id"] = "different"
			case "wrong_revision":
				ack["revision"] = 4
			case "wrong_runner":
				ack["runner_id"] = 43
			case "wrong_nonce":
				ack["attempt_nonce"] = "00000000-0000-4000-8000-000000000002"
			case "wrong_worker":
				binding["worker_id"] = "different"
			case "wrong_digest":
				handoff["request_digest"] = strings.Repeat("d", 64)
			case "wrong_config":
				binding["provider_config"].(map[string]any)["version"] = "v9.0.0"
			case "wrong_task":
				outer["task_id"] = "different"
			case "wrong_runner_name":
				handoff["runner_name"] = "different"
			case "null_revision":
				ack["revision"] = nil
			}
			raw, err := json.Marshal(outer)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "duplicate":
				raw = bytes.Replace(raw, []byte(`"revision":3`), []byte(`"revision":3,"revision":3`), 1)
			case "case_alias":
				raw = bytes.Replace(raw, []byte(`"revision":3`), []byte(`"Revision":3`), 1)
			case "trailing":
				raw = append(raw, []byte(` {}`)...)
			case "oversized":
				raw = bytes.Replace(raw, []byte("synthetic-transient-jit"), bytes.Repeat([]byte("x"), maxAgentConfirmedRecord+1), 1)
			}
			ctx := context.Background()
			if mode == "cancelled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			calls := 0
			continuation := agentConfirmedContinuation(func(ctx context.Context, got agentConfirmedLaunch) error {
				calls++
				if _, ok := ctx.Deadline(); !ok {
					t.Error("launch lacks lease deadline")
				}
				if got.runnerID != 42 || got.encodedJIT != "synthetic-transient-jit" {
					t.Error("launch changed")
				}
				if mode == "continuation_error" {
					return fmt.Errorf("synthetic-transient-jit")
				}
				return nil
			})
			if mode == "uninstalled" {
				continuation = nil
			}
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_TOKEN", "")
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_URL", "")
			var out bytes.Buffer
			clockCalls := 0
			clock := func() time.Time {
				clockCalls++
				if mode == "deadline_elapsed_during_validation" && clockCalls > 1 {
					return now.Add(30 * time.Second)
				}
				return now
			}
			err = runParsedContextWithManaged(ctx, false, bytes.NewReader(raw), &out, true, clock, continuation)
			want := 0
			if mode == "valid" || mode == "continuation_error" {
				want = 1
			}
			if calls != want {
				t.Fatalf("continuation calls=%d want=%d err=%v", calls, want, err)
			}
			if (err == nil) != (mode == "valid") {
				t.Fatalf("unexpected result %v", err)
			}
			if out.Len() != 0 || (err != nil && strings.Contains(err.Error(), "synthetic-transient-jit")) {
				t.Fatal("record leaked or process success emitted")
			}
		})
	}
}

func TestAgentConfirmedFlagNeverFallsBack(t *testing.T) {
	raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if json.Unmarshal(raw, &object) != nil {
		t.Fatal("fixture")
	}
	delete(object, "server_managed_handoff")
	missing, _ := json.Marshal(object)
	for _, input := range [][]byte{raw, missing} {
		var out, diagnostic bytes.Buffer
		err := runWithIOContext(context.Background(), []string{"--agent-confirmed-v1"}, bytes.NewReader(input), &out, &diagnostic)
		if err == nil || out.Len() != 0 || strings.Contains(err.Error(), "synthetic-transient-jit") {
			t.Fatal("uninstalled managed path accepted or leaked")
		}
	}
}
