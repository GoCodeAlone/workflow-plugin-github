//go:build unix

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestManagedListenerActualEntry(t *testing.T) {
	for _, mode := range []string{"exit_zero", "exit_error", "timeout", "cancel", "start_refusal", "wrong_pin", "missing_report", "wrong_component", "missing_record", "report_refusal", "redaction"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			dir, _ = filepath.EvalSymlinks(dir)
			script := "#!/bin/sh\nexit 0\n"
			switch mode {
			case "exit_error":
				script = "#!/bin/sh\nexit 7\n"
			case "redaction":
				script = "#!/bin/sh\nprintf '%s' \"$2\" >&2\nexit 7\n"
			case "timeout", "cancel", "report_refusal":
				script = "#!/bin/sh\nsleep 30 &\nprintf '%s' \"$!\" > child.pid\nwait\n"
			case "start_refusal":
				script = "not-an-executable-format\n"
			}
			path := filepath.Join(dir, "run.sh")
			if err := os.WriteFile(path, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256([]byte(script))
			pin := hex.EncodeToString(sum[:])
			if mode == "wrong_pin" {
				pin = strings.Repeat("0", 64)
			}
			raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
			if err != nil {
				t.Fatal(err)
			}
			var envelope map[string]any
			if json.Unmarshal(raw, &envelope) != nil {
				t.Fatal("fixture")
			}
			record := envelope["server_managed_handoff"].(map[string]any)
			now := time.Now()
			record["lease_expires_at"] = now.Add(time.Minute).Format(time.RFC3339Nano)
			record["ack_deadline"] = now.Add(20 * time.Second).Format(time.RFC3339Nano)
			if mode == "missing_record" {
				delete(envelope, "server_managed_handoff")
			}
			raw, _ = json.Marshal(envelope)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var events []managedListenerStatus
			cfg := managedListenerConfig{RunnerDir: dir, ExecutableSHA256: pin, ComponentRef: "provider://workflow-plugin-github/runtime-image", ComponentDigest: "sha256:633b727f4cde632f69d2f24a2492948f40ea9c9a3f04bf425885c825e4be2702", MaxDuration: 2 * time.Second, ShutdownGrace: 100 * time.Millisecond, Report: func(_ context.Context, s managedListenerStatus) error {
				events = append(events, s)
				if s.Phase == "process_started" {
					if mode == "cancel" {
						cancel()
					}
					if mode == "report_refusal" {
						return errors.New("synthetic-sensitive-jit")
					}
				}
				return nil
			}}
			if mode == "timeout" {
				cfg.MaxDuration = 500 * time.Millisecond
			}
			if mode == "missing_report" {
				cfg.Report = nil
			}
			if mode == "wrong_component" {
				cfg.ComponentDigest = "sha256:" + strings.Repeat("0", 64)
			}
			var stdout, stderr bytes.Buffer
			started := time.Now()
			err = runWithIOContextAndManaged(ctx, []string{"--agent-confirmed-v1"}, bytes.NewReader(raw), &stdout, &stderr, &cfg)
			if err == nil {
				t.Fatal("process exit became positive completion")
			}
			if time.Since(started) > 5*time.Second {
				t.Fatal("listener exceeded owned shutdown bound")
			}
			if stdout.Len() != 0 || stderr.Len() != 0 || strings.Contains(err.Error(), "synthetic-sensitive-jit") || strings.Contains(err.Error(), "synthetic-transient-jit") {
				t.Fatal("process output escaped")
			}
			refuse := mode == "wrong_pin" || mode == "missing_report" || mode == "wrong_component" || mode == "start_refusal" || mode == "missing_record"
			if refuse {
				if len(events) != 0 {
					t.Fatal("refused start reported readiness")
				}
				return
			}
			if len(events) != 2 || events[0].Phase != "process_started" {
				t.Fatalf("wrong status sequence: %+v", events)
			}
			first := events[0]
			if first.Contract != "compute.provider-listener-status.v1" || first.OperationID != "operation" || first.LeaseID == "" || first.RunnerID != 42 || first.AcknowledgedRevision != 3 || first.AttemptNonce == "" || first.PID <= 0 {
				t.Fatal("status lost bound identity")
			}
			want := "process_exited"
			if mode == "timeout" || mode == "cancel" || mode == "report_refusal" {
				want = "process_stopped"
			}
			if events[1].Phase != want {
				t.Fatalf("terminal phase=%s want=%s", events[1].Phase, want)
			}
			if err := syscall.Kill(first.PID, 0); err == nil {
				t.Fatal("owned listener still alive after return")
			}
			if mode == "timeout" {
				data, err := os.ReadFile(filepath.Join(dir, "child.pid"))
				if err != nil {
					t.Fatal("timeout fixture never started its child")
				}
				pid, err := strconv.Atoi(string(data))
				if err != nil || pid <= 0 {
					t.Fatal("invalid owned child pid")
				}
				deadline := time.Now().Add(2 * time.Second)
				for syscall.Kill(pid, 0) == nil && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if syscall.Kill(pid, 0) == nil {
					t.Fatal("owned child survived cleanup")
				}
			}
			encoded, _ := json.Marshal(events)
			if bytes.Contains(encoded, []byte("synthetic-transient-jit")) {
				t.Fatal("status contains JIT")
			}
		})
	}
}

func TestManagedListenerContinuationIsOneUse(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	script := []byte("#!/bin/sh\nexit 0\n")
	if err := os.WriteFile(filepath.Join(dir, "run.sh"), script, 0700); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(script)
	events := 0
	call, err := newManagedListener(managedListenerConfig{RunnerDir: dir, ExecutableSHA256: hex.EncodeToString(sum[:]), ComponentRef: "provider://workflow-plugin-github/runtime-image", ComponentDigest: "sha256:" + strings.Repeat("a", 64), MaxDuration: time.Second, ShutdownGrace: 100 * time.Millisecond, Report: func(context.Context, managedListenerStatus) error { events++; return nil }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	launch := agentConfirmedLaunch{componentRef: "provider://workflow-plugin-github/runtime-image", componentDigest: "sha256:" + strings.Repeat("a", 64), ackDeadline: time.Now().Add(time.Minute), expires: time.Now().Add(time.Minute), encodedJIT: "synthetic-transient-jit"}
	if call(ctx, launch) == nil || call(t.Context(), launch) == nil || events != 0 {
		t.Fatal("cancelled admission reopened listener")
	}
}
