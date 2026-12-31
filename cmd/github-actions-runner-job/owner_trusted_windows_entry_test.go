//go:build windows && amd64

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
	"golang.org/x/sys/windows"
)

// Actual local overlapped byte pipe pair, private ACL and one random
// instance. No stock runner, network, external credentials or foreign name.
func ownerTrustedWindowsFixturePipe(t *testing.T, childRead bool) (windows.Handle, *os.File) {
	t.Helper()
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(`\\.\pipe\gca-native-fixture-` + hex.EncodeToString(random))
	if err != nil {
		t.Fatal(err)
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	sd, err := windows.SecurityDescriptorFromString("O:" + user.User.Sid.String() + "D:P(A;;GA;;;" + user.User.Sid.String() + ")(A;;GA;;;SY)")
	if err != nil {
		t.Fatal(err)
	}
	sa := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	server, err := windows.CreateNamedPipe(name, windows.PIPE_ACCESS_INBOUND|windows.FILE_FLAG_OVERLAPPED|windows.FILE_FLAG_FIRST_PIPE_INSTANCE, windows.PIPE_TYPE_BYTE|windows.PIPE_READMODE_BYTE|windows.PIPE_WAIT|windows.PIPE_REJECT_REMOTE_CLIENTS, 1, 4096, 4096, 0, &sa)
	if err != nil {
		t.Fatal(err)
	}
	client, err := windows.CreateFile(name, windows.GENERIC_WRITE|windows.FILE_READ_ATTRIBUTES, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		_ = windows.CloseHandle(server)
		t.Fatal(err)
	}
	// CreateFile has already established the client connection. Windows
	// documents that a subsequent ConnectNamedPipe would report
	// ERROR_PIPE_CONNECTED, so do not start another overlapped operation.
	if childRead {
		return server, os.NewFile(uintptr(client), "fixture-writer")
	}
	return client, os.NewFile(uintptr(server), "fixture-reader")
}

func TestOwnerTrustedWindowsOverlappedPipes(t *testing.T) {
	t.Run("exact_input_eof", func(t *testing.T) {
		raw, peer := ownerTrustedWindowsFixturePipe(t, true)
		owner, err := ownerTrustedWindowsOpenPipe(raw, true)
		if err != nil {
			_ = peer.Close()
			t.Fatal(err)
		}
		defer owner.Close()
		if peer.SetWriteDeadline(time.Now().Add(time.Second)) != nil {
			_ = peer.Close()
			t.Fatal("peer deadline")
		}
		if n, e := peer.Write([]byte("synthetic")); e != nil || n != 9 {
			_ = peer.Close()
			t.Fatal("peer write")
		}
		if err := peer.Close(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		got, err := ownerTrustedWindowsReadPipe(ctx, owner)
		if err != nil || string(got) != "synthetic" {
			t.Fatal("exact EOF not observed")
		}
	})
	t.Run("stalled_input", func(t *testing.T) {
		raw, peer := ownerTrustedWindowsFixturePipe(t, true)
		defer peer.Close()
		owner, err := ownerTrustedWindowsOpenPipe(raw, true)
		if err != nil {
			t.Fatal(err)
		}
		defer owner.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		if got, err := ownerTrustedWindowsReadPipe(ctx, owner); err == nil || got != nil || time.Since(start) > 2*time.Second {
			t.Fatal("stalled input not bounded")
		}
	})
	t.Run("exact_output", func(t *testing.T) {
		raw, peer := ownerTrustedWindowsFixturePipe(t, false)
		defer peer.Close()
		owner, err := ownerTrustedWindowsOpenPipe(raw, false)
		if err != nil {
			t.Fatal(err)
		}
		defer owner.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := ownerTrustedWindowsWritePipe(ctx, owner, []byte("prepared\n")); err != nil {
			t.Fatal(err)
		}
		if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 9)
		if _, err := io.ReadFull(peer, got); err != nil || string(got) != "prepared\n" {
			t.Fatal("exact output not observed")
		}
	})
	t.Run("reversed_direction", func(t *testing.T) {
		for _, childRead := range []bool{true, false} {
			raw, peer := ownerTrustedWindowsFixturePipe(t, childRead)
			got, err := ownerTrustedWindowsOpenPipe(raw, !childRead)
			if err == nil || got != nil {
				if got != nil {
					_ = got.Close()
				}
				_ = peer.Close()
				t.Fatal("opposite pipe direction accepted before READY")
			}
			// Direction refusal did not close the exact original. The
			// matched same handle must still qualify its real direction.
			owner, err := ownerTrustedWindowsOpenPipe(raw, childRead)
			if err != nil {
				_ = peer.Close()
				t.Fatal(err)
			}
			_ = owner.Close()
			_ = peer.Close()
		}
	})
	t.Run("disk_not_pipe", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "disk")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if got, err := ownerTrustedWindowsOpenPipe(windows.Handle(f.Fd()), true); got != nil || err == nil {
			t.Fatal("disk accepted as pipe")
		}
		if _, err := f.Write([]byte("owned")); err != nil {
			t.Fatal("refusal closed foreign handle")
		}
	})
}

func TestOwnerTrustedWindowsManagedRecord(t *testing.T) {
	raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	var outer map[string]any
	if json.Unmarshal(raw, &outer) != nil {
		t.Fatal("fixture")
	}
	in := map[string]any{
		"mode": "attach_to_queued", "environment": "stg", "os": "windows", "architecture": "amd64",
		"worker_id": "worker-1", "task_id": "managed-task", "organization": "Example",
		"repository": "Example/Private", "workflow": "12345", "workflow_path": ".github/workflows/ci.yml",
		"event": "push", "ref": "refs/heads/main", "expected_head_sha": strings.Repeat("a", 40),
		"expected_repository_id": 10, "expected_run_attempt": 1, "workflow_run_id": 30, "workflow_job_id": 40,
		"expected_runner_group_id": 50, "runner_group": "ephemeral", "require_preflight": true,
		"required_job_labels": []string{"self-hosted", "Windows", "X64"}, "required_runtime_caps": []string{"github-actions-runner"}, "timeout_seconds": 60,
	}
	compiledRaw, _ := json.Marshal(in)
	compiled, err := runnerapi.CompileOwnerTrustedWindowsQueuedWorkflowInput(compiledRaw)
	if err != nil {
		t.Fatal(err)
	}
	outer["input"] = in
	record := outer["server_managed_handoff"].(map[string]any)
	binding := record["binding"].(map[string]any)
	handoff := record["handoff"].(map[string]any)
	binding["component_ref"] = ownerTrustedWindowsComponentRef
	for _, c := range []map[string]any{outer["provider_config"].(map[string]any), binding["provider_config"].(map[string]any)} {
		c["contract_id"] = runnerapi.OwnerTrustedWindowsQueuedWorkflowContractID
	}
	for _, c := range []map[string]any{binding, handoff} {
		c["request_digest"] = compiled.RequestDigest
		c["runner_name"] = compiled.Spec.RunnerName
	}
	now := time.Now()
	record["ack_deadline"] = now.Add(10 * time.Second).UTC().Format(time.RFC3339Nano)
	record["lease_expires_at"] = now.Add(time.Minute).UTC().Format(time.RFC3339Nano)
	raw, _ = json.Marshal(outer)
	var e dynamicProviderEnvelope
	if decodeAgentObject(raw, &e, "server_managed_handoff", "protocol_version", "task_id", "lease_id", "provider_config", "operation", "input") != nil {
		t.Fatal("record shape")
	}
	launch, err := parseAgentConfirmedForProfile(e, now, nativeRunnerWindows)
	if err != nil || launch.request.OS != "windows" || launch.request.ExpectedHeadSHA != compiled.Target.HeadSHA || launch.request.WorkflowJobID != 40 || launch.runnerID != 42 || launch.componentRef != ownerTrustedWindowsComponentRef {
		t.Fatal("Windows receipt identity mismatch")
	}
	if _, err := parseAgentConfirmed(e, now); err == nil {
		t.Fatal("legacy accepted Windows contract")
	}
	if _, err := parseAgentConfirmedForProfile(e, now, nativeRunnerDarwin); err == nil {
		t.Fatal("Darwin accepted Windows contract")
	}
	in["expected_head_sha"] = strings.Repeat("b", 40)
	raw, _ = json.Marshal(outer)
	if json.Unmarshal(raw, &e) != nil {
		t.Fatal("shape")
	}
	if _, err := parseAgentConfirmedForProfile(e, now, nativeRunnerWindows); err == nil {
		t.Fatal("changed head accepted under original receipt")
	}
}
