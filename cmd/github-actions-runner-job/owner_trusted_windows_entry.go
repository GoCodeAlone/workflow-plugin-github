//go:build windows && amd64

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Explicit component, not inferable from a task, environment or platform
// fallback. The owning controller establishes signed package, exact role,
// lease and the two independent overlapped pipe pairs before invocation.
const ownerTrustedWindowsComponentRef = "provider://workflow-plugin-github/owner-trusted-windows-runner-job"
const ownerTrustedWindowsOutputContract = "github.runner-native-owner-output.v1"

type ownerTrustedWindowsEntryConfig struct {
	archive, attempt, trustedPath, componentRef, componentDigest string
	input, output                                                windows.Handle
}

func parseOwnerTrustedWindowsEntry(args []string) (ownerTrustedWindowsEntryConfig, bool) {
	names := []string{"--archive", "--attempt-dir", "--trusted-path", "--component-ref", "--component-digest", "--input-handle", "--output-handle"}
	if len(args) != 2*len(names) {
		return ownerTrustedWindowsEntryConfig{}, false
	}
	for i, name := range names {
		if args[2*i] != name || args[2*i+1] == "" || len(args[2*i+1]) > 4096 || strings.ContainsAny(args[2*i+1], "\x00\r\n") {
			return ownerTrustedWindowsEntryConfig{}, false
		}
	}
	if args[7] != ownerTrustedWindowsComponentRef || !strings.HasPrefix(args[9], "sha256:") || !managedHex(strings.TrimPrefix(args[9], "sha256:"), 64) {
		return ownerTrustedWindowsEntryConfig{}, false
	}
	parse := func(raw string) (windows.Handle, bool) {
		n, err := strconv.ParseUint(raw, 10, 64)
		return windows.Handle(n), err == nil && n != 0 && windows.Handle(n) != windows.InvalidHandle && strconv.FormatUint(n, 10) == raw
	}
	in, inOK := parse(args[11])
	out, outOK := parse(args[13])
	if !inOK || !outOK || in == out {
		return ownerTrustedWindowsEntryConfig{}, false
	}
	for _, dir := range filepath.SplitList(args[5]) {
		if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || strings.ContainsAny(dir, "\x00\r\n\"") {
			return ownerTrustedWindowsEntryConfig{}, false
		}
	}
	return ownerTrustedWindowsEntryConfig{args[1], args[3], args[5], args[7], args[9], in, out}, true
}

// Do not assume Windows redirected standard handles are pollable. Pinned
// Go skips probing nonblocking for Stdin. The controller transfers two exact
// separately owned overlapped pipe endpoints; duplicate them noninheritable,
// then close only those designated original child ends. NewFile can detect
// overlapped mode on duplicates. Deadline support is required before READY.
func ownerTrustedWindowsOpenPipe(handle windows.Handle, input bool) (*os.File, error) {
	t, err := windows.GetFileType(handle)
	if err != nil || t != windows.FILE_TYPE_PIPE {
		return nil, errAgentConfirmedRecord
	}
	var flags uint32
	if windows.GetNamedPipeInfo(handle, &flags, nil, nil, nil) != nil || flags&windows.PIPE_TYPE_MESSAGE != 0 {
		return nil, errAgentConfirmedRecord
	}
	// FileAccessInformation (8) is the documented 4-byte ACCESS_MASK.
	// Pollability alone does not prove a usable direction. Check actual
	// granted access without any pre-JIT pipe data read or write.
	var access uint32
	var iosb windows.IO_STATUS_BLOCK
	if windows.NtQueryInformationFile(handle, &iosb, (*byte)(unsafe.Pointer(&access)), uint32(unsafe.Sizeof(access)), 8) != nil || iosb.Status != 0 || iosb.Information != unsafe.Sizeof(access) {
		return nil, errAgentConfirmedRecord
	}
	read := access&windows.FILE_READ_DATA != 0
	write := access&windows.FILE_WRITE_DATA != 0
	appendData := access&windows.FILE_APPEND_DATA != 0
	if (input && (!read || write || appendData)) || (!input && (read || !write)) {
		return nil, errAgentConfirmedRecord
	}
	var duplicate windows.Handle
	current := windows.CurrentProcess()
	if windows.DuplicateHandle(current, handle, current, &duplicate, 0, false, windows.DUPLICATE_SAME_ACCESS) != nil {
		return nil, errAgentConfirmedRecord
	}
	f := os.NewFile(uintptr(duplicate), "owner-native-pipe")
	if f == nil {
		_ = windows.CloseHandle(duplicate)
		return nil, errAgentConfirmedRecord
	}
	if windows.CloseHandle(handle) != nil {
		_ = f.Close()
		return nil, errAgentConfirmedRecord
	}
	if input {
		err = f.SetReadDeadline(time.Now().Add(time.Second))
	} else {
		err = f.SetWriteDeadline(time.Now().Add(time.Second))
	}
	if err != nil {
		_ = f.Close()
		return nil, errAgentConfirmedRecord
	}
	return f, nil
}

func ownerTrustedWindowsReadPipe(ctx context.Context, f *os.File) ([]byte, error) {
	var raw []byte
	var buf [4096]byte
	for ctx.Err() == nil {
		deadline, ok := ctx.Deadline()
		if !ok {
			return nil, errAgentConfirmedRecord
		}
		poll := time.Now().Add(100 * time.Millisecond)
		if deadline.Before(poll) {
			poll = deadline
		}
		if f.SetReadDeadline(poll) != nil {
			return nil, errAgentConfirmedRecord
		}
		n, err := f.Read(buf[:])
		if n < 0 || n > maxAgentConfirmedRecord-len(raw) {
			return nil, errAgentConfirmedRecord
		}
		raw = append(raw, buf[:n]...)
		if err == io.EOF {
			if len(raw) == 0 || ctx.Err() != nil {
				return nil, errAgentConfirmedRecord
			}
			return raw, nil
		}
		if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			return nil, errAgentConfirmedRecord
		}
		if err == nil && n == 0 {
			return nil, errAgentConfirmedRecord
		}
	}
	return nil, errAgentConfirmedRecord
}

func ownerTrustedWindowsWritePipe(ctx context.Context, f *os.File, raw []byte) error {
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || len(raw) == 0 || len(raw) > 4096 || f.SetWriteDeadline(deadline) != nil {
		return errAgentConfirmedRecord
	}
	// Never retry a partially written receipt. Local result delivery
	// uncertainty cannot authorize a replay or imply canonical completion.
	n, err := f.Write(raw)
	if err != nil || n != len(raw) || ctx.Err() != nil {
		return errAgentConfirmedRecord
	}
	return nil
}

type ownerTrustedWindowsOutput struct {
	Contract        string `json:"contract"`
	Sequence        int    `json:"sequence"`
	Phase           string `json:"phase"`
	ComponentRef    string `json:"component_ref"`
	ComponentDigest string `json:"component_digest"`
	Probe           bool   `json:"probe"`
	Started         bool   `json:"started"`
	Exited          bool   `json:"exited"`
	GroupEmpty      bool   `json:"group_empty"`
	ExitCode        int64  `json:"exit_code"`
}

func ownerTrustedWindowsSystemRoot() (string, error) {
	// Documented GetSystemWindowsDirectoryW retrieves the system-owned
	// path without inheriting a mutable SystemRoot environment value.
	proc := windows.NewLazySystemDLL("kernel32.dll").NewProc("GetSystemWindowsDirectoryW")
	var buf [4096]uint16
	if proc.Find() != nil {
		return "", errOwnerTrustedWindowsProcess
	}
	n, _, _ := proc.Call(uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	if n == 0 || n >= uintptr(len(buf)) {
		return "", errOwnerTrustedWindowsProcess
	}
	dir := windows.UTF16ToString(buf[:n])
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return "", errOwnerTrustedWindowsProcess
	}
	return dir, nil
}

func ownerTrustedWindowsRunnerEnvironment(p *ownerTrustedWindowsPreparedPackage, trustedPath, systemRoot, jit string) ([]string, error) {
	if p == nil || trustedPath == "" || systemRoot == "" || len(jit) > maxAgentConfirmedRecord || strings.ContainsRune(jit, 0) {
		return nil, errOwnerTrustedWindowsProcess
	}
	base := []string{"HOME=" + p.home, "USERPROFILE=" + p.home, "TEMP=" + p.temp, "TMP=" + p.temp, "PATH=" + trustedPath, "SystemRoot=" + systemRoot, "windir=" + systemRoot, "ComSpec=" + filepath.Join(systemRoot, "System32", "cmd.exe")}
	if jit != "" {
		base = append(base, "ACTIONS_RUNNER_INPUT_JITCONFIG="+jit)
	}
	return base, nil
}

// Unknown physical cleanup keeps the exact package and process handles
// reachable until the owning package process exits. Its separately owning
// controller must retain the workspace and outer JobObject quarantine;
// this is not durable cleanup authority or permission to replay.
var ownerTrustedWindowsQuarantine struct {
	sync.Mutex
	pending []struct {
		pkg     *ownerTrustedWindowsPreparedPackage
		process *ownerTrustedWindowsPendingProcess
	}
}

func retainOwnerTrustedWindowsQuarantine(p *ownerTrustedWindowsPreparedPackage, pending *ownerTrustedWindowsPendingProcess) {
	ownerTrustedWindowsQuarantine.Lock()
	defer ownerTrustedWindowsQuarantine.Unlock()
	ownerTrustedWindowsQuarantine.pending = append(ownerTrustedWindowsQuarantine.pending, struct {
		pkg     *ownerTrustedWindowsPreparedPackage
		process *ownerTrustedWindowsPendingProcess
	}{p, pending})
}

func runOwnerTrustedWindowsPackageEntry(ctx context.Context, args []string) error {
	c, ok := parseOwnerTrustedWindowsEntry(args)
	if !ok || ctx == nil || ctx.Err() != nil {
		return errAgentConfirmedRecord
	}
	in, err := ownerTrustedWindowsOpenPipe(c.input, true)
	if err != nil {
		return errAgentConfirmedRecord
	}
	defer in.Close()
	out, err := ownerTrustedWindowsOpenPipe(c.output, false)
	if err != nil {
		return errAgentConfirmedRecord
	}
	defer out.Close()
	systemRoot, err := ownerTrustedWindowsSystemRoot()
	if err != nil {
		return errOwnerTrustedWindowsProcess
	}
	work, cancel := context.WithTimeout(ctx, 2*time.Minute)
	p, err := prepareOwnerTrustedWindowsPackage(work, c.archive, c.attempt)
	preparedInTime := work.Err() == nil
	cancel()
	if err != nil || p == nil || !preparedInTime || ctx.Err() != nil {
		if p != nil {
			_ = p.close()
		}
		return errOwnerTrustedWindowsPackage
	}
	releasePackage := true
	defer func() {
		if releasePackage {
			_ = p.close()
		}
	}()
	emit := func(sequence int, phase string, r ownerTrustedWindowsProcessResult, probe bool) error {
		record := ownerTrustedWindowsOutput{ownerTrustedWindowsOutputContract, sequence, phase, c.componentRef, c.componentDigest, probe, r.started, r.exited, r.jobEmpty, r.exitCode}
		raw, err := json.Marshal(record)
		if err != nil || len(raw) > 4095 {
			return errAgentConfirmedRecord
		}
		deadline, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		return ownerTrustedWindowsWritePipe(deadline, out, append(raw, '\n'))
	}
	settle := func(result ownerTrustedWindowsProcessResult, report bool) {
		// Retain exact process and package handles on uncertainty; no new
		// launch. The controller owns outer process quarantine, including
		// cancellation or output loss. A local settlement is not GitHub cleanup.
		for result.pending != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
			if ctx.Err() != nil {
				break
			}
			var settleErr error
			result, settleErr = result.pending.settle()
			if result.pending == nil && report && settleErr == nil && result.exited && result.jobEmpty {
				_ = emit(3, "local_quarantine_settled", result, false)
			}
		}
		if result.pending != nil {
			releasePackage = false
			retainOwnerTrustedWindowsQuarantine(p, result.pending)
		}
	}
	listener := filepath.Join(p.runnerDir, "bin", "Runner.Listener.exe")
	env, err := ownerTrustedWindowsRunnerEnvironment(p, c.trustedPath, systemRoot, "")
	if err != nil {
		return errOwnerTrustedWindowsProcess
	}
	// Confirm the exact native listener can start and terminate before READY,
	// without any JIT or ambient environment. No JIT read on probe refusal.
	probeCtx, stopProbe := context.WithTimeout(ctx, 5*time.Second)
	probeDeadline, _ := probeCtx.Deadline()
	probe, err := runOwnerTrustedWindowsOwnedProcess(probeCtx, probeDeadline, listener, p.runnerDir, []string{"--version"}, env)
	stopProbe()
	if err != nil || !probe.started || !probe.exited || !probe.jobEmpty || probe.forcedCleanup || probe.pending != nil || ctx.Err() != nil {
		settle(probe, false)
		return errOwnerTrustedWindowsProcess
	}
	if emit(1, "prepared", ownerTrustedWindowsProcessResult{exitCode: -1}, false) != nil {
		return errAgentConfirmedRecord
	}
	handoffCtx, stopHandoff := context.WithTimeout(ctx, 2*time.Minute)
	raw, err := ownerTrustedWindowsReadPipe(handoffCtx, in)
	stopHandoff()
	if err != nil || ctx.Err() != nil {
		_ = emit(2, "local_refused", ownerTrustedWindowsProcessResult{exitCode: -1}, false)
		return errAgentConfirmedRecord
	}
	defer clear(raw)
	var envelope dynamicProviderEnvelope
	if decodeAgentObject(raw, &envelope, "server_managed_handoff", "protocol_version", "task_id", "lease_id", "provider_config", "operation", "input") != nil {
		_ = emit(2, "local_refused", ownerTrustedWindowsProcessResult{exitCode: -1}, false)
		return errAgentConfirmedRecord
	}
	launch, err := parseAgentConfirmedForProfile(envelope, time.Now(), nativeRunnerWindows)
	if err != nil || launch.componentRef != c.componentRef || launch.componentDigest != c.componentDigest || ctx.Err() != nil {
		_ = emit(2, "local_refused", ownerTrustedWindowsProcessResult{exitCode: -1}, false)
		return errAgentConfirmedRecord
	}
	env, err = ownerTrustedWindowsRunnerEnvironment(p, c.trustedPath, systemRoot, launch.encodedJIT)
	if err != nil {
		_ = emit(2, "local_refused", ownerTrustedWindowsProcessResult{exitCode: -1}, false)
		return errOwnerTrustedWindowsProcess
	}
	deadline := time.Now().Add(time.Duration(launch.request.TimeoutSeconds) * time.Second)
	if launch.expires.Before(deadline) {
		deadline = launch.expires
	}
	runCtx, stopRun := context.WithDeadline(ctx, deadline)
	// Pinned Runner.Listener consumes/removes its JIT variable. Never use
	// argv, stdout, stderr or an inherited environment for that credential.
	result, runErr := runOwnerTrustedWindowsOwnedProcess(runCtx, launch.ackDeadline, listener, p.runnerDir, []string{"run"}, env)
	stopRun()
	clear(env)
	launch.encodedJIT = ""
	phase := "local_refused"
	if result.pending != nil {
		phase = "local_cleanup_unknown"
	} else if result.started && result.exited && result.jobEmpty && !result.forcedCleanup {
		phase = "local_process_exited"
	}
	reportErr := emit(2, phase, result, false)
	if result.pending != nil {
		settle(result, true)
		return errOwnerTrustedWindowsProcess
	}
	if runErr != nil || reportErr != nil || phase != "local_process_exited" {
		return errOwnerTrustedWindowsProcess
	}
	return nil
}
