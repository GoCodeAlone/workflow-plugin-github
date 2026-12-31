//go:build windows && amd64

package main

import (
	"context"
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf16"
	"unsafe"

	"golang.org/x/sys/windows"
)

var errOwnerTrustedWindowsProcess = errors.New("owner-trusted Windows runner process custody unknown")

// Native owner-only helper. The caller must hold a verified executable and
// workspace and supply only its fixed private command/environment. This does
// not authorize any workload or prove a remote runner is removed.
type ownerTrustedWindowsProcessResult struct {
	started, exited, jobEmpty, forcedCleanup bool
	exitCode                                 int64
	pending                                  *ownerTrustedWindowsPendingProcess
}

// Keep exact kernel handles rather than numeric process IDs. An unsettled
// lifetime must stay reachable in the package owner's quarantine. No retry,
// handle inheritance, or unscoped process enumeration is permitted.
type ownerTrustedWindowsPendingProcess struct {
	job, process, thread    windows.Handle
	assigned, forcedCleanup bool
}

func (*ownerTrustedWindowsPendingProcess) String() string { return "[native process custody retained]" }
func (*ownerTrustedWindowsPendingProcess) GoString() string {
	return "[native process custody retained]"
}

// JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, Win32 ABI (4 LARGE_INTEGERs,
// 4 DWORDs). x/sys exposes the information-class constant, not this struct.
type ownerTrustedWindowsJobAccounting struct {
	totalUserTime, totalKernelTime, periodUserTime, periodKernelTime           int64
	totalPageFaults, totalProcesses, activeProcesses, totalTerminatedProcesses uint32
}

func ownerTrustedWindowsActiveProcesses(job windows.Handle) (uint32, error) {
	var info ownerTrustedWindowsJobAccounting
	var n uint32
	err := windows.QueryInformationJobObject(job, windows.JobObjectBasicAccountingInformation, uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), &n)
	if err != nil || n != uint32(unsafe.Sizeof(info)) {
		return 0, errOwnerTrustedWindowsProcess
	}
	return info.activeProcesses, nil
}

// Construct an explicit sorted, double-NUL-terminated environment, never
// inherit the parent's environment. Reject case aliases and drive variables.
func ownerTrustedWindowsEnvironment(values []string) ([]uint16, error) {
	if len(values) == 0 {
		return nil, errOwnerTrustedWindowsProcess
	}
	seen := map[string]bool{}
	sorted := append([]string(nil), values...)
	for _, value := range sorted {
		name, _, ok := strings.Cut(value, "=")
		if !ok || name == "" || strings.ContainsRune(value, 0) || strings.TrimSpace(name) != name {
			return nil, errOwnerTrustedWindowsProcess
		}
		for i, c := range name {
			if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' || (i > 0 && c >= '0' && c <= '9')) {
				return nil, errOwnerTrustedWindowsProcess
			}
		}
		key := strings.ToUpper(name)
		if seen[key] {
			return nil, errOwnerTrustedWindowsProcess
		}
		seen[key] = true
	}
	sort.Slice(sorted, func(i, j int) bool { return strings.ToUpper(sorted[i]) < strings.ToUpper(sorted[j]) })
	var block []uint16
	for _, value := range sorted {
		block = append(block, utf16.Encode([]rune(value))...)
		block = append(block, 0)
	}
	block = append(block, 0)
	if len(block) > 32767 {
		return nil, errOwnerTrustedWindowsProcess
	}
	return block, nil
}

func runOwnerTrustedWindowsOwnedProcess(ctx context.Context, startBefore time.Time, executable, dir string, args, env []string) (ownerTrustedWindowsProcessResult, error) {
	refused := ownerTrustedWindowsProcessResult{exitCode: -1}
	if ctx == nil || ctx.Err() != nil || startBefore.IsZero() || !time.Now().Before(startBefore) {
		return refused, errOwnerTrustedWindowsProcess
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > maxRunnerJobTimeout {
		return refused, errOwnerTrustedWindowsProcess
	}
	for _, p := range []string{executable, dir} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p || strings.ContainsAny(p, "\x00\r\n\"") {
			return refused, errOwnerTrustedWindowsProcess
		}
	}
	app, err := windows.UTF16PtrFromString(executable)
	if err != nil {
		return refused, errOwnerTrustedWindowsProcess
	}
	cwd, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return refused, errOwnerTrustedWindowsProcess
	}
	line, err := windows.UTF16FromString(windows.ComposeCommandLine(append([]string{executable}, args...)))
	if err != nil || len(line) > 32767 {
		return refused, errOwnerTrustedWindowsProcess
	}
	block, err := ownerTrustedWindowsEnvironment(env)
	if err != nil {
		return refused, err
	}
	defer clear(block)
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return refused, errOwnerTrustedWindowsProcess
	}
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		_ = windows.CloseHandle(job)
		return refused, errOwnerTrustedWindowsProcess
	}
	var pi windows.ProcessInformation
	si := windows.StartupInfo{Cb: uint32(unsafe.Sizeof(windows.StartupInfo{}))}
	if ctx.Err() != nil || !time.Now().Before(startBefore) || windows.CreateProcess(app, &line[0], nil, nil, false, windows.CREATE_SUSPENDED|windows.CREATE_UNICODE_ENVIRONMENT|windows.CREATE_NO_WINDOW, &block[0], cwd, &si, &pi) != nil {
		_ = windows.CloseHandle(job)
		return refused, errOwnerTrustedWindowsProcess
	}
	clear(block)
	p := &ownerTrustedWindowsPendingProcess{job: job, process: pi.Process, thread: pi.Thread}
	// Exact suspended process handle returned by CreateProcess. Do not
	// resume until assign succeeded; on failure terminate this direct child
	// before releasing any custody, not a PID or another process group.
	if windows.AssignProcessToJobObject(job, pi.Process) != nil {
		result, _ := p.settle()
		return result, errOwnerTrustedWindowsProcess
	}
	p.assigned = true
	if ctx.Err() != nil || !time.Now().Before(startBefore) {
		result, _ := p.settle()
		return result, errOwnerTrustedWindowsProcess
	}
	count, err := windows.ResumeThread(pi.Thread)
	if err != nil || count != 1 {
		result, _ := p.settle()
		return result, errOwnerTrustedWindowsProcess
	}
	normal := ownerTrustedWindowsWait(ctx, pi.Process)
	var naturalContext context.Context
	if normal && ctx.Err() == nil {
		naturalContext = ctx
	}
	result, settleErr := p.settleAfterWait(naturalContext)
	if !normal || ctx.Err() != nil || settleErr != nil || result.exitCode != 0 || result.forcedCleanup {
		return result, errOwnerTrustedWindowsProcess
	}
	return result, nil
}

func ownerTrustedWindowsWait(ctx context.Context, process windows.Handle) bool {
	for ctx.Err() == nil {
		event, err := windows.WaitForSingleObject(process, 25)
		if err != nil {
			return false
		}
		if event == windows.WAIT_OBJECT_0 {
			return true
		}
		if event != uint32(windows.WAIT_TIMEOUT) {
			return false
		}
	}
	return false
}

// Cleanup is bounded separately from the expired workload context. The
// returned pending object retains handles on unknown; no caller may replay
// launch. A successful exit requires positive exact handle and job-empty
// observations, never just successful termination request or close.
func (p *ownerTrustedWindowsPendingProcess) settle() (ownerTrustedWindowsProcessResult, error) {
	return p.settleAfterWait(nil)
}

// Only a successful exact direct-process wait may allow a short natural
// JobObject accounting settlement. The signaled process handle and job
// active-count need not be observed atomically; a nonzero active count
// must never be treated as empty. No grace on cancellation/unknown start,
// and this short grace consumes the existing cleanup deadline.
func ownerTrustedWindowsNaturalJobAccounting(cleanup, normal context.Context, active uint32, query func() (uint32, error)) (uint32, error) {
	grace, cancel := context.WithTimeout(cleanup, 500*time.Millisecond)
	defer cancel()
	for active != 0 && grace.Err() == nil && normal.Err() == nil {
		select {
		case <-normal.Done():
			return active, nil
		case <-grace.Done():
			return active, nil
		case <-time.After(25 * time.Millisecond):
		}
		if grace.Err() != nil || normal.Err() != nil {
			return active, nil
		}
		var err error
		active, err = query()
		if err != nil {
			return active, err
		}
	}
	return active, nil
}

func (p *ownerTrustedWindowsPendingProcess) settleAfterWait(naturalContext context.Context) (ownerTrustedWindowsProcessResult, error) {
	result := ownerTrustedWindowsProcessResult{started: true, exitCode: -1, pending: p}
	if p == nil || p.process == 0 || p.job == 0 {
		return result, errOwnerTrustedWindowsProcess
	}
	result.forcedCleanup = p.forcedCleanup
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if p.assigned {
		active, err := ownerTrustedWindowsActiveProcesses(p.job)
		if err == nil && active != 0 && naturalContext != nil && naturalContext.Err() == nil {
			active, err = ownerTrustedWindowsNaturalJobAccounting(ctx, naturalContext, active, func() (uint32, error) { return ownerTrustedWindowsActiveProcesses(p.job) })
		}
		if err != nil || active != 0 {
			p.forcedCleanup = true
			result.forcedCleanup = true
			if windows.TerminateJobObject(p.job, 1) != nil {
				return result, errOwnerTrustedWindowsProcess
			}
		}
	} else {
		event, err := windows.WaitForSingleObject(p.process, 0)
		if err != nil {
			return result, errOwnerTrustedWindowsProcess
		}
		if event == uint32(windows.WAIT_TIMEOUT) {
			p.forcedCleanup = true
			result.forcedCleanup = true
			if windows.TerminateProcess(p.process, 1) != nil {
				return result, errOwnerTrustedWindowsProcess
			}
		}
		if event != uint32(windows.WAIT_TIMEOUT) && event != windows.WAIT_OBJECT_0 {
			return result, errOwnerTrustedWindowsProcess
		}
	}
	if !ownerTrustedWindowsWait(ctx, p.process) {
		return result, errOwnerTrustedWindowsProcess
	}
	var code uint32
	if windows.GetExitCodeProcess(p.process, &code) != nil {
		return result, errOwnerTrustedWindowsProcess
	}
	result.exited = true
	result.exitCode = int64(code)
	for ctx.Err() == nil {
		active, err := ownerTrustedWindowsActiveProcesses(p.job)
		if err != nil {
			return result, errOwnerTrustedWindowsProcess
		}
		if active == 0 {
			result.jobEmpty = true
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	if !result.jobEmpty {
		return result, errOwnerTrustedWindowsProcess
	}
	// Terminal proof is established. Close each exact handle once; an
	// unsuccessful CloseHandle is not a permission to retry numeric handles.
	failed := false
	for _, handle := range []windows.Handle{p.thread, p.process, p.job} {
		if handle != 0 && windows.CloseHandle(handle) != nil {
			failed = true
		}
	}
	p.thread, p.process, p.job = 0, 0, 0
	result.pending = nil
	if failed {
		return result, errOwnerTrustedWindowsProcess
	}
	return result, nil
}
