//go:build darwin && arm64

package main

import (
	"context"
	"crypto/sha256"
	"debug/macho"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// ownerTrustedDarwinProcessResult is only an observation of this cooperating
// owner's direct child and its process group. It is not a sandbox, nor proof
// that an arbitrary native workload cannot leave the group.
type ownerTrustedDarwinProcessResult struct {
	started, exited, groupEmpty bool
	probe                       bool
	exitCode                    int
	custodyStage                string
	pending                     *ownerTrustedDarwinPendingChild
}

var errOwnerTrustedDarwinProcess = errors.New("owner-trusted native runner custody unknown")

// XNU's SZOMB is the exited direct child awaiting its parent's collection.
const ownerTrustedDarwinZombie = 5

// The caller must own the fresh, independently verified runner distribution
// and private attempt HOME/TMPDIR, and must bind its signed package and JIT
// handoff before entering this function. Never accept a workload command,
// environment or path in place of those constructor-owned values.
func runOwnerTrustedDarwinRunner(ctx context.Context, startBefore time.Time, runnerDir, home, temp, trustedPath, listenerDigest, jit string) (ownerTrustedDarwinProcessResult, error) {
	cmd, err := ownerTrustedDarwinRunnerCommand(runnerDir, home, temp, trustedPath, listenerDigest, jit)
	if err != nil {
		return ownerTrustedDarwinProcessResult{}, err
	}
	if startBefore.IsZero() || !time.Now().Before(startBefore) {
		return ownerTrustedDarwinProcessResult{}, errOwnerTrustedDarwinProcess
	}
	return runOwnerTrustedDarwinChildBefore(ctx, cmd, startBefore)
}

func ownerTrustedDarwinRunnerCommand(runnerDir, home, temp, trustedPath, listenerDigest, jit string) (*exec.Cmd, error) {
	if jit == "" || len(jit) > maxAgentConfirmedRecord || strings.ContainsRune(jit, 0) {
		return nil, errOwnerTrustedDarwinProcess
	}
	cmd, err := ownerTrustedDarwinListenerCommand(runnerDir, home, temp, trustedPath, listenerDigest)
	if err != nil {
		return nil, err
	}
	// The pinned official Runner.Listener consumes/removes this input variable
	// before spawning a worker. Keep the credential out of argv, logs and any
	// ambient environment. This is owner-trusted, not same-UID secret isolation.
	cmd.Args = []string{cmd.Path, "run"}
	cmd.Env = append(cmd.Env, "ACTIONS_RUNNER_INPUT_JITCONFIG="+jit)
	return cmd, nil
}

func ownerTrustedDarwinProbeCommand(runnerDir, home, temp, trustedPath, listenerDigest string) (*exec.Cmd, error) {
	cmd, err := ownerTrustedDarwinListenerCommand(runnerDir, home, temp, trustedPath, listenerDigest)
	if err != nil {
		return nil, err
	}
	cmd.Args = []string{cmd.Path, "--version"}
	return cmd, nil
}

// Shared verification of the fixed native executable and owner-bound
// environment; the two callers select the only two trusted argument forms.
func ownerTrustedDarwinListenerCommand(runnerDir, home, temp, trustedPath, listenerDigest string) (*exec.Cmd, error) {
	if !managedHex(listenerDigest, 64) || trustedPath == "" {
		return nil, errOwnerTrustedDarwinProcess
	}
	for _, dir := range filepath.SplitList(trustedPath) {
		if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
			return nil, errOwnerTrustedDarwinProcess
		}
	}
	for _, dir := range []string{runnerDir, home, temp} {
		if !ownerTrustedDarwinDirectory(dir) {
			return nil, errOwnerTrustedDarwinProcess
		}
	}
	if runnerDir == home || runnerDir == temp || home == temp {
		return nil, errOwnerTrustedDarwinProcess
	}
	listener := filepath.Join(runnerDir, "bin", "Runner.Listener")
	if resolved, err := filepath.EvalSymlinks(listener); err != nil || resolved != listener {
		return nil, errOwnerTrustedDarwinProcess
	}
	if !ownerTrustedDarwinExecutable(listener, listenerDigest) {
		return nil, errOwnerTrustedDarwinProcess
	}
	cmd := exec.Command(listener)
	cmd.Dir = runnerDir
	cmd.Env = []string{"HOME=" + home, "TMPDIR=" + temp, "PATH=" + trustedPath}
	return cmd, nil
}

func ownerTrustedDarwinDirectory(path string) bool {
	if path == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return false
	}
	var stat unix.Stat_t
	return unix.Lstat(path, &stat) == nil && stat.Mode&unix.S_IFMT == unix.S_IFDIR &&
		stat.Mode&0777 == 0700 && stat.Uid == uint32(os.Geteuid()) && os.Geteuid() != 0
}

// Verify the direct executable in the already reviewed complete private
// distribution. The enclosing signed package/owner profile must independently
// bind the entire distribution, not only this listener executable.
func ownerTrustedDarwinExecutable(path, digest string) bool {
	const maxExecutable = 256 << 20
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	var before, after, named unix.Stat_t
	if unix.Fstat(fd, &before) != nil || before.Mode&unix.S_IFMT != unix.S_IFREG ||
		before.Mode&0100 == 0 || before.Mode&0022 != 0 || before.Uid != uint32(os.Geteuid()) ||
		before.Nlink != 1 || before.Size <= 0 || before.Size > maxExecutable {
		return false
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, maxExecutable+1))
	if err != nil || n != before.Size || hex.EncodeToString(h.Sum(nil)) != digest {
		return false
	}
	m, err := macho.NewFile(f)
	if err != nil || m.Cpu != macho.CpuArm64 || m.Type != macho.TypeExec {
		return false
	}
	return unix.Fstat(fd, &after) == nil && unix.Lstat(path, &named) == nil &&
		before.Dev == after.Dev && before.Ino == after.Ino && before.Size == after.Size &&
		before.Mtim == after.Mtim && before.Ctim == after.Ctim && before.Mode == after.Mode &&
		before.Uid == after.Uid && before.Nlink == after.Nlink &&
		after.Dev == named.Dev && after.Ino == named.Ino && after.Size == named.Size &&
		after.Mtim == named.Mtim && after.Ctim == named.Ctim && after.Mode == named.Mode &&
		after.Uid == named.Uid && after.Nlink == named.Nlink
}

// Do not use CommandContext or the ordinary runner's concurrent Wait: either
// could release the process identity before a group signal. This function is
// the sole owner of Start, group observation/signal and Wait. A failed
// observation fails closed; only the exact still-unreaped direct child can be
// signalled as fallback, never an unverified process group or a recycled PID.
func runOwnerTrustedDarwinChild(ctx context.Context, cmd *exec.Cmd) (ownerTrustedDarwinProcessResult, error) {
	return runOwnerTrustedDarwinChildBefore(ctx, cmd, time.Time{})
}

func runOwnerTrustedDarwinChildBefore(ctx context.Context, cmd *exec.Cmd, startBefore time.Time) (ownerTrustedDarwinProcessResult, error) {
	return runOwnerTrustedDarwinChildObserved(ctx, cmd, startBefore, ownerTrustedDarwinSystemObservations())
}

// Observation substitution is private and used only by the inert test to
// inject a refusal. The production path always uses the real Darwin queries.
type ownerTrustedDarwinObservations struct {
	leader func(int) (*unix.KinfoProc, bool)
	group  func(int, bool) bool
	wait   func(*exec.Cmd) error
}

func ownerTrustedDarwinSystemObservations() ownerTrustedDarwinObservations {
	return ownerTrustedDarwinObservations{leader: ownerTrustedDarwinLeader, group: ownerTrustedDarwinGroup, wait: func(cmd *exec.Cmd) error { return cmd.Wait() }}
}

// A started operation owns the direct child until its exact group and
// terminal exit are established. If that proof is missing, this handle
// survives the returned error, including an unreaped zombie that prevents
// PID reuse. The package supervisor must retain it and quarantine the
// attempt; process termination is NOT a substitute for canonical cleanup.
// It is never serialized or exposed in a receipt.
type ownerTrustedDarwinPendingChild struct {
	mu          sync.Mutex
	cmd         *exec.Cmd
	witness     *unix.KinfoProc
	waitInvoked bool
}

func (*ownerTrustedDarwinPendingChild) String() string   { return "[native child custody retained]" }
func (*ownerTrustedDarwinPendingChild) GoString() string { return "[native child custody retained]" }

func runOwnerTrustedDarwinChildObserved(ctx context.Context, cmd *exec.Cmd, startBefore time.Time, obs ownerTrustedDarwinObservations) (ownerTrustedDarwinProcessResult, error) {
	var result ownerTrustedDarwinProcessResult
	if ctx == nil || ctx.Err() != nil || cmd == nil || cmd.Process != nil || cmd.Cancel != nil || cmd.Stdin != nil || cmd.Stdout != nil || cmd.Stderr != nil || obs.leader == nil || obs.group == nil || obs.wait == nil {
		return result, errOwnerTrustedDarwinProcess
	}
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline || time.Until(deadline) > maxRunnerJobTimeout {
		return result, errOwnerTrustedDarwinProcess
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// GitHub owns job log capture. No local copying or credential-bearing
	// runner output; nil streams are connected to os.DevNull by os/exec.
	if ctx.Err() != nil || (!startBefore.IsZero() && !time.Now().Before(startBefore)) || cmd.Start() != nil {
		return result, errOwnerTrustedDarwinProcess
	}
	// Start has handed its environment to the OS; don't retain JIT in the
	// local quarantine handle or emit it via any command diagnostics.
	cmd.Env = nil
	pending := &ownerTrustedDarwinPendingChild{cmd: cmd}
	result.started, result.pending, result.exitCode = true, pending, -1
	witness, ok := obs.leader(cmd.Process.Pid)
	if !ok {
		// Without a witness, do not target a group. The direct still-owned
		// child alone may be terminated. Retain custody; do not reap/forget it.
		_ = cmd.Process.Kill()
		result.custodyStage = "initial_identity"
		return result, errOwnerTrustedDarwinProcess
	}
	pending.witness = witness
	normalExit := ownerTrustedDarwinWaitExit(ctx, cmd.Process.Pid, witness, obs.leader)
	cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	result, err := pending.settle(cleanup, obs)
	if !normalExit || ctx.Err() != nil || err != nil {
		if result.custodyStage == "" && !normalExit {
			result.custodyStage = "normal_exit_unconfirmed"
		}
		return result, errOwnerTrustedDarwinProcess
	}
	return result, nil
}

// settle is a cleanup-only operation on the exact retained direct child. It
// cannot start or replay a runner. It may obtain a missing initial witness
// because the PID still belongs to this unreaped child; any changed witness
// or unavailable group census retains custody without a group signal.
func (p *ownerTrustedDarwinPendingChild) settle(ctx context.Context, obs ownerTrustedDarwinObservations) (ownerTrustedDarwinProcessResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := ownerTrustedDarwinProcessResult{started: true, pending: p, exitCode: -1}
	if p.waitInvoked || ctx == nil || ctx.Err() != nil || obs.leader == nil || obs.group == nil || obs.wait == nil {
		return result, errOwnerTrustedDarwinProcess
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) > 5*time.Second {
		return result, errOwnerTrustedDarwinProcess
	}
	pid := p.cmd.Process.Pid
	current, confirmed := ownerTrustedDarwinObserveLeader(ctx, pid, p.witness, obs.leader)
	if confirmed && p.witness == nil {
		p.witness = current
	}
	if !confirmed || p.witness == nil || current.Proc.P_starttime != p.witness.Proc.P_starttime {
		result.custodyStage = "pre_signal_identity"
		_ = p.cmd.Process.Kill()
		return result, errOwnerTrustedDarwinProcess
	}
	if !obs.group(pid, false) || ctx.Err() != nil {
		result.custodyStage = "pre_signal_group"
		_ = p.cmd.Process.Kill()
		return result, errOwnerTrustedDarwinProcess
	}
	// A positively observed zombie-only group has no running member to
	// terminate. Darwin may refuse a group signal when only the unreaped
	// zombie remains. This is NOT an interpretation of a signal error as
	// success: require both exact zombie identity and positive sole-leader
	// census before omitting the otherwise-required group signal.
	alreadyTerminal := current.Proc.P_stat == ownerTrustedDarwinZombie && obs.group(pid, true)
	if ctx.Err() != nil {
		return result, errOwnerTrustedDarwinProcess
	}
	if !alreadyTerminal {
		// The leader has not been reaped, and its exact group is owner-checked.
		// Cooperating owner scope only; never signal a recycled group after Wait.
		err := unix.Kill(-pid, unix.SIGKILL)
		if err != nil && !errors.Is(err, unix.ESRCH) && !ownerTrustedDarwinSignalTerminal(ctx, pid, p.witness, err, obs) {
			result.custodyStage = "group_signal"
			_ = p.cmd.Process.Kill()
			return result, errOwnerTrustedDarwinProcess
		}
	}
	if !ownerTrustedDarwinWaitExit(ctx, pid, p.witness, obs.leader) {
		result.custodyStage = "terminal_identity"
		return result, errOwnerTrustedDarwinProcess
	}
	result.exited = true
	for ctx.Err() == nil {
		if obs.group(pid, true) {
			result.groupEmpty = true
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	if !result.groupEmpty {
		result.custodyStage = "terminal_group"
		// Even an exited leader remains unreaped while group custody is
		// uncertain. Do not manufacture cleanup or free its numeric identity.
		return result, errOwnerTrustedDarwinProcess
	}
	// Exact zombie plus owner group census established no other group
	// members before reaping. There are no output copier goroutines.
	// Invoking Wait is an irreversible local custody boundary. Even if it
	// returns unknown, the numeric leader may already have been released;
	// no later direct/group signal, observation or Wait is permitted.
	p.waitInvoked = true
	waitErr := obs.wait(p.cmd)
	if p.cmd.ProcessState == nil {
		result.custodyStage = "wait_state"
		result.groupEmpty = false
		result.exitCode = -1
		return result, errOwnerTrustedDarwinProcess
	}
	result.pending = nil
	result.exitCode = p.cmd.ProcessState.ExitCode()
	if waitErr != nil {
		return result, errOwnerTrustedDarwinProcess
	}
	return result, nil
}

// Darwin's process-group signal can return EPERM when the last running
// member becomes a zombie between the pre-signal observation and the syscall.
// The error never proves termination. Only a fresh exact unreaped witness
// and a positive sole-leader group census allow the existing terminal/reap
// checks to continue; every other failure retains custody.
func ownerTrustedDarwinSignalTerminal(ctx context.Context, pid int, witness *unix.KinfoProc, signalErr error, obs ownerTrustedDarwinObservations) bool {
	if !errors.Is(signalErr, unix.EPERM) || witness == nil || ctx == nil || ctx.Err() != nil || obs.leader == nil || obs.group == nil {
		return false
	}
	// The syscall and two scoped kernel queries are not an atomic snapshot.
	// Re-observe a transitioning exact child/census, never resend a signal
	// and never extend the caller's existing cleanup deadline. A known
	// identity mismatch (or a bounded missing witness) is still refusal.
	observation, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	for observation.Err() == nil {
		current, ok := ownerTrustedDarwinObserveLeader(observation, pid, witness, obs.leader)
		if !ok {
			return false
		}
		if current.Proc.P_stat == ownerTrustedDarwinZombie && obs.group(pid, true) {
			return observation.Err() == nil
		}
		select {
		case <-observation.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	return false
}

func ownerTrustedDarwinLeader(pid int) (*unix.KinfoProc, bool) {
	if pid <= 1 {
		return nil, false
	}
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || p == nil {
		return nil, false
	}
	if p.Proc.P_pid != int32(pid) || p.Eproc.Ppid != int32(os.Getpid()) ||
		p.Eproc.Pgid != int32(pid) || p.Eproc.Ucred.Uid != uint32(os.Geteuid()) ||
		p.Proc.P_starttime.Sec <= 0 {
		return p, false
	}
	return p, true
}

// A scoped kernel census may temporarily omit an exact still-unreaped child
// during its live-to-zombie transition. Retry missing observations only, with
// the original outer deadline and a separate short consecutive-missing cap.
// A known identity mismatch is not transient and never authorizes a signal.
func ownerTrustedDarwinObserveLeader(ctx context.Context, pid int, witness *unix.KinfoProc, leader func(int) (*unix.KinfoProc, bool)) (*unix.KinfoProc, bool) {
	missing, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	for missing.Err() == nil {
		p, ok := leader(pid)
		if missing.Err() != nil {
			return nil, false
		}
		if p != nil {
			if !ok || (witness != nil && p.Proc.P_starttime != witness.Proc.P_starttime) {
				return nil, false
			}
			return p, true
		}
		select {
		case <-missing.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	return nil, false
}

func ownerTrustedDarwinWaitExit(ctx context.Context, pid int, witness *unix.KinfoProc, leader func(int) (*unix.KinfoProc, bool)) bool {
	// XNU defines SZOMB = 5: awaiting collection by parent. kern.proc.pid
	// includes zombies. A missing observation is never interpreted as exit.
	for ctx.Err() == nil {
		p, ok := ownerTrustedDarwinObserveLeader(ctx, pid, witness, leader)
		if !ok {
			return false
		}
		if p.Proc.P_stat == ownerTrustedDarwinZombie {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(25 * time.Millisecond):
		}
	}
	return false
}

// The exact group query is scoped, never a host-wide process census. On
// terminal observation the only permitted residual is the held direct leader;
// it has already been observed as a zombie and is reaped immediately afterward.
func ownerTrustedDarwinGroup(pid int, leaderOnly bool) bool {
	if pid <= 1 {
		return false
	}
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
	if err != nil {
		return false
	}
	leaderFound := false
	for _, p := range procs {
		if p.Proc.P_pid == int32(pid) {
			leaderFound = true
		}
		if p.Eproc.Pgid != int32(pid) || p.Eproc.Ucred.Uid != uint32(os.Geteuid()) || (leaderOnly && p.Proc.P_pid != int32(pid)) {
			return false
		}
	}
	return leaderFound
}

// ownerTrustedDarwinListenerConfig is supplied only by a verified native
// package launcher in the cooperating owner's fresh attempt workspace.
// The signature and complete archive binding are the launcher's independent
// responsibility. This is not selectable via task JSON, ambient env or the
// legacy protected entrypoint.
type ownerTrustedDarwinListenerConfig struct {
	RunnerDir, Home, Temp, TrustedPath, ListenerDigest string
	ComponentRef, ComponentDigest                      string
}

type ownerTrustedDarwinListener struct {
	config       ownerTrustedDarwinListenerConfig
	probeUsed    atomic.Bool
	probeReady   atomic.Bool
	used         atomic.Bool
	mu           sync.Mutex
	pending      *ownerTrustedDarwinPendingChild
	pendingProbe bool
}

func newOwnerTrustedDarwinListener(c ownerTrustedDarwinListenerConfig) *ownerTrustedDarwinListener {
	return &ownerTrustedDarwinListener{config: c}
}

// Retain every unknown probe or runner on the lifetime of the explicit
// listener object. The caller must retain this object in its owner quarantine;
// the listener itself rejects replay regardless of cleanup outcome.
func (l *ownerTrustedDarwinListener) retain(result ownerTrustedDarwinProcessResult) ownerTrustedDarwinProcessResult {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = result.pending
	l.pendingProbe = result.probe && result.pending != nil
	return result
}

// Probe the already verified native executable without a JIT before READY.
// A returned positive result is required; uncertain local custody is retained
// on the same listener, and no second probe is allowed.
func (l *ownerTrustedDarwinListener) probe(ctx context.Context) (ownerTrustedDarwinProcessResult, error) {
	return l.probeObserved(ctx, ownerTrustedDarwinSystemObservations())
}

func (l *ownerTrustedDarwinListener) probeObserved(ctx context.Context, obs ownerTrustedDarwinObservations) (ownerTrustedDarwinProcessResult, error) {
	if !l.probeUsed.CompareAndSwap(false, true) || ctx == nil || ctx.Err() != nil {
		return ownerTrustedDarwinProcessResult{}, errOwnerTrustedDarwinProcess
	}
	c := l.config
	cmd, err := ownerTrustedDarwinProbeCommand(c.RunnerDir, c.Home, c.Temp, c.TrustedPath, c.ListenerDigest)
	if err != nil {
		return ownerTrustedDarwinProcessResult{}, errOwnerTrustedDarwinProcess
	}
	work, stop := context.WithTimeout(ctx, 5*time.Second)
	deadline, _ := work.Deadline()
	result, err := runOwnerTrustedDarwinChildObserved(work, cmd, deadline, obs)
	inTime := ownerTrustedDarwinProbeInTime(work, deadline, time.Now())
	stop()
	result.probe = true
	l.retain(result)
	if err != nil || !inTime || ctx.Err() != nil || !result.started || !result.exited || !result.groupEmpty || result.exitCode != 0 || result.pending != nil {
		return result, errOwnerTrustedDarwinProcess
	}
	l.probeReady.Store(true)
	return result, nil
}

// A timer's cancellation delivery can lag the actual deadline. Check both
// the bounded context and the observed monotonic deadline before READY.
func ownerTrustedDarwinProbeInTime(ctx context.Context, deadline, observed time.Time) bool {
	return ctx.Err() == nil && observed.Before(deadline)
}

func (l *ownerTrustedDarwinListener) run(ctx context.Context, raw []byte) (ownerTrustedDarwinProcessResult, error) {
	c := l.config
	var refused ownerTrustedDarwinProcessResult
	if !l.used.CompareAndSwap(false, true) || ctx == nil || ctx.Err() != nil || len(raw) == 0 || len(raw) > maxAgentConfirmedRecord {
		return refused, errAgentConfirmedRecord
	}
	var envelope dynamicProviderEnvelope
	if json.Unmarshal(raw, &envelope) != nil {
		return refused, errAgentConfirmedRecord
	}
	launch, err := parseAgentConfirmedForMode(envelope, time.Now(), true)
	if err != nil || launch.componentRef != c.ComponentRef || launch.componentDigest != c.ComponentDigest {
		return refused, errAgentConfirmedRecord
	}
	// A handoff alone cannot establish preparation. Preserve the exact JIT
	// acknowledgement and lease expiry checks immediately before execution.
	if !l.probeReady.Load() || ctx.Err() != nil || !time.Now().Before(launch.ackDeadline) || !time.Now().Before(launch.expires) {
		return refused, errOwnerTrustedDarwinProcess
	}
	deadline := time.Now().Add(time.Duration(launch.request.TimeoutSeconds) * time.Second)
	if launch.expires.Before(deadline) {
		deadline = launch.expires
	}
	work, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	result, err := runOwnerTrustedDarwinRunner(work, launch.ackDeadline, c.RunnerDir, c.Home, c.Temp, c.TrustedPath, c.ListenerDigest, launch.encodedJIT)
	// A direct local process result is receipt-only. It never proves
	// GitHub job completion, runner removal or admission, which remain
	// independent canonical server observations before releasing custody.
	return l.retain(result), err
}

// reconcile is cleanup-only. A missing handle is not evidence of process
// absence. Even a locally reaped group still requires the independent
// canonical runner/workspace disposition before the owner leaves quarantine.
func (l *ownerTrustedDarwinListener) reconcile(ctx context.Context) (ownerTrustedDarwinProcessResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending == nil || ctx == nil || ctx.Err() != nil {
		return ownerTrustedDarwinProcessResult{}, errOwnerTrustedDarwinProcess
	}
	work, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	result, err := l.pending.settle(work, ownerTrustedDarwinSystemObservations())
	result.probe = l.pendingProbe
	l.pending = result.pending
	if l.pending == nil {
		l.pendingProbe = false
	}
	return result, err
}
