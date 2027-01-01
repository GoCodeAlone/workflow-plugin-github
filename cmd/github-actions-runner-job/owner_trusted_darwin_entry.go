//go:build darwin && arm64

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// This explicit package entry is callable only by the reviewed owner-bound
// native execution path. The agent must independently verify the signed
// package/complete bundle, scope and canonical lease; argv and READY are
// compatibility/observation, never authorization.
const ownerTrustedDarwinOutputContract = "github.runner-native-owner-output.v1"
const ownerTrustedDarwinComponentRef = "provider://workflow-plugin-github/owner-trusted-darwin-runner-job"

type ownerTrustedDarwinEntryConfig struct {
	archive, attempt, trustedPath, componentRef, componentDigest string
}

func parseOwnerTrustedDarwinEntry(args []string) (ownerTrustedDarwinEntryConfig, bool) {
	names := []string{"--archive", "--attempt-dir", "--trusted-path", "--component-ref", "--component-digest"}
	if len(args) != 2*len(names) {
		return ownerTrustedDarwinEntryConfig{}, false
	}
	for i, name := range names {
		if args[2*i] != name || args[2*i+1] == "" || len(args[2*i+1]) > 4096 || strings.ContainsAny(args[2*i+1], "\x00\r\n") {
			return ownerTrustedDarwinEntryConfig{}, false
		}
	}
	if args[7] != ownerTrustedDarwinComponentRef || !strings.HasPrefix(args[9], "sha256:") || !managedHex(strings.TrimPrefix(args[9], "sha256:"), 64) {
		return ownerTrustedDarwinEntryConfig{}, false
	}
	return ownerTrustedDarwinEntryConfig{archive: args[1], attempt: args[3], trustedPath: args[5], componentRef: args[7], componentDigest: args[9]}, true
}

type ownerTrustedDarwinOutput struct {
	Contract        string `json:"contract"`
	Sequence        int    `json:"sequence"`
	Phase           string `json:"phase"`
	ComponentRef    string `json:"component_ref"`
	ComponentDigest string `json:"component_digest"`
	Probe           bool   `json:"probe"`
	Started         bool   `json:"started"`
	Exited          bool   `json:"exited"`
	GroupEmpty      bool   `json:"group_empty"`
	ExitCode        int    `json:"exit_code"`
}

type ownerTrustedDarwinPrepare func(context.Context, string, string, string, string, string) (*ownerTrustedDarwinListener, error)
type ownerTrustedDarwinProbe func(*ownerTrustedDarwinListener, context.Context) (ownerTrustedDarwinProcessResult, error)

func runOwnerTrustedDarwinPackageEntry(ctx context.Context, args []string, in, out *os.File) error {
	// Broken observer pipes must be reported as uncertainty, not terminate
	// the process and lose its still-owned child. Native mode only.
	signal.Ignore(syscall.SIGPIPE)
	return runOwnerTrustedDarwinPackageEntryPrepared(ctx, args, in, out, prepareOwnerTrustedDarwinPackageListener)
}

func runOwnerTrustedDarwinPackageEntryPrepared(ctx context.Context, args []string, in, out *os.File, prepare ownerTrustedDarwinPrepare) error {
	return runOwnerTrustedDarwinPackageEntryWithProbe(ctx, args, in, out, prepare, (*ownerTrustedDarwinListener).probe)
}

// The probe callback is private for actual owned-child observation refusal
// fixtures. The production entry always invokes the real listener probe.
func runOwnerTrustedDarwinPackageEntryWithProbe(ctx context.Context, args []string, in, out *os.File, prepare ownerTrustedDarwinPrepare, probe ownerTrustedDarwinProbe) error {
	c, ok := parseOwnerTrustedDarwinEntry(args)
	if !ok || ctx == nil || ctx.Err() != nil || prepare == nil || probe == nil {
		return errAgentConfirmedRecord
	}
	input, inputOK := ownerTrustedDarwinPipe(in, unix.O_RDONLY)
	output, outputOK := ownerTrustedDarwinPipe(out, unix.O_WRONLY)
	if !inputOK || !outputOK || input.fd == output.fd || (input.dev == output.dev && input.ino == output.ino) {
		return errAgentConfirmedRecord
	}
	// Both endpoints are now scoped to this explicit native role. XNU
	// anonymous pipe fstat inode describes the endpoint, not necessarily
	// the pair: the trusted controller must create two separate pipes and
	// transfer only these designated ends. Distinct endpoint metadata is
	// not proof of independent pipe pairs. The owning os.Files remain
	// exclusively held until close, with no concurrent reader or mutation.
	defer in.Close()
	defer out.Close()
	if unix.SetNonblock(input.fd, true) != nil || unix.SetNonblock(output.fd, true) != nil {
		return errAgentConfirmedRecord
	}
	work, stop := context.WithTimeout(ctx, 2*time.Minute)
	listener, prepareErr := prepare(work, c.archive, c.attempt, c.trustedPath, c.componentRef, c.componentDigest)
	preparedInTime := work.Err() == nil
	stop()
	if prepareErr != nil || listener == nil || !preparedInTime || ctx.Err() != nil || listener.config.ComponentRef != c.componentRef || listener.config.ComponentDigest != c.componentDigest {
		return errOwnerTrustedDarwinPackage
	}
	emit := func(sequence int, phase string, r ownerTrustedDarwinProcessResult) error {
		return ownerTrustedDarwinEmit(ctx, output.fd, c, sequence, phase, r)
	}
	// Retain the exact listener/command on uncertainty; no new handoff or
	// start is allowed. Before READY there is no sequence-1 refusal frame:
	// like Windows, keep local custody until cleanup-only settlement or
	// owner cancellation, without manufacturing READY/ordinary completion.
	settle := func(result ownerTrustedDarwinProcessResult, report bool) {
		for result.pending != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			resolved, _ := listener.reconcile(ctx)
			if resolved.started && resolved.exited && resolved.groupEmpty && resolved.pending == nil {
				if report {
					_ = emit(3, "local_quarantine_settled", resolved)
				}
				return
			}
			result = resolved
		}
	}
	probeResult, probeErr := probe(listener, ctx)
	if probeErr != nil || !listener.probeReady.Load() || ctx.Err() != nil {
		settle(probeResult, false)
		return errOwnerTrustedDarwinProcess
	}
	// Only this boundary permits the controller to acquire/acknowledge the
	// canonical JIT. Nothing reads or spends that credential before READY.
	if err := emit(1, "prepared", ownerTrustedDarwinProcessResult{exitCode: -1}); err != nil || ctx.Err() != nil {
		return errAgentConfirmedRecord
	}
	handoffCtx, stopHandoff := context.WithTimeout(ctx, 2*time.Minute)
	raw, err := ownerTrustedDarwinReadPipe(handoffCtx, input.fd)
	stopHandoff()
	if err != nil || ctx.Err() != nil {
		_ = emit(2, "local_refused", ownerTrustedDarwinProcessResult{exitCode: -1})
		return errAgentConfirmedRecord
	}
	result, runErr := listener.run(ctx, raw)
	if !result.started {
		result.exitCode = -1
	}
	phase := "local_refused"
	switch {
	case result.pending != nil:
		phase = "local_cleanup_unknown"
	case result.started && result.exited && result.groupEmpty && !result.probe:
		phase = "local_process_exited"
	}
	reportErr := emit(2, phase, result)
	if result.pending == nil {
		if runErr != nil || reportErr != nil || phase != "local_process_exited" {
			return errOwnerTrustedDarwinProcess
		}
		return nil
	}
	// A returned error alone would drop the still-owned child. Retain and
	// observe that same local custody; this is never GitHub removal or
	// authority to release the attempt. Cancellation is not cleanup.
	settle(result, true)
	return errOwnerTrustedDarwinProcess
}

// READY is a live observation, not a terminal cleanup report. The parent
// cancellation remains authoritative during its bounded publication. A
// concurrent cancellation after a write can still leave bytes on the pipe;
// the controller must independently recheck its own context/custody.
func ownerTrustedDarwinEmit(ctx context.Context, fd int, c ownerTrustedDarwinEntryConfig, sequence int, phase string, r ownerTrustedDarwinProcessResult) error {
	record := ownerTrustedDarwinOutput{
		Contract: ownerTrustedDarwinOutputContract, Sequence: sequence, Phase: phase,
		ComponentRef: c.componentRef, ComponentDigest: c.componentDigest, Probe: r.probe,
		Started: r.started, Exited: r.exited, GroupEmpty: r.groupEmpty, ExitCode: r.exitCode,
	}
	data, err := json.Marshal(record)
	if err != nil || len(data) > 4095 {
		return errAgentConfirmedRecord
	}
	reportParent := ctx
	if sequence != 1 {
		reportParent = context.WithoutCancel(ctx)
	}
	reportCtx, cancel := context.WithTimeout(reportParent, 5*time.Second)
	defer cancel()
	if err := ownerTrustedDarwinWritePipe(reportCtx, fd, append(data, '\n')); err != nil {
		return err
	}
	if sequence == 1 && ctx.Err() != nil {
		return errAgentConfirmedRecord
	}
	return nil
}

type ownerTrustedDarwinPipeIdentity struct {
	fd  int
	dev int32
	ino uint64
}

func ownerTrustedDarwinPipe(file *os.File, access int) (ownerTrustedDarwinPipeIdentity, bool) {
	var identity ownerTrustedDarwinPipeIdentity
	if file == nil {
		return identity, false
	}
	raw, err := file.SyscallConn()
	if err != nil {
		return identity, false
	}
	valid := false
	// Control does not use os.File.Fd(), which can change a pollable file
	// to blocking mode. Inspection has no descriptor mutation. The caller
	// owns this os.File exclusively and keeps it open until close.
	err = raw.Control(func(fd uintptr) {
		var st unix.Stat_t
		flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		if err != nil || unix.Fstat(int(fd), &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO ||
			flags&unix.O_ACCMODE != access || st.Ino == 0 {
			return
		}
		identity = ownerTrustedDarwinPipeIdentity{fd: int(fd), dev: st.Dev, ino: st.Ino}
		valid = true
	})
	return identity, err == nil && valid
}

func ownerTrustedDarwinPoll(ctx context.Context, fd int, events int16) error {
	for ctx.Err() == nil {
		fds := []unix.PollFd{{Fd: int32(fd), Events: events}}
		n, err := unix.Poll(fds, 50)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil || n < 0 || fds[0].Revents&unix.POLLNVAL != 0 {
			return errAgentConfirmedRecord
		}
		if n == 0 {
			continue
		}
		if fds[0].Revents&events != 0 || fds[0].Revents&(unix.POLLHUP|unix.POLLERR) != 0 {
			return nil
		}
	}
	return errAgentConfirmedRecord
}

func ownerTrustedDarwinReadPipe(ctx context.Context, fd int) ([]byte, error) {
	var data []byte
	var buf [4096]byte
	for ctx.Err() == nil {
		if err := ownerTrustedDarwinPoll(ctx, fd, unix.POLLIN); err != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, errAgentConfirmedRecord
		}
		n, err := unix.Read(fd, buf[:])
		if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
			continue
		}
		if err != nil || n < 0 || n > maxAgentConfirmedRecord-len(data) {
			return nil, errAgentConfirmedRecord
		}
		if n == 0 {
			if len(data) == 0 || ctx.Err() != nil {
				return nil, errAgentConfirmedRecord
			}
			return data, nil // only actual EOF, never HUP alone
		}
		data = append(data, buf[:n]...)
	}
	return nil, errAgentConfirmedRecord
}

func ownerTrustedDarwinWritePipe(ctx context.Context, fd int, data []byte) error {
	if len(data) == 0 || len(data) > 4096 {
		return errAgentConfirmedRecord
	}
	for len(data) != 0 && ctx.Err() == nil {
		if err := ownerTrustedDarwinPoll(ctx, fd, unix.POLLOUT); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return errAgentConfirmedRecord
		}
		n, err := unix.Write(fd, data)
		if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
			continue
		}
		if err != nil || n <= 0 || n > len(data) {
			return errAgentConfirmedRecord
		}
		data = data[n:]
	}
	if len(data) != 0 || ctx.Err() != nil {
		return io.ErrShortWrite
	}
	return nil
}
