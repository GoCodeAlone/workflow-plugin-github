//go:build darwin && arm64

package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func ownerTrustedDarwinFixtureEntryArgs(archive, attempt string) []string {
	return []string{"--archive", archive, "--attempt-dir", attempt, "--trusted-path", "/usr/bin:/bin",
		"--component-ref", ownerTrustedDarwinComponentRef, "--component-digest", "sha256:" + strings.Repeat("a", 64)}
}

// Real owned OS pipes and production frame/parser path. The caller selects
// actual official preparation or an explicitly inert preparation callback;
// no test provides a JIT, starts a runner or asserts external authority.
func observeOwnerTrustedDarwinRefusal(t *testing.T, args []string, prepare ownerTrustedDarwinPrepare, holdEOF bool, afterReady ...func()) {
	t.Helper()
	in, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reader, out, err := os.Pipe()
	if err != nil {
		in.Close()
		writer.Close()
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute+10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runOwnerTrustedDarwinPackageEntryPrepared(ctx, args, in, out, prepare) }()
	joined := false
	defer func() {
		if !joined {
			cancel()
			_ = writer.Close()
			_ = reader.Close()
			<-done // external Go test timeout is the hard watchdog
		}
	}()
	scanner := bufio.NewScanner(reader)
	read := func() ownerTrustedDarwinOutput {
		t.Helper()
		var got ownerTrustedDarwinOutput
		if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &got) != nil {
			t.Fatal("missing exact native entry output")
		}
		return got
	}
	ready := read()
	if ready.Contract != ownerTrustedDarwinOutputContract || ready.Sequence != 1 || ready.Phase != "prepared" ||
		ready.ComponentRef != ownerTrustedDarwinComponentRef || ready.ComponentDigest != args[9] || ready.Started || ready.Exited || ready.GroupEmpty {
		t.Fatal("prepared output was not the exact non-authoritative observation")
	}
	for _, check := range afterReady {
		check()
	}
	if _, err := writer.Write([]byte("{}")); err != nil {
		t.Fatal(err)
	}
	if holdEOF {
		// The syntactically complete bytes do not end the handoff: the
		// owned writer remains open. Cancellation must not spend a JIT.
		cancel()
	} else if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	refused := read()
	if refused.Contract != ready.Contract || refused.Sequence != 2 || refused.Phase != "local_refused" ||
		refused.ComponentRef != ready.ComponentRef || refused.ComponentDigest != ready.ComponentDigest ||
		refused.Started || refused.Exited || refused.GroupEmpty || refused.ExitCode != -1 {
		t.Fatal("invalid or unclosed handoff became an observed runner")
	}
	err = <-done
	joined = true
	if err == nil || scanner.Scan() || scanner.Err() != nil {
		t.Fatal("refusal did not terminate with exact output EOF")
	}
}

// A real Darwin arm64 test executable at the private fixture listener path.
// Its TestMain observes the exact --version environment and writes a marker.
func newOwnerTrustedDarwinProbeFixture(t *testing.T, attempt, mode, componentRef, componentDigest string) *ownerTrustedDarwinListener {
	t.Helper()
	runner, home, temp := filepath.Join(attempt, "runner"), filepath.Join(attempt, "home"), filepath.Join(attempt, "temp")
	for _, dir := range []string{runner, filepath.Join(runner, "bin"), home, temp} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runner, "bin", "Runner.Listener"), data, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "native-probe-fixture"), []byte(mode), 0600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(data)
	return newOwnerTrustedDarwinListener(ownerTrustedDarwinListenerConfig{
		RunnerDir: runner, Home: home, Temp: temp, TrustedPath: "/usr/bin:/bin",
		ListenerDigest: hex.EncodeToString(digest[:]), ComponentRef: componentRef, ComponentDigest: componentDigest,
	})
}

func TestOwnerTrustedDarwinPackageEntry(t *testing.T) {
	for _, mode := range []string{"invalid_handoff_eof", "held_writer_cancel"} {
		t.Run(mode, func(t *testing.T) {
			root, attempt := nativeRunnerTestRoots(t)
			args := ownerTrustedDarwinFixtureEntryArgs(filepath.Join(root, "inert"), attempt)
			listener := newOwnerTrustedDarwinProbeFixture(t, attempt, "success", args[7], args[9])
			calls := 0
			prepare := func(_ context.Context, _, _, _, componentRef, componentDigest string) (*ownerTrustedDarwinListener, error) {
				calls++
				if componentRef != listener.config.ComponentRef || componentDigest != listener.config.ComponentDigest {
					return nil, errOwnerTrustedDarwinPackage
				}
				return listener, nil
			}
			observeOwnerTrustedDarwinRefusal(t, args, prepare, mode == "held_writer_cancel", func() {
				if data, err := os.ReadFile(filepath.Join(listener.config.Home, "native-probe-entered")); err != nil || string(data) != "entered" || !listener.probeReady.Load() {
					t.Fatal("READY preceded successful credential-free probe")
				}
			})
			if calls != 1 {
				t.Fatal("preparation was bypassed or replayed")
			}
			if result, err := listener.probe(context.Background()); err == nil || result.started {
				t.Fatal("probe replay started a child")
			}
		})
	}
	t.Run("wrong_order", func(t *testing.T) {
		args := ownerTrustedDarwinFixtureEntryArgs("/inert/archive", "/inert/attempt")
		args[0], args[2] = args[2], args[0]
		if _, ok := parseOwnerTrustedDarwinEntry(args); ok {
			t.Fatal("noncanonical entry argument order accepted")
		}
	})
	t.Run("foreign_component", func(t *testing.T) {
		args := ownerTrustedDarwinFixtureEntryArgs("/inert/archive", "/inert/attempt")
		args[7] = "provider://workflow-plugin-github/runtime-image"
		if _, ok := parseOwnerTrustedDarwinEntry(args); ok {
			t.Fatal("legacy component accepted as native")
		}
	})
	t.Run("regular_input", func(t *testing.T) {
		root, attempt := nativeRunnerTestRoots(t)
		in, err := os.Create(filepath.Join(root, "not-pipe"))
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		reader, out, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		defer out.Close()
		calls := 0
		inert := func(_ context.Context, _, _, _, _, _ string) (*ownerTrustedDarwinListener, error) {
			calls++
			return nil, errOwnerTrustedDarwinPackage
		}
		err = runOwnerTrustedDarwinPackageEntryPrepared(context.Background(), ownerTrustedDarwinFixtureEntryArgs(filepath.Join(root, "inert"), attempt), in, out, inert)
		if err == nil || calls != 0 {
			t.Fatal("unowned input invoked preparation")
		}
		if _, err := in.Stat(); err != nil {
			t.Fatal("refusal closed unrelated input")
		}
		entries, err := os.ReadDir(attempt)
		if err != nil || len(entries) != 0 {
			t.Fatal("invalid descriptor wrote into attempt")
		}
	})
	for _, mode := range []string{"wrong_access", "same_named_fifo"} {
		t.Run(mode, func(t *testing.T) {
			root, attempt := nativeRunnerTestRoots(t)
			var input, output *os.File
			if mode == "same_named_fifo" {
				name := filepath.Join(root, "fifo")
				if err := unix.Mkfifo(name, 0600); err != nil {
					t.Fatal(err)
				}
				fd, err := unix.Open(name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(err)
				}
				input = os.NewFile(uintptr(fd), name)
				defer input.Close()
				fd, err = unix.Open(name, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(err)
				}
				output = os.NewFile(uintptr(fd), name)
				defer output.Close()
			} else {
				a, b, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				defer a.Close()
				defer b.Close()
				input = b // write end cannot be handoff input
				c, d, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				defer d.Close()
				output = d
			}
			flags := func(file *os.File) int {
				t.Helper()
				raw, err := file.SyscallConn()
				if err != nil {
					t.Fatal(err)
				}
				var got int
				var inner error
				if err := raw.Control(func(fd uintptr) { got, inner = unix.FcntlInt(fd, unix.F_GETFL, 0) }); err != nil || inner != nil {
					t.Fatal("descriptor flags unavailable")
				}
				return got
			}
			beforeIn, beforeOut := flags(input), flags(output)
			calls := 0
			inert := func(_ context.Context, _, _, _, _, _ string) (*ownerTrustedDarwinListener, error) {
				calls++
				return nil, errOwnerTrustedDarwinPackage
			}
			err := runOwnerTrustedDarwinPackageEntryPrepared(context.Background(), ownerTrustedDarwinFixtureEntryArgs(filepath.Join(root, "inert"), attempt), input, output, inert)
			if err == nil || calls != 0 || flags(input) != beforeIn || flags(output) != beforeOut {
				t.Fatal("descriptor refusal mutated or invoked preparation")
			}
			entries, err := os.ReadDir(attempt)
			if err != nil || len(entries) != 0 {
				t.Fatal("descriptor refusal wrote into attempt")
			}
		})
	}

}

// A real failed/canceled/initial-witness-refused probe cannot emit READY,
// read a handoff, or become an ordinary terminal. The last case retains the
// actual unreaped child until the existing cleanup-only observation settles.
func TestOwnerTrustedDarwinPreReadyProbeRefusal(t *testing.T) {
	t.Setenv("ACTIONS_RUNNER_INPUT_JITCONFIG", "synthetic-never-inherited")
	t.Setenv("UNRELATED_PRIVATE_ENV", "synthetic-never-inherited")
	for _, mode := range []string{"fail", "canceled", "canceled_after_probe", "identity_unknown", "digest_mismatch"} {
		t.Run(mode, func(t *testing.T) {
			root, attempt := nativeRunnerTestRoots(t)
			args := ownerTrustedDarwinFixtureEntryArgs(filepath.Join(root, "inert"), attempt)
			fixtureMode := mode
			if mode == "canceled" || mode == "identity_unknown" {
				fixtureMode = "wait"
			} else if mode == "digest_mismatch" || mode == "canceled_after_probe" {
				fixtureMode = "success"
			}
			listener := newOwnerTrustedDarwinProbeFixture(t, attempt, fixtureMode, args[7], args[9])
			if mode == "digest_mismatch" {
				listener.config.ListenerDigest = strings.Repeat("0", 64)
			}
			in, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer in.Close()
			defer writer.Close()
			// Keep a private duplicate only in this negative fixture to prove
			// the exact inert bytes were never read by a failed probe path.
			witness, err := unix.FcntlInt(in.Fd(), unix.F_DUPFD_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(witness)
			const untouched = "inert-no-handoff"
			if _, err := writer.Write([]byte(untouched)); err != nil {
				t.Fatal(err)
			}
			reader, out, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			defer out.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			prepare := func(_ context.Context, _, _, _, _, _ string) (*ownerTrustedDarwinListener, error) {
				return listener, nil
			}
			probed := make(chan ownerTrustedDarwinProcessResult, 1)
			releaseProbe := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseProbe) }) }
			probe := func(l *ownerTrustedDarwinListener, ctx context.Context) (ownerTrustedDarwinProcessResult, error) {
				observations := ownerTrustedDarwinSystemObservations()
				if mode == "identity_unknown" {
					observations.leader = func(int) (*unix.KinfoProc, bool) { return nil, false }
				}
				result, err := l.probeObserved(ctx, observations)
				if mode == "canceled_after_probe" {
					cancel()
				}
				probed <- result
				if mode == "identity_unknown" {
					<-releaseProbe
				}
				return result, err
			}
			done := make(chan error, 1)
			go func() { done <- runOwnerTrustedDarwinPackageEntryWithProbe(ctx, args, in, out, prepare, probe) }()
			joined := false
			defer func() {
				release()
				if !joined {
					cancel()
					_ = writer.Close()
					_ = reader.Close()
					<-done
				}
			}()
			if mode == "canceled" {
				marker := filepath.Join(listener.config.Home, "native-probe-entered")
				deadline := time.Now().Add(3 * time.Second)
				for {
					if data, err := os.ReadFile(marker); err == nil && string(data) == "entered" {
						cancel()
						break
					}
					if !time.Now().Before(deadline) {
						t.Fatal("owned probe did not enter")
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			var result ownerTrustedDarwinProcessResult
			select {
			case result = <-probed:
			case <-time.After(10 * time.Second):
				t.Fatal("probe observation unavailable")
			}
			if listener.used.Load() || listener.probeReady.Load() != (mode == "canceled_after_probe") {
				t.Fatal("failed or canceled probe admitted a handoff")
			}
			if mode == "identity_unknown" {
				listener.mu.Lock()
				retained := result.started && result.pending != nil && listener.pending == result.pending && listener.pendingProbe
				listener.mu.Unlock()
				if !retained {
					t.Fatal("uncertain actual probe did not retain exact owned child")
				}
			} else if mode == "digest_mismatch" {
				if result.started {
					t.Fatal("foreign executable started")
				}
			} else if !result.started || !result.exited || !result.groupEmpty || result.pending != nil {
				t.Fatal("failed probe did not positively settle")
			}
			if mode == "fail" && result.exitCode != 23 {
				t.Fatal("unexpected failed probe exit")
			}
			if mode == "canceled_after_probe" && result.exitCode != 0 {
				t.Fatal("post-probe cancellation fixture was not a successful probe")
			}
			release()
			if mode == "canceled" || mode == "canceled_after_probe" {
				select {
				case err = <-done:
				case <-time.After(6 * time.Second):
					t.Fatal("canceled probe did not terminate")
				}
			} else {
				select {
				case err = <-done:
				case <-ctx.Done():
					t.Fatal("pre-READY refusal waited for handoff")
				}
			}
			joined = true
			raw, readErr := io.ReadAll(reader)
			if err == nil || readErr != nil || len(raw) != 0 || listener.used.Load() {
				t.Fatal("pre-READY refusal emitted output or read handoff")
			}
			if err := unix.SetNonblock(witness, true); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, len(untouched))
			n, err := unix.Read(witness, buf)
			if err != nil || n != len(untouched) || string(buf) != untouched {
				t.Fatal("failed probe consumed the inert handoff bytes")
			}
			listener.mu.Lock()
			stillPending := listener.pending != nil
			listener.mu.Unlock()
			if stillPending {
				t.Fatal("owned probe remained unconfirmed at fixture terminal")
			}
		})
	}
}

// Exercise the exact READY publication helper with an already-canceled
// parent, and preserve the terminal cleanup report behavior on that parent.
func TestOwnerTrustedDarwinReadyReportCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	config := ownerTrustedDarwinEntryConfig{componentRef: ownerTrustedDarwinComponentRef, componentDigest: "sha256:" + strings.Repeat("a", 64)}
	for _, sequence := range []int{1, 2} {
		reader, writer, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := unix.SetNonblock(int(writer.Fd()), true); err != nil {
			reader.Close()
			writer.Close()
			t.Fatal(err)
		}
		phase := "prepared"
		if sequence == 2 {
			phase = "local_refused"
		}
		err = ownerTrustedDarwinEmit(ctx, int(writer.Fd()), config, sequence, phase, ownerTrustedDarwinProcessResult{exitCode: -1})
		_ = writer.Close()
		raw, readErr := io.ReadAll(reader)
		_ = reader.Close()
		if readErr != nil {
			t.Fatal(readErr)
		}
		if sequence == 1 {
			if err == nil || len(raw) != 0 {
				t.Fatal("canceled READY wrote bytes")
			}
		} else {
			var record ownerTrustedDarwinOutput
			if err != nil || json.Unmarshal(raw, &record) != nil || record.Sequence != 2 || record.Phase != "local_refused" || record.ExitCode != -1 {
				t.Fatal("bounded terminal cleanup report changed")
			}
		}
	}
}
