//go:build darwin && arm64

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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
func observeOwnerTrustedDarwinRefusal(t *testing.T, args []string, prepare ownerTrustedDarwinPrepare, holdEOF bool) {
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

func TestOwnerTrustedDarwinPackageEntry(t *testing.T) {
	for _, mode := range []string{"invalid_handoff_eof", "held_writer_cancel"} {
		t.Run(mode, func(t *testing.T) {
			root, attempt := nativeRunnerTestRoots(t)
			args := ownerTrustedDarwinFixtureEntryArgs(filepath.Join(root, "inert"), attempt)
			calls := 0
			inert := func(_ context.Context, _, _, _, componentRef, componentDigest string) (*ownerTrustedDarwinListener, error) {
				calls++
				return newOwnerTrustedDarwinListener(ownerTrustedDarwinListenerConfig{ComponentRef: componentRef, ComponentDigest: componentDigest}), nil
			}
			observeOwnerTrustedDarwinRefusal(t, args, inert, mode == "held_writer_cancel")
			if calls != 1 {
				t.Fatal("preparation was bypassed or replayed")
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
