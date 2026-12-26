//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"testing/fstest"
	"time"

	"golang.org/x/sys/unix"
)

func runnerStatFixture(pid, parent int, start uint64) *fstest.MapFile {
	return &fstest.MapFile{Data: []byte(fmt.Sprintf("%d (command ) with spaces) S %d %s%d 0\n", pid, parent, strings.Repeat("0 ", 17), start))}
}

func TestRunnerChildVisibilityMustBeProven(t *testing.T) {
	for _, tc := range []struct {
		name string
		proc fstest.MapFS
		want []runnerChildIdentity
		fail bool
	}{
		{"missing children all threads", fstest.MapFS{"self/task/10/stat": {Data: []byte("x")}}, nil, true},
		{"partial visibility", fstest.MapFS{"self/task/10/children": {}, "self/task/11/stat": {}}, nil, true},
		{"missing leader", fstest.MapFS{"self/task/11/children": {}}, nil, true},
		{"valid empty", fstest.MapFS{"self/task/10/children": {}}, nil, false},
		{"malformed child", fstest.MapFS{"self/task/10/children": {Data: []byte("oops")}}, nil, true},
		{"owned deduped child", fstest.MapFS{"self/task/10/children": {Data: []byte("12 12")}, "self/task/11/children": {Data: []byte("12")}, "12/stat": runnerStatFixture(12, 10, 123)}, []runnerChildIdentity{{12, 123}}, false},
		{"persistent recycled unrelated child entry", fstest.MapFS{"self/task/10/children": {Data: []byte("12")}, "12/stat": runnerStatFixture(12, 99, 123)}, nil, true},
		{"persistent listed child missing identity", fstest.MapFS{"self/task/10/children": {Data: []byte("12")}}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := enumerateRunnerChildren(tc.proc, 10)
			if tc.fail {
				if !errors.Is(err, errRunnerChildVisibility) || got != nil {
					t.Fatalf("cleanup visibility should fail closed: %v %v", got, err)
				}
				return
			}
			if err != nil || len(got) != len(tc.want) || (len(got) > 0 && got[0] != tc.want[0]) {
				t.Fatalf("got %v %v, want %v", got, err, tc.want)
			}
		})
	}
}

func TestRunnerChildSignalUsesPinnedIdentity(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		proc                         fstest.MapFS
		openErr                      error
		wantSend, wantClose, wantErr bool
	}{
		{"owned child", fstest.MapFS{"12/stat": runnerStatFixture(12, 10, 123)}, nil, true, true, false},
		{"recycled pid same parent", fstest.MapFS{"12/stat": runnerStatFixture(12, 10, 456)}, nil, false, true, false},
		{"unrelated sentinel", fstest.MapFS{"12/stat": runnerStatFixture(12, 99, 123)}, nil, false, true, false},
		{"exited before identity read", fstest.MapFS{}, nil, false, true, false},
		{"malformed identity", fstest.MapFS{"12/stat": {Data: []byte("malformed")}}, nil, false, true, true},
		{"exited before open", fstest.MapFS{}, unix.ESRCH, false, false, false},
		{"unsupported pidfd", fstest.MapFS{}, unix.ENOSYS, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent, closed bool
			err := signalOwnedRunnerChild(tc.proc, 10, runnerChildIdentity{12, 123}, unix.SIGTERM,
				func(pid, flags int) (int, error) {
					if pid != 12 || flags != 0 {
						t.Fatal("wrong pidfd open")
					}
					return 55, tc.openErr
				},
				func(fd int, sig unix.Signal, _ *unix.Siginfo, flags int) error {
					if fd != 55 || sig != unix.SIGTERM || flags != 0 {
						t.Fatal("wrong pidfd send")
					}
					sent = true
					return nil
				},
				func(fd int) error {
					if fd != 55 {
						t.Fatal("wrong fd close")
					}
					closed = true
					return nil
				})
			if (err != nil) != tc.wantErr || sent != tc.wantSend || closed != tc.wantClose {
				t.Fatalf("error=%v sent=%t closed=%t", err, sent, closed)
			}
		})
	}
}

func TestRunnerChildVisibilityNativeContract(t *testing.T) {
	// Real procfs; unsupported substrate is an explicit error, never empty.
	_, visibilityErr := enumerateRunnerChildren(os.DirFS("/proc"), os.Getpid())
	if visibilityErr != nil && !errors.Is(visibilityErr, errRunnerChildVisibility) {
		t.Fatalf("unexpected native visibility error: %v", visibilityErr)
	}
	if visibilityErr != nil {
		t.Logf("native procfs unsupported: %v", visibilityErr)
		if err := cleanupDetachedRunnerProcesses(); !errors.Is(err, errRunnerChildVisibility) {
			t.Fatalf("unsupported procfs cleanup accepted: %v", err)
		}
	}
}

func TestRunnerChildSignalNativeOwnedAndSentinel(t *testing.T) {
	start := func() *exec.Cmd {
		t.Helper()
		cmd := exec.Command("sleep", "30")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		return cmd
	}
	target, sentinel := start(), start()
	proc := os.DirFS("/proc")
	read := func(cmd *exec.Cmd) runnerChildIdentity {
		t.Helper()
		id, ppid, err := readRunnerProcessIdentity(proc, cmd.Process.Pid)
		if err != nil || ppid != os.Getpid() {
			t.Fatalf("owned identity %v parent=%d err=%v", id, ppid, err)
		}
		return id
	}
	targetID, sentinelID := read(target), read(sentinel)
	if empty, err := reapRunnerChildren(); empty || err != nil {
		t.Fatalf("kernel failed to observe live owned children: empty=%t err=%v", empty, err)
	}
	signal := func(id runnerChildIdentity, parent int) error {
		return signalOwnedRunnerChild(proc, parent, id, unix.SIGTERM, unix.PidfdOpen, unix.PidfdSendSignal, unix.Close)
	}
	if err := signal(targetID, os.Getpid()); err != nil {
		// Explicitly verify unsupported substrates return an error and do not
		// fall back to numeric PID signaling. Existing Linux integration gates
		// still require native successful detached cleanup on supported hosts.
		if !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EPERM) && !errors.Is(err, unix.EACCES) {
			t.Fatal(err)
		}
		if err := target.Process.Signal(unix.Signal(0)); err != nil {
			t.Fatalf("unsupported substrate killed target: %v", err)
		}
		t.Logf("native pidfd unsupported: %v", err)
		return
	}
	stale := sentinelID
	stale.startTime++
	if err := signal(stale, os.Getpid()); err != nil {
		t.Fatal(err)
	}
	if err := signal(sentinelID, os.Getpid()+1); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- target.Wait() }()
	select {
	case err := <-done:
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
			t.Fatalf("target did not terminate: %v", err)
		}
	case <-time.After(2 * time.Second):
		_ = target.Process.Kill()
		<-done
		t.Fatal("owned target survived pidfd signal")
	}
	fd, err := unix.PidfdOpen(sentinel.Process.Pid, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(fd) }()
	if n, err := unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}, 50); n != 0 || err != nil {
		t.Fatalf("unrelated/stale sentinel exited: events=%d err=%v", n, err)
	}
}

func TestRunnerChildVisibilityKernelAbsence(t *testing.T) {
	type result struct {
		pid int
		err error
	}
	for _, tc := range []struct {
		name        string
		results     []result
		empty, fail bool
	}{
		{"live child", []result{{0, nil}}, false, false},
		{"kernel no children", []result{{-1, unix.ECHILD}}, true, false},
		{"reaped and interrupted then empty", []result{{12, nil}, {-1, unix.EINTR}, {-1, unix.ECHILD}}, true, false},
		{"kernel error", []result{{-1, unix.EPERM}}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := 0
			empty, err := reapRunnerChildrenWith(func(pid int, _ *unix.WaitStatus, opts int, _ *unix.Rusage) (int, error) {
				if pid != -1 || opts != unix.WNOHANG|unix.WALL || n >= len(tc.results) {
					t.Fatal("unexpected kernel wait call")
				}
				got := tc.results[n]
				n++
				return got.pid, got.err
			})
			if empty != tc.empty || (err != nil) != tc.fail || n != len(tc.results) {
				t.Fatalf("empty=%t err=%v calls=%d", empty, err, n)
			}
		})
	}
}
