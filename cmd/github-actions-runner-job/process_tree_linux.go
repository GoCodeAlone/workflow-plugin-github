//go:build linux

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

var errRunnerChildVisibility = errors.New("runner child process visibility unavailable; detached cleanup cannot be verified")

func prepareRunnerProcessIsolation() error {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("enable runner child subreaper: %w", err)
	}
	return nil
}

func cleanupDetachedRunnerProcesses() error {
	pids, err := runnerChildPIDs()
	if err != nil || len(pids) == 0 {
		return err
	}
	cleanupErr := signalRunnerChildren(pids, unix.SIGTERM)
	if waitErr := waitForRunnerChildren(500 * time.Millisecond); waitErr == nil {
		return cleanupErr
	} else if !errors.Is(waitErr, errRunnerChildrenRemain) {
		return errors.Join(cleanupErr, waitErr)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		pids, err = runnerChildPIDs()
		if err != nil {
			return errors.Join(cleanupErr, err)
		}
		if len(pids) == 0 {
			return cleanupErr
		}
		cleanupErr = errors.Join(cleanupErr, signalRunnerChildren(pids, unix.SIGKILL))
		if time.Now().After(deadline) {
			return errors.Join(cleanupErr, fmt.Errorf("detached runner processes survived cleanup: %v", pids))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

var errRunnerChildrenRemain = errors.New("detached runner children remain")

func waitForRunnerChildren(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		pids, err := runnerChildPIDs()
		if err != nil {
			return err
		}
		if len(pids) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return errRunnerChildrenRemain
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type runnerChildIdentity struct {
	pid       int
	startTime uint64
}

func runnerChildPIDs() ([]runnerChildIdentity, error) {
	if _, err := reapRunnerChildren(); err != nil {
		return nil, errors.Join(errRunnerChildVisibility, err)
	}
	children, err := enumerateRunnerChildren(os.DirFS("/proc"), os.Getpid())
	if err != nil || len(children) != 0 {
		return children, err
	}
	// Linux children lists can miss entries while another child exits. An
	// apparently empty census is insufficient without the kernel independently
	// confirming that the subreaper has no remaining waitable/live children.
	empty, err := reapRunnerChildren()
	if err != nil || !empty {
		return nil, errors.Join(errRunnerChildVisibility, err)
	}
	return children, nil
}

// Read only this driver's thread children, never scan arbitrary process IDs.
// A thread may exit during enumeration, but a still-present thread without a
// children file (including a kernel/procfs without this feature) is not empty.
// Recheck when task membership or child identity changes while reading procfs.
// Two consecutive complete empty snapshots reduce the kernel children-list race
// when a child exits while another is being enumerated. Never treat a partial
// or unstable snapshot as an empty workload tree.
func enumerateRunnerChildren(proc fs.FS, parent int) ([]runnerChildIdentity, error) {
	empty := false
	for range 6 {
		children, err := runnerChildrenSnapshot(proc, parent)
		if errors.Is(err, errRunnerChildSnapshotChanged) {
			empty = false
			continue
		}
		if err != nil || len(children) > 0 {
			return children, err
		}
		if empty {
			return children, nil
		}
		empty = true
	}
	return nil, errRunnerChildVisibility
}

var errRunnerChildSnapshotChanged = errors.New("runner child process snapshot changed")

func runnerChildrenSnapshot(proc fs.FS, parent int) ([]runnerChildIdentity, error) {
	const taskDir = "self/task"
	tasks, err := fs.ReadDir(proc, taskDir)
	if err != nil {
		return nil, errors.Join(errRunnerChildVisibility, err)
	}
	seen := map[int]struct{}{}
	leaderRead := false
	for _, task := range tasks {
		tid, parseErr := strconv.Atoi(task.Name())
		if parseErr != nil || tid <= 0 {
			return nil, errRunnerChildVisibility
		}
		dir := path.Join(taskDir, task.Name())
		data, readErr := fs.ReadFile(proc, path.Join(dir, "children"))
		if readErr != nil {
			if errors.Is(readErr, fs.ErrNotExist) && tid != parent {
				if _, statErr := fs.Stat(proc, dir); errors.Is(statErr, fs.ErrNotExist) {
					return nil, errRunnerChildSnapshotChanged
				}
			}
			return nil, errors.Join(errRunnerChildVisibility, readErr)
		}
		leaderRead = leaderRead || tid == parent
		for _, field := range strings.Fields(string(data)) {
			pid, parseErr := strconv.Atoi(field)
			if parseErr != nil || pid <= 0 || pid == parent {
				return nil, errRunnerChildVisibility
			}
			seen[pid] = struct{}{}
		}
	}
	if !leaderRead {
		return nil, errRunnerChildVisibility
	}
	children := make([]runnerChildIdentity, 0, len(seen))
	for pid := range seen {
		identity, ppid, err := readRunnerProcessIdentity(proc, pid)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, errRunnerChildSnapshotChanged // confirm absence in a fresh snapshot
		}
		if err != nil {
			return nil, errors.Join(errRunnerChildVisibility, err)
		}
		if ppid != parent {
			return nil, errRunnerChildSnapshotChanged // numeric PID no longer denotes our child
		}
		children = append(children, identity)
	}
	after, err := fs.ReadDir(proc, taskDir)
	if err != nil {
		return nil, errors.Join(errRunnerChildVisibility, err)
	}
	if len(after) != len(tasks) {
		return nil, errRunnerChildSnapshotChanged
	}
	for i, task := range tasks {
		if after[i].Name() != task.Name() {
			return nil, errRunnerChildSnapshotChanged
		}
	}
	return children, nil
}

// Linux /proc/PID/stat field 22 is starttime. The command field may contain
// spaces and parentheses, so split only after its final closing parenthesis.
func readRunnerProcessIdentity(proc fs.FS, pid int) (runnerChildIdentity, int, error) {
	data, err := fs.ReadFile(proc, path.Join(strconv.Itoa(pid), "stat"))
	if err != nil {
		return runnerChildIdentity{}, 0, err
	}
	value := string(data)
	open, close := strings.Index(value, " ("), strings.LastIndex(value, ")")
	if open < 1 || close <= open || value[:open] != strconv.Itoa(pid) {
		return runnerChildIdentity{}, 0, errRunnerChildVisibility
	}
	fields := strings.Fields(value[close+1:])
	if len(fields) < 20 {
		return runnerChildIdentity{}, 0, errRunnerChildVisibility
	}
	ppid, parentErr := strconv.Atoi(fields[1])
	startTime, startErr := strconv.ParseUint(fields[19], 10, 64)
	if parentErr != nil || startErr != nil || ppid < 0 {
		return runnerChildIdentity{}, 0, errRunnerChildVisibility
	}
	return runnerChildIdentity{pid: pid, startTime: startTime}, ppid, nil
}

func reapRunnerChildren() (bool, error) {
	return reapRunnerChildrenWith(unix.Wait4)
}

// ECHILD is the kernel's authoritative no-child observation. A zero PID
// with no error means at least one child still exists but is not waitable.
func reapRunnerChildrenWith(wait func(int, *unix.WaitStatus, int, *unix.Rusage) (int, error)) (bool, error) {
	for range 4096 {
		pid, err := wait(-1, nil, unix.WNOHANG|unix.WALL, nil)
		if errors.Is(err, unix.ECHILD) {
			return true, nil
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, err
		}
		if pid == 0 {
			return false, nil
		}
		if pid < 0 {
			return false, errRunnerChildVisibility
		}
	}
	return false, errRunnerChildVisibility
}

func signalRunnerChildren(children []runnerChildIdentity, signal unix.Signal) error {
	var result error
	for _, child := range children {
		if err := signalOwnedRunnerChild(os.DirFS("/proc"), os.Getpid(), child, signal, unix.PidfdOpen, unix.PidfdSendSignal, unix.Close); err != nil {
			result = errors.Join(result, fmt.Errorf("signal detached runner process %d: %w", child.pid, err))
		}
	}
	return result
}

// Pin the process with a pidfd and recheck identity/parent after opening it.
// Never fall back to a numeric PID kill on unsupported kernels or seccomp.
func signalOwnedRunnerChild(proc fs.FS, parent int, child runnerChildIdentity, signal unix.Signal, open func(int, int) (int, error), send func(int, unix.Signal, *unix.Siginfo, int) error, close func(int) error) error {
	fd, err := open(child.pid, 0)
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = close(fd) }()
	current, ppid, err := readRunnerProcessIdentity(proc, child.pid)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if current != child || ppid != parent {
		return nil
	}
	if err := send(fd, signal, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
		return err
	}
	return nil
}
