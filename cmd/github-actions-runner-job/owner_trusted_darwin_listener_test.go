//go:build darwin && arm64

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
	"golang.org/x/sys/unix"
)

func TestOwnerTrustedDarwinChildFixture(t *testing.T) {
	switch os.Getenv("OWNER_TRUSTED_DARWIN_TEST_ROLE") {
	case "exit":
		time.Sleep(100 * time.Millisecond)
		os.Exit(0)
	case "fail":
		time.Sleep(100 * time.Millisecond)
		os.Exit(23)
	case "wait":
		if err := os.WriteFile(os.Getenv("OWNER_TRUSTED_DARWIN_TEST_READY"), []byte("ready"), 0600); err != nil {
			os.Exit(42)
		}
		time.Sleep(10 * time.Second)
		os.Exit(0)
	case "descendant":
		cmd := exec.Command(os.Args[0], "-test.run=^TestOwnerTrustedDarwinChildFixture$")
		cmd.Env = []string{"OWNER_TRUSTED_DARWIN_TEST_ROLE=wait", "OWNER_TRUSTED_DARWIN_TEST_READY=" + os.Getenv("OWNER_TRUSTED_DARWIN_TEST_READY")}
		if err := cmd.Start(); err != nil {
			os.Exit(43)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if data, err := os.ReadFile(os.Getenv("OWNER_TRUSTED_DARWIN_TEST_READY")); err == nil && string(data) == "ready" {
				os.Exit(0)
			}
			time.Sleep(20 * time.Millisecond)
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		os.Exit(44)
	}
	// This root test is also the explicit inert self-child entry. No provider,
	// GitHub credential, actual runner binary or engine is involved.
}

func TestOwnerTrustedDarwinOwnedChild(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	newChild := func(role, marker string) *exec.Cmd {
		cmd := exec.Command(exe, "-test.run=^TestOwnerTrustedDarwinChildFixture$")
		cmd.Env = []string{"OWNER_TRUSTED_DARWIN_TEST_ROLE=" + role, "OWNER_TRUSTED_DARWIN_TEST_READY=" + marker}
		return cmd
	}
	for _, tc := range []struct {
		name, role string
		wantCode   int
		wantErr    bool
	}{
		{"normal", "exit", 0, false},
		{"nonzero", "fail", 23, true},
		{"owned_descendant", "descendant", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			marker := filepath.Join(t.TempDir(), "ready")
			cmd := newChild(tc.role, marker)
			got, err := runOwnerTrustedDarwinChild(ctx, cmd)
			if !got.started || !got.exited || !got.groupEmpty || got.exitCode != tc.wantCode || (err != nil) != tc.wantErr || cmd.ProcessState == nil {
				t.Fatalf("unexpected direct child observation: stage=%s started=%t exited=%t groupEmpty=%t exitCode=%d pending=%t error=%t", got.custodyStage, got.started, got.exited, got.groupEmpty, got.exitCode, got.pending != nil, err != nil)
			}
		})
	}
	t.Run("cancel_after_child_ready", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		marker := filepath.Join(t.TempDir(), "ready")
		cmd := newChild("wait", marker)
		type outcome struct {
			result ownerTrustedDarwinProcessResult
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			result, err := runOwnerTrustedDarwinChild(ctx, cmd)
			done <- outcome{result, err}
		}()
		deadline := time.Now().Add(3 * time.Second)
		ready := false
		for time.Now().Before(deadline) {
			if data, err := os.ReadFile(marker); err == nil && string(data) == "ready" {
				ready = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		cancel()
		// The external Go test timeout is the hard watchdog. Do not let a
		// subsequent fixture proceed with an unjoined owned operation.
		got := <-done
		if !ready || got.err == nil || !got.result.started || !got.result.exited || !got.result.groupEmpty || cmd.ProcessState == nil {
			t.Fatalf("cancel/cleanup not observed: %+v, %v", got.result, got.err)
		}
	})
	t.Run("expired_before_start", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		cmd := newChild("wait", filepath.Join(t.TempDir(), "ready"))
		got, err := runOwnerTrustedDarwinChild(ctx, cmd)
		if err == nil || got.started || cmd.Process != nil {
			t.Fatal("expired operation started a process")
		}
	})
}

func TestOwnerTrustedDarwinRunnerCommand(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Fatal("native qualification must use an ordinary non-root owner")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runnerDir, home, temp := filepath.Join(root, "runner"), filepath.Join(root, "home"), filepath.Join(root, "temp")
	for _, dir := range []string{runnerDir, home, temp, filepath.Join(runnerDir, "bin")} {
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
	listener := filepath.Join(runnerDir, "bin", "Runner.Listener")
	if err := os.WriteFile(listener, data, 0700); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	const fakeJIT = "inert-fixture-not-a-credential"
	t.Setenv("UNRELATED_PRIVATE_ENV", "never-inherit")
	cmd, err := ownerTrustedDarwinRunnerCommand(runnerDir, home, temp, "/usr/bin:/bin", digest, fakeJIT)
	if err != nil || cmd.Path != listener || !slices.Equal(cmd.Args, []string{listener, "run"}) || cmd.Dir != runnerDir ||
		!slices.Equal(cmd.Env, []string{"HOME=" + home, "TMPDIR=" + temp, "PATH=/usr/bin:/bin", "ACTIONS_RUNNER_INPUT_JITCONFIG=" + fakeJIT}) {
		t.Fatal("fixed native runner invocation mismatch")
	}
	probe, err := ownerTrustedDarwinProbeCommand(runnerDir, home, temp, "/usr/bin:/bin", digest)
	if err != nil || probe.Path != listener || !slices.Equal(probe.Args, []string{listener, "--version"}) || probe.Dir != runnerDir ||
		!slices.Equal(probe.Env, []string{"HOME=" + home, "TMPDIR=" + temp, "PATH=/usr/bin:/bin"}) {
		t.Fatal("credential-free native probe invocation mismatch")
	}
	t.Run("digest_mismatch", func(t *testing.T) {
		if cmd, err := ownerTrustedDarwinRunnerCommand(runnerDir, home, temp, "/usr/bin:/bin", strings.Repeat("0", 64), fakeJIT); cmd != nil || err == nil {
			t.Fatal("wrong listener custody accepted")
		}
	})
	t.Run("relative_path", func(t *testing.T) {
		if cmd, err := ownerTrustedDarwinRunnerCommand(runnerDir, home, temp, "/usr/bin:.", digest, fakeJIT); cmd != nil || err == nil {
			t.Fatal("relative PATH accepted")
		}
	})
	t.Run("symlink_executable", func(t *testing.T) {
		other := listener + ".original"
		if err := os.Rename(listener, other); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(other, listener); err != nil {
			t.Fatal(err)
		}
		if cmd, err := ownerTrustedDarwinRunnerCommand(runnerDir, home, temp, "/usr/bin:/bin", digest, fakeJIT); cmd != nil || err == nil {
			t.Fatal("symlink listener accepted")
		}
	})
}

func TestOwnerTrustedDarwinManagedRecord(t *testing.T) {
	raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	var outer map[string]any
	if json.Unmarshal(raw, &outer) != nil {
		t.Fatal("fixture")
	}
	in := map[string]any{
		"mode": "attach_to_queued", "environment": "stg", "os": "darwin", "architecture": "arm64",
		"worker_id": "worker-1", "task_id": "managed-task", "organization": "Example",
		"repository": "Example/Private", "workflow": "12345", "workflow_path": ".github/workflows/ci.yml",
		"event": "push", "ref": "refs/heads/main", "expected_head_sha": strings.Repeat("a", 40),
		"expected_repository_id": 10, "expected_run_attempt": 1, "workflow_run_id": 30, "workflow_job_id": 40,
		"expected_runner_group_id": 50, "runner_group": "ephemeral", "require_preflight": true,
		"required_job_labels": []string{"self-hosted", "macOS", "ARM64"}, "required_runtime_caps": []string{"github-actions-runner"}, "timeout_seconds": 60,
	}
	inRaw, _ := json.Marshal(in)
	compiled, err := runnerapi.CompileOwnerTrustedDarwinQueuedWorkflowInput(inRaw)
	if err != nil {
		t.Fatal(err)
	}
	outer["input"] = in
	record := outer["server_managed_handoff"].(map[string]any)
	binding := record["binding"].(map[string]any)
	handoff := record["handoff"].(map[string]any)
	for _, c := range []map[string]any{outer["provider_config"].(map[string]any), binding["provider_config"].(map[string]any)} {
		c["contract_id"] = runnerapi.OwnerTrustedDarwinQueuedWorkflowContractID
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
	if json.Unmarshal(raw, &e) != nil {
		t.Fatal("native envelope shape")
	}
	launch, err := parseAgentConfirmedForMode(e, now, true)
	if err != nil || launch.request.OS != "darwin" || launch.request.ExpectedHeadSHA != compiled.Target.HeadSHA || launch.request.Ref != "refs/heads/main" ||
		launch.request.WorkflowJobID != 40 || launch.runnerID != 42 || launch.spec.RunnerName != compiled.Spec.RunnerName {
		t.Fatal("native receipt identity mismatch")
	}
	if _, err := parseAgentConfirmed(e, now); err == nil {
		t.Fatal("legacy entry accepted native contract")
	}
	t.Run("wrong_component", func(t *testing.T) {
		listener := newOwnerTrustedDarwinListener(ownerTrustedDarwinListenerConfig{ComponentRef: "provider://workflow-plugin-github/other"})
		got, err := listener.run(context.Background(), raw)
		if err == nil || got.started {
			t.Fatal("foreign component started")
		}
	})
	t.Run("changed_head", func(t *testing.T) {
		in["expected_head_sha"] = strings.Repeat("b", 40)
		mutated, _ := json.Marshal(outer)
		defer func() { in["expected_head_sha"] = strings.Repeat("a", 40) }()
		var changed dynamicProviderEnvelope
		if json.Unmarshal(mutated, &changed) != nil {
			t.Fatal("shape")
		}
		if _, err := parseAgentConfirmedForMode(changed, now, true); err == nil {
			t.Fatal("changed native head accepted under original receipt")
		}
	})
	t.Run("one_use_on_refusal", func(t *testing.T) {
		listener := newOwnerTrustedDarwinListener(ownerTrustedDarwinListenerConfig{ComponentRef: launch.componentRef, ComponentDigest: launch.componentDigest})
		if got, err := listener.run(context.Background(), []byte("{}")); err == nil || got.started {
			t.Fatal("invalid receipt started")
		}
		if got, err := listener.run(context.Background(), raw); err == nil || got.started {
			t.Fatal("refused attempt replayed")
		}
	})
}

func TestOwnerTrustedDarwinRetainedChild(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"initial_identity_unknown", "pre_signal_group_unknown", "terminal_group_unknown"} {
		t.Run(mode, func(t *testing.T) {
			cmd := exec.Command(exe, "-test.run=^TestOwnerTrustedDarwinChildFixture$")
			cmd.Env = []string{"OWNER_TRUSTED_DARWIN_TEST_ROLE=exit"}
			// This controlled direct child never creates descendants. On an
			// unexpected test oracle failure, still end its owned process; that
			// test-only fallback does not establish the production group proof.
			t.Cleanup(func() {
				if cmd.Process != nil && cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			obs := ownerTrustedDarwinSystemObservations()
			switch mode {
			case "initial_identity_unknown":
				obs.leader = func(int) (*unix.KinfoProc, bool) { return nil, false }
			case "pre_signal_group_unknown":
				obs.group = func(int, bool) bool { return false }
			case "terminal_group_unknown":
				original := obs.group
				obs.group = func(pid int, leaderOnly bool) bool {
					if leaderOnly {
						return false
					}
					return original(pid, false)
				}
			}
			ctx, stop := context.WithTimeout(context.Background(), 7*time.Second)
			got, err := runOwnerTrustedDarwinChildObserved(ctx, cmd, time.Time{}, obs)
			stop()
			// No fabricated successful cleanup or identity release. The exact
			// owning handle, not a PID to signal later, survives all refusals.
			if err == nil || !got.started || got.groupEmpty || got.pending == nil || got.pending.cmd != cmd || cmd.ProcessState != nil {
				if got.pending != nil {
					cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, _ = got.pending.settle(cleanup, ownerTrustedDarwinSystemObservations())
					cancel()
				}
				t.Fatal("unknown local custody was lost")
			}
			l := newOwnerTrustedDarwinListener(ownerTrustedDarwinListenerConfig{})
			// Spend the actual listener's one-use entry on an invalid record.
			// Then place the actual retained child in that owner's quarantine.
			_, _ = l.run(context.Background(), []byte("{}"))
			l.retain(got)
			if l.pending != got.pending {
				t.Fatal("owner did not retain exact child")
			}
			// Recovery is actual Darwin observation on the same owned process;
			// no substitution, new child, retry or arbitrary process signal.
			clean, _ := l.reconcile(context.Background())
			if !clean.started || !clean.exited || !clean.groupEmpty || clean.pending != nil || l.pending != nil || cmd.ProcessState == nil {
				t.Fatalf("exact quarantined child not independently reaped: stage=%s", clean.custodyStage)
			}
			if again, err := l.run(context.Background(), []byte("{}")); err == nil || again.started {
				t.Fatal("quarantine recovery rearmed the one-use listener")
			}
			if _, err := l.reconcile(context.Background()); err == nil {
				t.Fatal("missing retained handle was reported as cleanup proof")
			}
		})
	}
}

func TestOwnerTrustedDarwinUnconfirmedWait(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestOwnerTrustedDarwinChildFixture$")
	cmd.Env = []string{"OWNER_TRUSTED_DARWIN_TEST_ROLE=exit"}
	// The injected Wait refusal is not an actual uncertain kernel wait. This
	// controlled child has no descendants; the fixture alone reaps it after
	// asserting the production handle performs no further identity actions.
	t.Cleanup(func() {
		if cmd.Process != nil && cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	obs := ownerTrustedDarwinSystemObservations()
	waitCalls := 0
	obs.wait = func(*exec.Cmd) error {
		waitCalls++
		return errors.New("synthetic wait state unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	got, err := runOwnerTrustedDarwinChildObserved(ctx, cmd, time.Time{}, obs)
	cancel()
	if err == nil || !got.started || !got.exited || got.groupEmpty || got.pending == nil ||
		!got.pending.waitInvoked || cmd.ProcessState != nil || waitCalls != 1 || got.exitCode != -1 {
		t.Fatalf("uncertain Wait was released or reported as settled: stage=%s", got.custodyStage)
	}
	observations := 0
	again := ownerTrustedDarwinObservations{
		leader: func(int) (*unix.KinfoProc, bool) { observations++; return nil, false },
		group:  func(int, bool) bool { observations++; return false },
		wait:   func(*exec.Cmd) error { waitCalls++; return errors.New("unexpected repeat") },
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	clean, err := got.pending.settle(ctx, again)
	cancel()
	if err == nil || clean.pending != got.pending || clean.groupEmpty || observations != 0 || waitCalls != 1 {
		t.Fatal("terminal-unconfirmed owner was released or touched again")
	}
	l := newOwnerTrustedDarwinListener(ownerTrustedDarwinListenerConfig{})
	l.retain(got)
	clean, err = l.reconcile(context.Background())
	if err == nil || clean.pending != got.pending || l.pending != got.pending || clean.groupEmpty {
		t.Fatal("listener discarded terminal-unconfirmed custody")
	}
}

func TestOwnerTrustedDarwinLeaderObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	witness := &unix.KinfoProc{}
	witness.Proc.P_starttime.Sec = 1
	t.Run("missing_then_exact", func(t *testing.T) {
		calls := 0
		got, ok := ownerTrustedDarwinObserveLeader(ctx, 123, witness, func(int) (*unix.KinfoProc, bool) {
			calls++
			if calls == 1 {
				return nil, false
			}
			return witness, true
		})
		if !ok || got != witness || calls != 2 {
			t.Fatal("transient missing observation did not recover exact witness")
		}
	})
	t.Run("known_mismatch_not_retried", func(t *testing.T) {
		for _, accepted := range []bool{false, true} {
			calls := 0
			foreign := *witness
			foreign.Proc.P_starttime.Sec++
			_, ok := ownerTrustedDarwinObserveLeader(ctx, 123, witness, func(int) (*unix.KinfoProc, bool) {
				calls++
				return &foreign, accepted
			})
			if ok || calls != 1 {
				t.Fatal("known mismatch retried or accepted")
			}
		}
	})
	t.Run("missing_bounded_refusal", func(t *testing.T) {
		bound, stop := context.WithTimeout(ctx, 70*time.Millisecond)
		defer stop()
		calls := 0
		_, ok := ownerTrustedDarwinObserveLeader(bound, 123, witness, func(int) (*unix.KinfoProc, bool) {
			calls++
			return nil, false
		})
		if ok || calls == 0 || bound.Err() == nil {
			t.Fatal("missing observation accepted or refused without bounded observation")
		}
	})
}

func TestOwnerTrustedDarwinSignalTerminal(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestOwnerTrustedDarwinChildFixture$")
	cmd.Env = []string{"OWNER_TRUSTED_DARWIN_TEST_ROLE=exit"}
	t.Cleanup(func() {
		if cmd.Process != nil && cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	obs := ownerTrustedDarwinSystemObservations()
	unknown := obs
	unknown.leader = func(int) (*unix.KinfoProc, bool) { return nil, false }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	retained, err := runOwnerTrustedDarwinChildObserved(ctx, cmd, time.Time{}, unknown)
	if err == nil || retained.pending == nil || retained.pending.cmd != cmd || cmd.ProcessState != nil {
		t.Fatal("controlled child custody was not retained")
	}
	pid := cmd.Process.Pid
	witness, ok := ownerTrustedDarwinObserveLeader(ctx, pid, nil, obs.leader)
	if !ok || !ownerTrustedDarwinWaitExit(ctx, pid, witness, obs.leader) || !obs.group(pid, true) {
		t.Fatal("controlled exact zombie-only group not observed")
	}
	if !ownerTrustedDarwinSignalTerminal(ctx, pid, witness, unix.EPERM, obs) {
		t.Fatal("positive same-child terminal observation did not resolve signal refusal")
	}
	// Deterministically expose a stale live snapshot followed by one
	// inconclusive sole-group census. Both ultimately resolve to actual
	// positive observations of the same owned, still-unreaped child.
	transition := obs
	leaderCalls, groupCalls := 0, 0
	transition.leader = func(id int) (*unix.KinfoProc, bool) {
		leaderCalls++
		actual, ok := obs.leader(id)
		if !ok || leaderCalls != 1 {
			return actual, ok
		}
		copy := *actual
		copy.Proc.P_stat = 1
		return &copy, true
	}
	transition.group = func(id int, sole bool) bool {
		groupCalls++
		if id != pid || !sole {
			t.Fatal("transition used unscoped group observation")
		}
		return groupCalls > 1 && obs.group(id, sole)
	}
	if !ownerTrustedDarwinSignalTerminal(ctx, pid, witness, unix.EPERM, transition) ||
		leaderCalls < 3 || groupCalls < 2 {
		t.Fatal("transition did not require fresh positive terminal and sole-group observations")
	}
	foreign := *witness
	foreign.Proc.P_starttime.Sec++
	unconfirmedGroup := obs
	unconfirmedGroup.group = func(int, bool) bool { return false }
	liveSnapshot := obs
	liveSnapshot.leader = func(id int) (*unix.KinfoProc, bool) {
		actual, ok := obs.leader(id)
		if !ok {
			return actual, false
		}
		copy := *actual
		copy.Proc.P_stat = 1
		return &copy, true
	}
	for _, test := range []struct {
		name      string
		witness   *unix.KinfoProc
		signalErr error
		obs       ownerTrustedDarwinObservations
	}{
		{"foreign identity", &foreign, unix.EPERM, obs},
		{"missing witness", nil, unix.EPERM, obs},
		{"non-terminal snapshot", witness, unix.EPERM, liveSnapshot},
		{"unconfirmed group", witness, unix.EPERM, unconfirmedGroup},
		{"unexpected signal error", witness, unix.EINVAL, obs},
	} {
		t.Run(test.name, func(t *testing.T) {
			if ownerTrustedDarwinSignalTerminal(ctx, pid, test.witness, test.signalErr, test.obs) {
				t.Fatal("signal error or inadequate witness authorized release")
			}
		})
	}
	if cmd.ProcessState != nil {
		t.Fatal("diagnostic terminal predicate reaped the child")
	}
	cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	clean, _ := retained.pending.settle(cleanup, obs)
	if !clean.started || !clean.exited || !clean.groupEmpty || clean.pending != nil || cmd.ProcessState == nil {
		t.Fatalf("actual owned child not settled: stage=%s", clean.custodyStage)
	}
}

// Model a delivered timer that has not canceled the context yet: the actual
// monotonic deadline boundary still refuses a late proof without sleeping.
func TestOwnerTrustedDarwinProbeDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || !ownerTrustedDarwinProbeInTime(ctx, deadline, deadline.Add(-time.Nanosecond)) ||
		ownerTrustedDarwinProbeInTime(ctx, deadline, deadline) ||
		ownerTrustedDarwinProbeInTime(ctx, deadline, deadline.Add(time.Nanosecond)) {
		t.Fatal("late or exact-deadline probe admitted before timer delivery")
	}
	cancel()
	if ownerTrustedDarwinProbeInTime(ctx, deadline, deadline.Add(-time.Nanosecond)) {
		t.Fatal("canceled probe admitted before deadline")
	}
}
