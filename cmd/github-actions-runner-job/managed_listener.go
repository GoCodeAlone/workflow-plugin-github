package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
)

var errManagedListener = errors.New("managed listener stopped; server lifecycle confirmation required")

// Trusted immutable image/runtime configuration. Never decoded from stdin,
// task input, URL, environment or the agent receipt itself.
type managedListenerConfig struct {
	LocalOutputContract string
	RunnerDir           string
	ExecutableSHA256    string
	ComponentRef        string
	ComponentDigest     string
	MaxDuration         time.Duration
	ShutdownGrace       time.Duration
	// Report must honor its context; it may not retry an uncertain delivery.
	Report func(context.Context, managedListenerStatus) error
}

// Nonsecret local process observation. process_started means exec.Start
// succeeded, NOT GitHub online/ready, dispatch admission or job completion.
type managedListenerStatus struct {
	Contract             string    `json:"contract"`
	OperationID          string    `json:"operation_id"`
	TaskID               string    `json:"task_id"`
	LeaseID              string    `json:"lease_id"`
	WorkerID             string    `json:"worker_id"`
	RunnerID             int64     `json:"runner_id"`
	AttemptNonce         string    `json:"attempt_nonce"`
	AcknowledgedRevision int64     `json:"acknowledged_revision"`
	PID                  int       `json:"pid"`
	Phase                string    `json:"phase"`
	ObservedAt           time.Time `json:"observed_at"`
}

func validateManagedListenerRuntime(c managedListenerConfig) error {
	if (c.LocalOutputContract != "" && c.LocalOutputContract != managedLocalOutputContract) || c.Report == nil || c.RunnerDir == "" || !filepath.IsAbs(c.RunnerDir) || filepath.Clean(c.RunnerDir) != c.RunnerDir || !managedHex(c.ExecutableSHA256, 64) || !strings.HasPrefix(c.ComponentRef, "provider://workflow-plugin-github/") || len(c.ComponentRef) <= len("provider://workflow-plugin-github/") || !strings.HasPrefix(c.ComponentDigest, "sha256:") || !managedHex(strings.TrimPrefix(c.ComponentDigest, "sha256:"), 64) || c.MaxDuration <= 0 || c.MaxDuration > maxRunnerJobTimeout || c.ShutdownGrace <= 0 || c.ShutdownGrace > githubRunnerShutdownGrace {
		return errManagedListener
	}
	actual, err := filepath.EvalSymlinks(c.RunnerDir)
	if err != nil || actual != c.RunnerDir {
		return errManagedListener
	}
	path := filepath.Join(c.RunnerDir, "run.sh")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 || info.Mode().Perm()&0022 != 0 {
		return errManagedListener
	}
	f, err := os.Open(path)
	if err != nil {
		return errManagedListener
	}
	hash := sha256.New()
	_, readErr := io.Copy(hash, io.LimitReader(f, 1<<20+1))
	closeErr := f.Close()
	if readErr != nil || closeErr != nil || info.Size() > 1<<20 || hex.EncodeToString(hash.Sum(nil)) != c.ExecutableSHA256 {
		return errManagedListener
	}
	return nil
}

func newManagedListener(c managedListenerConfig) (agentConfirmedContinuation, error) {
	return newManagedListenerWithCapture(c, nil)
}
func newManagedListenerWithCapture(c managedListenerConfig, capture func(context.Context, agentConfirmedLaunch) error) (agentConfirmedContinuation, error) {
	if validateManagedListenerRuntime(c) != nil {
		return nil, errManagedListener
	}
	var used atomic.Bool
	return func(ctx context.Context, launch agentConfirmedLaunch) error {
		if !used.CompareAndSwap(false, true) {
			return errManagedListener
		}
		if ctx == nil || ctx.Err() != nil || launch.componentRef != c.ComponentRef || launch.componentDigest != c.ComponentDigest || validateManagedListenerRuntime(c) != nil || !time.Now().Before(launch.ackDeadline) || !time.Now().Before(launch.expires) {
			return errManagedListener
		}
		// The new contract is Linux-only, independently of a signed descriptor
		// or portable parser. Do not launch/probe any native non-Linux runner.
		if launch.request.Mode == internal.EphemeralRunnerJobModeAttachToQueued && runtime.GOOS != "linux" {
			return errManagedListener
		}
		// This entry owns the standalone driver process and its child process tree.
		if prepareRunnerProcessIsolation() != nil {
			return errManagedListener
		}
		if launch.request.Mode == internal.EphemeralRunnerJobModeAttachToQueued {
			// Reuse the established runtime probes before spending the one-use
			// JIT. Never start a runner if a declared capability is absent.
			required := make(map[string]bool, len(launch.request.RequiredRuntimeCaps))
			for _, cap := range launch.request.RequiredRuntimeCaps {
				cap = strings.ToLower(strings.TrimSpace(cap))
				if cap == "" {
					return errManagedListener
				}
				required[cap] = true
			}
			// Optional tools must not consume the finite ACK budget unless
			// this job actually needs them. Baseline runner probing remains
			// unconditional in the common detector.
			lookPath := func(tool string) (string, error) {
				if !required[tool] && !(required["iac"] && (tool == "terraform" || tool == "tofu")) {
					return "", exec.ErrNotFound
				}
				return exec.LookPath(tool)
			}
			if protectProviderProcessSecrets() != nil {
				return errManagedListener
			}
			probeCtx, stop := context.WithDeadline(ctx, launch.ackDeadline)
			caps := detectRuntimeCapabilities(probeCtx, c.RunnerDir, lookPath, probeRuntimeExecutable)
			expired := probeCtx.Err() != nil
			stop()
			// Reap any owned probe descendants before beginning the runner.
			if cleanupDetachedRunnerProcesses() != nil {
				return errManagedListener
			}
			if expired || internal.RequireEphemeralRunnerCapabilities(launch.request.RequiredRuntimeCaps, caps) != nil || !time.Now().Before(launch.ackDeadline) || !time.Now().Before(launch.expires) {
				return errManagedListener
			}
		}
		duration := c.MaxDuration
		if launch.request.TimeoutSeconds > 0 && time.Duration(launch.request.TimeoutSeconds)*time.Second < duration {
			duration = time.Duration(launch.request.TimeoutSeconds) * time.Second
		}
		work, cancel := context.WithTimeout(ctx, duration)
		defer cancel()
		// Use the existing JIT command, filtered environment and process-group hooks.
		driver := runnerDriver{runnerDir: c.RunnerDir}
		child, err := driver.startRunner(work, launch.encodedJIT)
		if err != nil {
			return errManagedListener
		}
		report := func(phase string, reportCtx context.Context) error {
			bounded, stop := context.WithTimeout(reportCtx, 5*time.Second)
			defer stop()
			status := managedListenerStatus{Contract: "compute.provider-listener-status.v1", OperationID: launch.operationID, TaskID: launch.request.TaskID, LeaseID: launch.leaseID, WorkerID: launch.request.WorkerID, RunnerID: launch.runnerID, AttemptNonce: launch.attemptNonce, AcknowledgedRevision: launch.ackRevision, PID: child.cmd.Process.Pid, Phase: phase, ObservedAt: time.Now().UTC()}
			err := c.Report(bounded, status)
			if err != nil || bounded.Err() != nil {
				return errManagedListener
			}
			return nil
		}
		phase := "process_stopped"
		reaped := false
		var localExit error
		if work.Err() == nil && report("process_started", work) == nil {
			select {
			case localExit = <-child.done:
				reaped = true
				phase = "process_exited"
			case <-work.Done():
			}
		}
		child.cancel()
		// Remove surviving members of the owned process group even after root exit.
		killErr := forceKillRunnerProcessGroup(child.cmd)
		shutdownOK := true
		if !reaped {
			exitErr, stopped := child.waitAfterCancel(c.ShutdownGrace)
			shutdownOK = validateRunnerShutdown(exitErr, stopped) == nil
		}
		treeErr := cleanupDetachedRunnerProcesses()
		if killErr != nil || treeErr != nil || !shutdownOK {
			phase = "process_cleanup_unknown"
		}
		// Record the observation after cancellation without granting fresh authority.
		reportErr := report(phase, context.WithoutCancel(ctx))
		if capture != nil && phase == "process_exited" && reaped && localExit == nil && reportErr == nil && work.Err() == nil && time.Now().Before(launch.expires) {
			return capture(work, launch)
		}
		// No stdout/artifacts/proof is synthesized, even for exit zero. The server
		// alone owns GitHub job correlation, completion, dispatch and runner cleanup.
		return errManagedListener
	}, nil
}
