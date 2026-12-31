//go:build windows && amd64

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The existing public hosted Windows lane supplies only the checksum-pinned
// official archive, never a JIT or provider credential. The real pinned
// listener --version must execute under the actual owned JobObject and settle
// without forced termination. This does not qualify a GitHub job or group.
func TestOwnerTrustedWindowsOfficialArchiveNative(t *testing.T) {
	archive := os.Getenv("OWNER_TRUSTED_WINDOWS_OFFICIAL_ARCHIVE")
	if archive == "" {
		t.Skip("explicit checksum-pinned official archive required")
	}
	attempt := ownerTrustedWindowsFixtureDirectory(t, t.TempDir(), "official", true)
	work, stop := context.WithTimeout(context.Background(), 2*time.Minute)
	p, err := prepareOwnerTrustedWindowsPackage(work, archive, attempt)
	stop()
	if err != nil || p == nil {
		t.Fatalf("official native package preparation refused: %v", err)
	}
	defer func() {
		if err := p.close(); err != nil {
			t.Fatal(err)
		}
	}()
	if p.listenerDigest != ownerTrustedWindowsRunnerListenerSHA256 {
		t.Fatal("official listener identity changed")
	}
	systemRoot, err := ownerTrustedWindowsSystemRoot()
	if err != nil {
		t.Fatal(err)
	}
	env, err := ownerTrustedWindowsRunnerEnvironment(p, filepath.Join(systemRoot, "System32"), systemRoot, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	got, err := runOwnerTrustedWindowsOwnedProcess(ctx, deadline, filepath.Join(p.runnerDir, "bin", "Runner.Listener.exe"), p.runnerDir, []string{"--version"}, env)
	if err != nil || !got.started || !got.exited || !got.jobEmpty || got.exitCode != 0 || got.forcedCleanup || got.pending != nil {
		t.Fatalf("official native listener probe not confirmed: %+v %v", got, err)
	}
}
