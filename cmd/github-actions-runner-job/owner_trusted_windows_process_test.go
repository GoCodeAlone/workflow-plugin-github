//go:build windows && amd64

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestOwnerTrustedWindowsProcessFixtureChild(t *testing.T) {
	mode := os.Getenv("GCA_NATIVE_FIXTURE_CHILD")
	if mode == "" {
		return
	}
	marker := os.Getenv("GCA_NATIVE_FIXTURE_MARKER")
	if marker == "" {
		os.Exit(11)
	}
	switch mode {
	case "normal":
		if os.WriteFile(marker, []byte("owned"), 0600) != nil {
			os.Exit(12)
		}
		os.Exit(0)
	case "descendant":
		if os.WriteFile(marker, []byte("owned descendant"), 0600) != nil {
			os.Exit(13)
		}
		time.Sleep(time.Minute)
		os.Exit(14)
	case "parent", "parent_exit":
		self, err := os.Executable()
		if err != nil {
			os.Exit(15)
		}
		cmd := exec.Command(self, "-test.run=^TestOwnerTrustedWindowsProcessFixtureChild$")
		cmd.Env = []string{"SystemRoot=" + os.Getenv("SystemRoot"), "GCA_NATIVE_FIXTURE_CHILD=descendant", "GCA_NATIVE_FIXTURE_MARKER=" + marker}
		if cmd.Start() != nil {
			os.Exit(16)
		}
		if mode == "parent_exit" {
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if raw, e := os.ReadFile(marker); e == nil && string(raw) == "owned descendant" {
					os.Exit(0)
				}
				time.Sleep(25 * time.Millisecond)
			}
			os.Exit(19)
		}
		// Keep the actual child alive so the outer job must terminate the
		// whole descendant tree on cancellation, not just the leader.
		_ = cmd.Wait()
		os.Exit(17)
	default:
		os.Exit(18)
	}
}

func TestOwnerTrustedWindowsOwnedProcessNative(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	systemRoot := os.Getenv("SystemRoot")
	if systemRoot == "" {
		t.Fatal("Windows system root unavailable")
	}
	args := []string{"-test.run=^TestOwnerTrustedWindowsProcessFixtureChild$"}
	env := func(mode, marker string) []string {
		return []string{"SystemRoot=" + systemRoot, "GCA_NATIVE_FIXTURE_CHILD=" + mode, "GCA_NATIVE_FIXTURE_MARKER=" + marker}
	}
	t.Run("known_normal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		marker := filepath.Join(dir, "normal")
		got, err := runOwnerTrustedWindowsOwnedProcess(ctx, time.Now().Add(5*time.Second), self, dir, args, env("normal", marker))
		raw, readErr := os.ReadFile(marker)
		if err != nil || readErr != nil || string(raw) != "owned" || !got.started || !got.exited || !got.jobEmpty || got.exitCode != 0 || got.forcedCleanup || got.pending != nil {
			t.Fatalf("native result not confirmed: %+v %v", got, err)
		}
	})
	t.Run("expired_no_start", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		marker := filepath.Join(dir, "expired")
		got, err := runOwnerTrustedWindowsOwnedProcess(ctx, time.Now().Add(-time.Second), self, dir, args, env("normal", marker))
		if _, statErr := os.Stat(marker); err == nil || got.started || got.pending != nil || !os.IsNotExist(statErr) {
			t.Fatal("expired work started")
		}
	})
	t.Run("leader_zero_with_live_descendant", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		marker := filepath.Join(dir, "descendant-left")
		got, err := runOwnerTrustedWindowsOwnedProcess(ctx, time.Now().Add(5*time.Second), self, dir, args, env("parent_exit", marker))
		raw, readErr := os.ReadFile(marker)
		if readErr != nil || string(raw) != "owned descendant" || err == nil || !got.started || !got.exited || !got.jobEmpty || got.exitCode != 0 || !got.forcedCleanup || got.pending != nil {
			t.Fatalf("forced tree cleanup misreported: %+v %v", got, err)
		}
	})
	t.Run("cancel_owned_descendant", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		marker := filepath.Join(dir, "descendant")
		type observation struct {
			result ownerTrustedWindowsProcessResult
			err    error
		}
		done := make(chan observation, 1)
		go func() {
			r, e := runOwnerTrustedWindowsOwnedProcess(ctx, time.Now().Add(5*time.Second), self, dir, args, env("parent", marker))
			done <- observation{r, e}
		}()
		observed := false
		for ctx.Err() == nil {
			if raw, e := os.ReadFile(marker); e == nil && string(raw) == "owned descendant" {
				observed = true
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(25 * time.Millisecond):
			}
		}
		cancel()
		got := <-done
		if !observed || got.err == nil || !got.result.started || !got.result.exited || !got.result.jobEmpty || got.result.pending != nil {
			t.Fatalf("descendant cleanup not confirmed: observed=%v result=%+v error=%v", observed, got.result, got.err)
		}
	})
}

func TestOwnerTrustedWindowsEnvironment(t *testing.T) {
	if _, err := ownerTrustedWindowsEnvironment([]string{"Path=x", "PATH=y"}); err == nil {
		t.Fatal("case alias accepted")
	}
	if _, err := ownerTrustedWindowsEnvironment([]string{"=C:=x"}); err == nil {
		t.Fatal("drive variable accepted")
	}
	if _, err := ownerTrustedWindowsEnvironment([]string{"Ü=x"}); err == nil {
		t.Fatal("non-ASCII name accepted")
	}
	if _, err := ownerTrustedWindowsEnvironment([]string{"X=a\x00b"}); err == nil {
		t.Fatal("NUL accepted")
	}
	got, err := ownerTrustedWindowsEnvironment([]string{"Z=2", "A=1"})
	want := []uint16{'A', '=', '1', 0, 'Z', '=', '2', 0, 0}
	if err != nil || len(got) != len(want) {
		t.Fatal("invalid block")
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatal("invalid block order")
		}
	}
}

func TestOwnerTrustedWindowsNaturalJobAccounting(t *testing.T) {
	for _, mode := range []string{"eventual_zero", "retained_descendant", "query_unknown", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			cleanup, stopCleanup := context.WithTimeout(context.Background(), time.Second)
			defer stopCleanup()
			normal, stopNormal := context.WithCancel(context.Background())
			defer stopNormal()
			calls := 0
			if mode == "canceled" {
				stopNormal()
			}
			start := time.Now()
			active, err := ownerTrustedWindowsNaturalJobAccounting(cleanup, normal, 1, func() (uint32, error) {
				calls++
				if mode == "query_unknown" {
					return 0, errors.New("unknown accounting")
				}
				if mode == "eventual_zero" && calls == 2 {
					return 0, nil
				}
				return 1, nil
			})
			if time.Since(start) > time.Second {
				t.Fatal("natural accounting exceeded existing cleanup bound")
			}
			switch mode {
			case "eventual_zero":
				if err != nil || active != 0 || calls != 2 {
					t.Fatal("known natural settlement refused")
				}
			case "retained_descendant":
				if err != nil || active != 1 || calls == 0 {
					t.Fatal("retained descendant became empty")
				}
			case "query_unknown":
				if err == nil || calls != 1 {
					t.Fatal("unknown accounting became success")
				}
			case "canceled":
				if err != nil || active != 1 || calls != 0 {
					t.Fatal("canceled cleanup waited on natural completion")
				}
			}
		})
	}
}
