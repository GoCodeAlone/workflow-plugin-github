package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testProxyKey = "COMPUTE_GITHUB_RUNNER_HTTPS_PROXY"

func clearProxyFixture(t *testing.T) {
	t.Helper()
	for _, key := range []string{testProxyKey, "https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY"} {
		old, had := os.LookupEnv(key)
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if had {
				_ = os.Setenv(key, old)
			} else {
				_ = os.Unsetenv(key)
			}
		})
	}
}

func TestOperatorProxyChild(t *testing.T) {
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skip("requires inert POSIX child")
	}
	clearProxyFixture(t)
	t.Setenv(testProxyKey, "http://10.0.2.100:3128")
	t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_TOKEN", "synthetic-provider-secret")
	t.Setenv("GH_TOKEN", "synthetic-github-secret")
	t.Setenv("UNRELATED_AGENT_SECRET", "synthetic-other-secret")
	dir := t.TempDir()
	script := filepath.Join(dir, "run.sh")
	code := "#!/bin/sh\n[ \"$https_proxy\" = 'http://10.0.2.100:3128' ] || exit 20\n[ -z \"${COMPUTE_GITHUB_RUNNER_PROVIDER_TOKEN}${GH_TOKEN}${UNRELATED_AGENT_SECRET}${COMPUTE_GITHUB_RUNNER_HTTPS_PROXY}${no_proxy}${NO_PROXY}${HTTP_PROXY}${HTTPS_PROXY}\" ] || exit 21\n"
	if err := os.WriteFile(script, []byte(code), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d := runnerDriver{runnerDir: dir}
	cmd, err := d.startRunner(ctx, "synthetic-inert-jit")
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.wait(); err != nil {
		t.Fatal(err)
	}
}

func TestOperatorProxyRefusalBeforeChild(t *testing.T) {
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skip("requires inert POSIX child")
	}
	for _, value := range []string{"", "http://user:secret@proxy.invalid:3128", "http://proxy.invalid:3128?secret=x", "http://proxy.invalid:3128#x", "https://proxy.invalid:3128", "http://proxy.invalid", "http://proxy.invalid:0", "http://proxy.invalid:65536", "http://proxy.invalid:3128/", " http://proxy.invalid:3128", strings.Repeat("x", 2049)} {
		t.Run(value[:min(len(value), 50)], func(t *testing.T) {
			clearProxyFixture(t)
			t.Setenv(testProxyKey, value)
			dir := t.TempDir()
			marker := filepath.Join(dir, "started")
			script := filepath.Join(dir, "run.sh")
			if err := os.WriteFile(script, []byte("#!/bin/sh\ntouch started\n"), 0700); err != nil {
				t.Fatal(err)
			}
			cmd, err := startCommand(context.Background(), script, dir)
			if cmd != nil {
				_ = cmd.wait()
			}
			if err == nil {
				t.Error("invalid proxy accepted")
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Error("child started")
			}
		})
	}
}

func TestOperatorProxyConflicts(t *testing.T) {
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skip("requires inert POSIX child")
	}
	for _, key := range []string{"https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY", ".env"} {
		t.Run(key, func(t *testing.T) {
			clearProxyFixture(t)
			t.Setenv(testProxyKey, "http://10.0.2.100:3128")
			dir := t.TempDir()
			script := filepath.Join(dir, "run.sh")
			if err := os.WriteFile(script, []byte("#!/bin/sh\ntouch started\n"), 0700); err != nil {
				t.Fatal(err)
			}
			if key == ".env" {
				if err := os.WriteFile(filepath.Join(dir, key), []byte("https_proxy=http://other.invalid:3128\n"), 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				t.Setenv(key, "conflicting-synthetic-setting")
			}
			cmd, err := startCommand(context.Background(), script, dir)
			if cmd != nil {
				_ = cmd.wait()
			}
			if err == nil {
				t.Error("conflicting configuration accepted")
			}
			if _, err := os.Stat(filepath.Join(dir, "started")); !os.IsNotExist(err) {
				t.Error("child started")
			}
		})
	}
}

func TestOperatorProxyUnsetPreservesChildEnvironment(t *testing.T) {
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skip("requires inert POSIX child")
	}
	clearProxyFixture(t)
	t.Setenv("https_proxy", "http://unrelated.invalid:3128")
	t.Setenv("NO_PROXY", "*")
	dir := t.TempDir()
	script := filepath.Join(dir, "run.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\n[ -z \"${https_proxy}${NO_PROXY}\" ]\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd, err := startCommand(ctx, script, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.wait(); err != nil {
		t.Fatal(err)
	}
}

func TestOperatorProxyValidatedEnvironment(t *testing.T) {
	for _, proxy := range []string{"http://proxy.invalid:3128", "http://127.0.0.1:3128", "http://[::1]:3128"} {
		t.Run(proxy, func(t *testing.T) {
			clearProxyFixture(t)
			t.Setenv(testProxyKey, proxy)
			env, err := runnerChildEnvironment(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, e := range env {
				if e == "https_proxy="+proxy {
					count++
				}
			}
			if count != 1 {
				t.Fatal("expected exactly one validated proxy")
			}
		})
	}
}

func TestOperatorProxyDotEnvSymlinkRefused(t *testing.T) {
	clearProxyFixture(t)
	t.Setenv(testProxyKey, "http://10.0.2.100:3128")
	dir := t.TempDir()
	if err := os.Symlink(filepath.Join(dir, "absent"), filepath.Join(dir, ".env")); err != nil {
		t.Skip("symlink unavailable")
	}
	if _, err := runnerChildEnvironment(dir); err == nil {
		t.Fatal("ambiguous runner .env accepted")
	}
}

func TestOperatorProxyDirectoryRefusal(t *testing.T) {
	clearProxyFixture(t)
	t.Setenv(testProxyKey, "http://10.0.2.100:3128")
	root := t.TempDir()
	for _, dir := range []string{"", ".", "relative", root + string(os.PathSeparator) + ".", root + string(os.PathSeparator) + "child" + string(os.PathSeparator) + ".."} {
		t.Run(dir, func(t *testing.T) {
			// A nonexistent executable distinguishes prelaunch policy refusal from
			// exec failure without creating or executing any candidate.
			child, err := startCommand(context.Background(), filepath.Join(root, "nonexistent"), dir)
			if child != nil || err == nil || !strings.Contains(err.Error(), "absolute canonical runner directory") {
				t.Fatalf("wrong refusal: %v", err)
			}
		})
	}
}

func TestOperatorProxyUnsetDirectoryCompatibility(t *testing.T) {
	clearProxyFixture(t)
	if _, err := runnerChildEnvironment("."); err != nil {
		t.Fatal(err)
	}
}
