//go:build unix

package main

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// Run the actual packaged entrypoint with only its two immutable image paths
// replaced by owned fixture paths (no test-only environment hook in the image).
func runPackagedEntrypoint(t *testing.T, workspace string, overrides map[string]string, body string, sourceSetup bool) (string, error) {
	t.Helper()
	fixture := t.TempDir()
	archive := filepath.Join(fixture, "runner.tar.gz")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	z := gzip.NewWriter(f)
	tw := tar.NewWriter(z)
	for _, name := range []string{"config.sh", "run.sh"} {
		content := []byte("#!/bin/sh\nexit 0\n")
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0700, Size: int64(len(content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(content); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	listener := filepath.Join(fixture, "listener")
	if err := os.WriteFile(listener, []byte("#!/usr/bin/env bash\nset -euo pipefail\n"+body+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("entrypoint.sh")
	if err != nil {
		t.Fatal(err)
	}
	script := string(raw)
	const launch = `exec /usr/local/bin/github-actions-runner-job "$@"`
	if strings.Count(script, launch) != 1 {
		t.Fatal("expected immutable runner launch")
	}
	script = strings.Replace(script, launch, `exec "$FIXTURE_LISTENER" "$@"`, 1)
	if strings.Count(script, "prepare_runner_runtime /workspace") != 1 {
		t.Fatal("entrypoint must use immutable workspace mount")
	}
	script = strings.Replace(script, "prepare_runner_runtime /workspace", `prepare_runner_runtime "$FIXTURE_WORKSPACE"`, 1)
	path := filepath.Join(fixture, "entrypoint.sh")
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	// Match the fresh OCI image's trusted default sentinels, not the host HOME.
	values := map[string]string{"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "HOME": workspace, "TMPDIR": workspace, "TMP": workspace, "TEMP": workspace, "GITHUB_ACTIONS_RUNNER_DIR": filepath.Join(workspace, ".github-actions-runner"), "GITHUB_ACTIONS_RUNNER_ARCHIVE": archive, "FIXTURE_WORKSPACE": workspace, "FIXTURE_LISTENER": listener}
	for k, v := range overrides {
		values[k] = v
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/bash", path)
	if sourceSetup {
		cmd = exec.CommandContext(ctx, "/bin/bash", "-c", `source "$1"
export FIXTURE_SOURCE_READY=1
prepare_runner_runtime "$FIXTURE_WORKSPACE"
exec "$FIXTURE_LISTENER"`, "fixture", path)
	}
	cmd.Dir = workspace
	for k, v := range values {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	raw, err = cmd.CombinedOutput()
	return string(raw), err
}

func entrypointWorkspace(t *testing.T) string {
	t.Helper()
	p, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

const envReceipt = `printf '%s\n' "$HOME" "$TMPDIR" "$TMP" "$TEMP" "$GITHUB_ACTIONS_RUNNER_DIR"`

func TestPackagedRunnerEntrypointIsolatesHomeAndTemp(t *testing.T) {
	workspace := entrypointWorkspace(t)
	var first string
	for range 2 {
		out, err := runPackagedEntrypoint(t, workspace, nil, envReceipt, false)
		if err != nil {
			t.Fatalf("entrypoint: %v: %s", err, out)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 5 {
			t.Fatalf("unexpected environment receipt: %q", out)
		}
		home, tmp := lines[0], lines[1]
		if !strings.HasPrefix(home, filepath.Join(workspace, ".runner-home.")) || tmp != filepath.Join(home, "tmp") || lines[2] != tmp || lines[3] != tmp || lines[4] != filepath.Join(workspace, ".github-actions-runner") {
			t.Fatalf("home/temp not privately workspace-bound: %q", out)
		}
		for _, dir := range []string{home, tmp} {
			info, err := os.Lstat(dir)
			if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
				t.Fatalf("private directory %s: %v %v", dir, info, err)
			}
		}
		if first == "" {
			first = home
			if err := os.WriteFile(filepath.Join(home, "sentinel"), []byte("first"), 0600); err != nil {
				t.Fatal(err)
			}
		} else if home == first {
			t.Fatal("invocation reused previous HOME")
		} else if _, err := os.Stat(filepath.Join(home, "sentinel")); !os.IsNotExist(err) {
			t.Fatal("previous invocation cache residue visible")
		}
	}
}

func TestPackagedRunnerEntrypointPreservesScopedExplicitPaths(t *testing.T) {
	workspace := entrypointWorkspace(t)
	home, tmp, other := filepath.Join(workspace, "custom/home"), filepath.Join(workspace, "custom/tmp"), filepath.Join(workspace, "custom/temporary")
	out, err := runPackagedEntrypoint(t, workspace, map[string]string{"HOME": home, "TMPDIR": tmp, "TEMP": other}, envReceipt, false)
	if err != nil {
		t.Fatalf("valid configured paths: %v: %s", err, out)
	}
	want := strings.Join([]string{home, tmp, tmp, other, filepath.Join(workspace, ".github-actions-runner")}, "\n") + "\n"
	if out != want {
		t.Fatalf("configured paths drift: %q, want %q", out, want)
	}
	for _, dir := range []string{home, tmp, other} {
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
			t.Fatalf("explicit directory %s: %v %v", dir, info, err)
		}
	}
}

func TestPackagedRunnerEntrypointRejectsEscapingPaths(t *testing.T) {
	for _, key := range []string{"HOME", "TMPDIR", "TMP", "TEMP", "GITHUB_ACTIONS_RUNNER_DIR"} {
		t.Run(key, func(t *testing.T) {
			workspace, outside := entrypointWorkspace(t), entrypointWorkspace(t)
			if err := os.Symlink(outside, filepath.Join(workspace, "linked")); err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{filepath.Join(outside, "forbidden"), filepath.Join(workspace, "linked", "forbidden"), workspace + "/../forbidden", "relative"} {
				out, err := runPackagedEntrypoint(t, workspace, map[string]string{key: path}, `printf 'unexpected-runner-exec\n'`, false)
				if err == nil || strings.Contains(out, "unexpected-runner-exec") {
					t.Fatalf("unsafe %s path accepted %q: %v %q", key, path, err, out)
				}
				if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
					t.Fatalf("external path affected: %v %v", entries, err)
				}
			}
		})
	}
}

func TestPackagedRunnerEntrypointDefaultGoDependencyEnvironment(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	workspace := entrypointWorkspace(t)
	// Go creates immutable module directories. Match the task workspace owner
	// cleanup behavior without changing the actual default Go cache policy.
	t.Cleanup(func() {
		if err := filepath.WalkDir(workspace, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return os.Chmod(path, 0700)
			}
			return nil
		}); err != nil {
			t.Errorf("cleanup owned test workspace: %v", err)
		}
	})
	proxy := filepath.Join(t.TempDir(), "proxy")
	dep := filepath.Join(proxy, "example.test", "dependency", "@v")
	if err := os.MkdirAll(dep, 0700); err != nil {
		t.Fatal(err)
	}
	const module = "example.test/dependency"
	const version = "v1.0.0"
	const mod = "module " + module + "\n\ngo 1.27.2\n"
	for name, data := range map[string]string{version + ".mod": mod, version + ".info": `{"Version":"v1.0.0","Time":"2026-01-01T00:00:00Z"}`} {
		if err := os.WriteFile(filepath.Join(dep, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.Create(filepath.Join(dep, version+".zip"))
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(file)
	for name, data := range map[string]string{"go.mod": mod, "dependency.go": "package dependency\nfunc Value() string { return \"one\" }\n"} {
		w, err := zw.Create(module + "@" + version + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = w.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(workspace, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "go.mod"), []byte("module example.test/consumer\n\ngo 1.27.2\n\nrequire "+module+" "+version+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "consumer_test.go"), []byte(`package consumer
import ("testing"; "example.test/dependency")
func TestDependency(t *testing.T) { if dependency.Value()!="one" {t.Fatal("wrong dependency version")} }
`), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := runPackagedEntrypoint(t, workspace, map[string]string{"FIXTURE_GO": goBin, "FIXTURE_SOURCE": source, "FIXTURE_PROXY": "file://" + proxy}, envReceipt+`
[[ "${FIXTURE_SOURCE_READY:-}" == 1 ]]
cd "$FIXTURE_SOURCE"
export GOPROXY="$FIXTURE_PROXY" GOSUMDB=off GOENV=off GOWORK=off GOTOOLCHAIN=local GOAUTH=off GOMAXPROCS=2
"$FIXTURE_GO" env GOCACHE GOMODCACHE GOPATH
"$FIXTURE_GO" test -p=2 -mod=mod ./...
`, true)
	if err != nil {
		t.Fatalf("actual offline go dependency build/test: %v: %s", err, out)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) < 9 {
		t.Fatalf("missing actual Go environment and result: %q", out)
	}
	home := lines[0]
	cache := filepath.Join(home, ".cache", "go-build")
	if runtime.GOOS == "darwin" {
		cache = filepath.Join(home, "Library", "Caches", "go-build")
	}
	if !strings.HasPrefix(home, filepath.Join(workspace, ".runner-home.")) || lines[5] != cache || lines[6] != filepath.Join(home, "go", "pkg", "mod") || lines[7] != filepath.Join(home, "go") {
		t.Fatalf("Go default caches not in private HOME: %q", out)
	}
	if !strings.Contains(out, "ok  \texample.test/consumer") && !strings.Contains(out, "ok\t"+"example.test/consumer") {
		t.Fatalf("missing real Go test success: %q", out)
	}
	if _, err := os.Stat(filepath.Join(home, "go", "pkg", "mod", module+"@"+version, "dependency.go")); err != nil {
		t.Fatal("actual module not cached inside private HOME", err)
	}
	// The real listener launch allowlist preserves the package-provided roots,
	// not ambient Go-specific variables from the provider process.
	for _, pair := range []string{"HOME=" + home, "TMPDIR=" + lines[1], "TMP=" + lines[2], "TEMP=" + lines[3]} {
		k, v, _ := strings.Cut(pair, "=")
		t.Setenv(k, v)
	}
	for _, name := range []string{"GOCACHE", "GOMODCACHE", "GOPATH", "GOTMPDIR"} {
		t.Setenv(name, "synthetic-untrusted-provider-environment")
	}
	environment := runnerProcessEnvironment()
	for _, pair := range []string{"HOME=" + home, "TMPDIR=" + lines[1], "TMP=" + lines[2], "TEMP=" + lines[3]} {
		if !slices.Contains(environment, pair) {
			t.Fatalf("listener environment omitted %s", strings.SplitN(pair, "=", 2)[0])
		}
	}
	for _, entry := range environment {
		if strings.Contains(entry, "synthetic-untrusted-provider-environment") {
			t.Fatal("listener inherited provider Go cache environment")
		}
	}
}
