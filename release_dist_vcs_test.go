package githubplugin_test

import (
	"context"
	"debug/buildinfo"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Use real Git and Go build metadata in an owned, dependency-free repository.
// This does not invoke GoReleaser, Docker, release tooling, or built executables.
func TestReleaseGeneratedDistVCS(t *testing.T) {
	ignore, err := os.ReadFile(".gitignore")
	if err != nil {
		t.Fatal(err)
	}
	ignored, unignored, err := releaseDistIgnoreFixtures(string(ignore))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		ignore string
		dirty  string
	}{
		{"unignored_output_control", unignored, "true"},
		{"ignored_release_and_image_outputs", ignored, "false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, cache, gitConfig := t.TempDir(), t.TempDir(), t.TempDir()
			env := make([]string, 0, len(os.Environ())+16)
			for _, entry := range os.Environ() {
				key, _, _ := strings.Cut(entry, "=")
				if strings.HasPrefix(key, "GIT_") || strings.HasPrefix(key, "GO") || key == "CGO_ENABLED" {
					continue
				}
				env = append(env, entry)
			}
			env = append(env,
				"GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
				"GOWORK=off", "GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "CGO_ENABLED=0",
				"GOPROXY=off", "GONOPROXY=none", "GOVCS=*:off", "GOSUMDB=off",
				"GOCACHE="+filepath.Join(cache, "build"), "GOMODCACHE="+filepath.Join(cache, "modules"),
				"GOPATH="+filepath.Join(cache, "gopath"), "GOMAXPROCS=2")
			run := func(extra []string, name string, args ...string) string {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
				defer cancel()
				cmd := exec.CommandContext(ctx, name, args...)
				cmd.Dir, cmd.Env = root, append(append([]string{}, env...), extra...)
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("%s failed: %v\n%s", name, err, out)
				}
				return strings.TrimSpace(string(out))
			}
			git := func(args ...string) string {
				t.Helper()
				return run(nil, "git", append([]string{
					"-c", "core.hooksPath=" + gitConfig,
					"-c", "core.excludesFile=" + filepath.Join(gitConfig, "ignore"),
					"-c", "user.name=Release fixture", "-c", "user.email=fixture@example.invalid",
					"-c", "commit.gpgSign=false",
				}, args...)...)
			}
			write := func(name, body string) {
				t.Helper()
				path := filepath.Join(root, name)
				if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(gitConfig, "ignore"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			git("init", "--quiet", "--template="+gitConfig)
			write(".gitignore", tc.ignore)
			write("go.mod", "module example.invalid/release-dist-probe\n\ngo 1.26.9\n")
			write("main.go", "package main\nfunc main() {}\n")
			git("add", "--", ".gitignore", "go.mod", "main.go")
			git("commit", "--quiet", "-m", "owned release fixture")
			revision := git("rev-parse", "--verify", "HEAD")
			goName := "go"
			if runtime.GOOS == "windows" {
				goName += ".exe"
			}
			goTool := filepath.Join(runtime.GOROOT(), "bin", goName)
			t.Log(run(nil, goTool, "version"))
			check := func(output, dirty string, target []string) {
				t.Helper()
				run(target, goTool, "build", "-p=2", "-mod=readonly", "-buildvcs=true", "-o", output, ".")
				info, err := buildinfo.ReadFile(output)
				if err != nil {
					t.Fatal(err)
				}
				want := map[string]string{"vcs": "git", "vcs.revision": revision, "vcs.modified": dirty}
				seen := make(map[string]bool)
				for _, setting := range info.Settings {
					if expected, ok := want[setting.Key]; ok {
						if seen[setting.Key] || setting.Value != expected {
							t.Fatalf("%s = %q, want %q with no duplicate", setting.Key, setting.Value, expected)
						}
						seen[setting.Key] = true
					}
				}
				if len(seen) != len(want) || git("rev-parse", "--verify", "HEAD") != revision {
					t.Fatal("missing build identity or changed source revision")
				}
			}
			// GoReleaser creates metadata before building; the image job creates
			// dist before writing each target. Keep both outputs in the context.
			write("dist/artifacts.json", "[]\n")
			write(".goreleaser-rendered-fixture/plugin.json", "{}\n")
			check(filepath.Join(root, "dist", "release-probe"), tc.dirty, nil)
			for _, arch := range []string{"amd64", "arm64"} {
				output := filepath.Join(root, "dist", "github-actions-runner-job-linux-"+arch)
				check(output, tc.dirty, []string{"GOOS=linux", "GOARCH=" + arch})
				if info, err := os.Stat(output); err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
					t.Fatal("generated Docker COPY input is missing or empty")
				}
			}
			if tc.dirty == "false" {
				if status := git("status", "--porcelain=v1", "--untracked-files=all"); status != "" {
					t.Fatalf("generated outputs dirtied source: %s", status)
				}
				// Root-only output ignoring must preserve unrelated untracked
				// files, nested dist directories, and tracked source edits.
				external := filepath.Join(t.TempDir(), "dirty-probe")
				for _, name := range []string{"must-stay-visible.txt", "nested/dist/must-stay-visible.txt"} {
					write(name, "untracked fixture\n")
					check(external, "true", nil)
					if err := os.Remove(filepath.Join(root, name)); err != nil {
						t.Fatal(err)
					}
				}
				write("main.go", "package main\nfunc main() {}\n// tracked fixture edit\n")
				check(external, "true", nil)
			}
		})
	}
}

func releaseDistIgnoreFixtures(input string) (string, string, error) {
	ignored := strings.ReplaceAll(input, "\r\n", "\n")
	if strings.Contains(ignored, "\r") || !strings.HasSuffix(ignored, "\n") {
		return "", "", fmt.Errorf("ignore fixture requires LF or CRLF lines with a final newline")
	}
	var unignored strings.Builder
	rules := 0
	for _, line := range strings.SplitAfter(ignored, "\n") {
		if line == "/dist/\n" {
			rules++
			continue
		}
		unignored.WriteString(line)
	}
	if rules != 1 {
		return "", "", fmt.Errorf("ignore fixture requires exactly one root /dist/ rule, got %d", rules)
	}
	return ignored, unignored.String(), nil
}

func TestReleaseDistIgnoreFixtureLineEndings(t *testing.T) {
	const ignored = "bin/\n.goreleaser-rendered-*\n/dist/\n"
	const unignored = "bin/\n.goreleaser-rendered-*\n"
	for _, tc := range []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"LF", ignored, false},
		{"CRLF", strings.ReplaceAll(ignored, "\n", "\r\n"), false},
		{"bare_CR", strings.Replace(ignored, "\n", "\r", 1), true},
		{"missing_rule", unignored, true},
		{"duplicate_rule", ignored + "/dist/\n", true},
		{"missing_final_newline", strings.TrimSuffix(ignored, "\n"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual, control, err := releaseDistIgnoreFixtures(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatal("malformed ignore fixture was accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if actual != ignored || control != unignored {
				t.Fatal("line-ending normalization or exact rule removal changed fixture bytes")
			}
		})
	}
}
