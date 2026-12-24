package githubplugin_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func runnerImageArchitectureSection(t *testing.T, start, end string) string {
	t.Helper()
	data, err := os.ReadFile(".github/scripts/qualify-runner-image.sh")
	if err != nil {
		t.Fatal(err)
	}
	source := string(data)
	begin := strings.Index(source, start)
	if begin < 0 || strings.Count(source, start) != 1 {
		t.Fatalf("missing unique qualifier section %q", start)
	}
	finish := strings.Index(source[begin:], end)
	if finish < 0 {
		t.Fatalf("missing qualifier section boundary %q", end)
	}
	return source[begin : begin+finish]
}

func runnerImageArchitectureShell(t *testing.T, source string, env []string, args ...string) (string, error) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the image qualifier runs in Linux Bash")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", append([]string{"-c", "set -euo pipefail\n" + source, "architecture-fixture"}, args...)...)
	cmd.Env = append(append(os.Environ(), "BASH_ENV=/dev/null", "ENV=/dev/null", "LC_ALL=C"), env...)
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	return string(output), err
}

func TestRunnerImageNativeHostSelection(t *testing.T) {
	gate := runnerImageArchitectureSection(t, `case "$(uname -sm)" in`, `[[ -z "${DOCKER_HOST:-}"`)
	for _, tc := range []struct {
		name, host, platform, refusal string
		args                          []string
	}{
		{name: "amd64_legacy", host: "Linux x86_64", platform: "linux/amd64"},
		{name: "arm64_native", host: "Linux aarch64", platform: "linux/arm64"},
		{name: "arm64_requested", host: "Linux aarch64", platform: "linux/arm64", args: []string{"arm64"}},
		{name: "amd64_requested", host: "Linux x86_64", platform: "linux/amd64", args: []string{"amd64"}},
		{name: "wrong_requested_arm64", host: "Linux x86_64", refusal: "requested architecture does not match native host", args: []string{"arm64"}},
		{name: "wrong_requested_amd64", host: "Linux aarch64", refusal: "requested architecture does not match native host", args: []string{"amd64"}},
		{name: "empty_request", host: "Linux aarch64", refusal: "requested architecture does not match native host", args: []string{""}},
		{name: "extra_request", host: "Linux aarch64", refusal: "requested architecture does not match native host", args: []string{"arm64", "arm64"}},
		{name: "mac_is_not_linux", host: "Darwin arm64", refusal: "unsupported qualification host"},
		{name: "unsupported_linux", host: "Linux riscv64", refusal: "unsupported qualification host"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := "uname() { printf '%s' \"$FIXTURE_HOST\"; }\n" + gate + "printf '%s' \"$platform\"\n"
			output, err := runnerImageArchitectureShell(t, source, []string{"FIXTURE_HOST=" + tc.host, "arch=untrusted", "platform=untrusted"}, tc.args...)
			if tc.refusal != "" {
				if err == nil || !strings.Contains(output, tc.refusal) {
					t.Fatalf("expected native-host refusal: %q, %v", output, err)
				}
			} else if err != nil || output != tc.platform {
				t.Fatalf("platform %q, %v; want %s", output, err, tc.platform)
			}
		})
	}
}

func TestRunnerImageDaemonPlatformAgreement(t *testing.T) {
	gate := runnerImageArchitectureSection(t, "daemon_platform=$(bounded", "git diff --quiet")
	for _, tc := range []struct {
		name, platform, daemon string
		accepted               bool
	}{
		{"amd64", "linux/amd64", "linux/amd64", true},
		{"arm64", "linux/arm64", "linux/arm64", true},
		{"wrong_daemon_arm64", "linux/amd64", "linux/arm64", false},
		{"wrong_daemon_amd64", "linux/arm64", "linux/amd64", false},
		{"wrong_daemon_os", "linux/arm64", "windows/arm64", false},
		{"missing_daemon_identity", "linux/arm64", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := "platform=$FIXTURE_PLATFORM\nbounded() { shift; \"$@\"; }\ndocker() { printf '%s' \"$FIXTURE_DAEMON\"; }\n" + gate
			output, err := runnerImageArchitectureShell(t, source, []string{"FIXTURE_PLATFORM=" + tc.platform, "FIXTURE_DAEMON=" + tc.daemon})
			if (err == nil) != tc.accepted {
				t.Fatalf("daemon gate accepted=%v want %v: %q", err == nil, tc.accepted, output)
			}
			if !tc.accepted && !strings.Contains(output, "local Docker daemon does not match native platform") {
				t.Fatal("daemon mismatch did not use the fail-closed gate")
			}
		})
	}
}

func TestRunnerImageProbePlatformAgreement(t *testing.T) {
	gate := runnerImageArchitectureSection(t, `case "$2:$(uname -sm)" in`, `test "$(sha256sum /usr/local/bin/github-actions-runner-job`)
	for _, tc := range []struct {
		name, platform, host, sdk string
		accepted                  bool
	}{
		{"amd64", "linux/amd64", "Linux x86_64", "go version go1.27.4 linux/amd64", true},
		{"arm64", "linux/arm64", "Linux aarch64", "go version go1.27.4 linux/arm64", true},
		{"wrong_kernel", "linux/arm64", "Linux x86_64", "go version go1.27.4 linux/arm64", false},
		{"wrong_sdk_arch", "linux/arm64", "Linux aarch64", "go version go1.27.4 linux/amd64", false},
		{"wrong_sdk_version", "linux/arm64", "Linux aarch64", "go version go1.27.2 linux/arm64", false},
		{"unsupported_platform", "linux/riscv64", "Linux riscv64", "go version go1.27.4 linux/riscv64", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Execute only identity assertions; no Docker, filesystem probes or build.
			source := "uname() { printf '%s' \"$FIXTURE_HOST\"; }\ngo() { printf '%s' \"$FIXTURE_SDK\"; }\n" + gate
			output, err := runnerImageArchitectureShell(t, source, []string{"FIXTURE_HOST=" + tc.host, "FIXTURE_SDK=" + tc.sdk}, "unused-binary-sha", tc.platform)
			if (err == nil) != tc.accepted {
				t.Fatalf("probe accepted=%v want %v: %q", err == nil, tc.accepted, output)
			}
			if tc.accepted && !strings.Contains(output, "image_platform="+tc.platform) {
				t.Fatal("successful probe did not report its verified platform")
			}
		})
	}
}

func TestRunnerImageNativePlatformWiring(t *testing.T) {
	data, err := os.ReadFile(".github/scripts/qualify-runner-image.sh")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`readonly arch platform`,
		`GOOS=linux GOARCH="$arch" bounded 300 go build`,
		`"$owned/context/dist/github-actions-runner-job-linux-$arch"`,
		`bounded 600 docker build --platform "$platform"`,
		`== "$platform runner" ]]`,
		`"$image_id" -s -- "$binary_sha" "$platform"`,
		`docker version --format '{{.Server.Os}}/{{.Server.Arch}}'`,
		"--network none --read-only --cap-drop ALL",
		"--security-opt no-new-privileges --cpus 2 --memory 3g --memory-swap 3g --pids-limit 128",
		"deadline=$((SECONDS + 1200))",
		"cleanup_deadline=$((deadline + 180))",
		`--user "$runtime_uid:$runtime_gid" --tmpfs "/tmp:rw,noexec,nosuid,nodev,size=64m"`,
		`--mount "type=bind,src=$spec_workspace,dst=/workspace"`,
		`--mount "type=bind,src=$go_workspace,dst=/workspace"`,
		`check_workspace "$spec_workspace"`,
		`check_workspace "$go_workspace"`,
		`source /usr/local/bin/github-actions-runner-job-entrypoint`,
		`prepare_runner_runtime /workspace`,
		`GOPROXY=file:///workspace/proxy`,
		`go test -p=1 -count=1 -mod=mod ./...`,
		`undefined: missingValue`,
		`restore_workspace_permissions && rm -rf -- "$owned"`,
	} {
		if !strings.Contains(string(data), want) {
			t.Errorf("native qualification contract missing %q", want)
		}
	}
}

func TestRunnerImageARM64PullRequestJob(t *testing.T) {
	data, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	source := string(data)
	start := strings.Index(source, "  runner-image-arm64:\n")
	if start < 0 {
		t.Fatal("missing dedicated arm64 qualification job")
	}
	end := strings.Index(source[start:], "  windows-provider-journal:\n")
	if end < 0 {
		t.Fatal("missing existing Windows job boundary")
	}
	job := source[start : start+end]
	for _, want := range []string{
		"    if: github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository",
		"    runs-on: ubuntu-24.04-arm",
		"    permissions:\n      contents: read",
		"actions/checkout@df4cb1c069e1874edd31b4311f1884172cec0e10",
		"actions/setup-go@4a3601121dd01d1626a1e23e37211e3254c1c06c",
		"go-version-file: go.mod",
		"timeout-minutes: 10",
		"GOARCH: arm64",
		"GOWORK: \"off\"",
		"GOTOOLCHAIN: local",
		"CGO_ENABLED: \"0\"",
		"go build -mod=readonly -p=2 -buildvcs=false -o /dev/null ./cmd/github-actions-runner-job",
		"timeout-minutes: 25",
		"run: bash .github/scripts/qualify-runner-image.sh arm64",
	} {
		if !strings.Contains(job, want) {
			t.Errorf("arm64 PR job missing %q", want)
		}
	}
	for _, forbidden := range []string{"packages: write", "contents: write", "setup-qemu", "docker login", "docker push"} {
		if strings.Contains(job, forbidden) {
			t.Errorf("arm64 qualification must not include %q", forbidden)
		}
	}
}

func TestRunnerImageOwnedWorkspaceMountGate(t *testing.T) {
	gate := runnerImageArchitectureSection(t, "check_runtime() {", "check_workspace() {")
	const bind = `[{"Type":"bind","Source":"/owned/spec","Destination":"/workspace","RW":true}]`
	for _, tc := range []struct {
		name, mounts, user, flags, tmpfs string
		accepted                         bool
	}{
		{"correct", bind, "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, true},
		{"tmpfs_manifest", strings.TrimSuffix(bind, "]") + `,{"Type":"tmpfs","Destination":"/tmp"}]`, "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, true},
		{"wrong_bind", strings.Replace(bind, "/owned/spec", "/foreign", 1), "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, false},
		{"other_host_mount", strings.TrimSuffix(bind, "]") + `,{"Type":"bind","Source":"/foreign","Destination":"/home/runner","RW":true}]`, "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, false},
		{"other_volume", strings.TrimSuffix(bind, "]") + `,{"Type":"volume","Destination":"/cache"}]`, "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, false},
		{"readonly_bind", strings.Replace(bind, "true", "false", 1), "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, false},
		{"wrong_user", bind, "0:0", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, false},
		{"writable_root", bind, "1001:1001", "false none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m"}`, false},
		{"executable_tmpfs", bind, "1001:1001", "true none false", `{"/tmp":"rw,exec,nosuid,nodev,size=64m"}`, false},
		{"extra_tmpfs", bind, "1001:1001", "true none false", `{"/tmp":"rw,noexec,nosuid,nodev,size=64m","/extra":"rw"}`, false},
		{"reordered_tmpfs", bind, "1001:1001", "true none false", `{"/tmp":"size=64m,nodev,nosuid,noexec,rw"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const stub = `runtime_uid=1001
runtime_gid=1001
bounded() { shift; "$@"; }
docker() {
  case "$4" in
    *ReadonlyRootfs*) printf '%s' "$FIXTURE_FLAGS" ;;
    *Config.User*) printf '%s' "$FIXTURE_USER" ;;
    *json\ .Mounts*) printf '%s' "$FIXTURE_MOUNTS" ;;
    *HostConfig.Tmpfs*) printf '%s' "$FIXTURE_TMPFS" ;;
    *) return 94 ;;
  esac
}
`
			out, err := runnerImageArchitectureShell(t, stub+gate+"\ncheck_runtime "+strings.Repeat("a", 64)+" /owned/spec", []string{"FIXTURE_FLAGS=" + tc.flags, "FIXTURE_USER=" + tc.user, "FIXTURE_MOUNTS=" + tc.mounts, "FIXTURE_TMPFS=" + tc.tmpfs})
			if (err == nil) != tc.accepted {
				t.Fatalf("runtime gate accepted=%v want %v: %v %s", err == nil, tc.accepted, err, out)
			}
		})
	}
}

func TestRunnerImageOwnedWorkspaceReceiptAndCleanup(t *testing.T) {
	gate := runnerImageArchitectureSection(t, "check_workspace() {", "check_finished() {")
	cleanup := runnerImageArchitectureSection(t, "restore_workspace_permissions() {", "cleanup() {")
	for _, mode := range []string{"owned", "missing_home", "duplicate_home", "symlink_home", "nonprivate_home", "unclean_module_cache"} {
		t.Run(mode, func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("qualifier runs on Linux with Bash")
			}
			owned := t.TempDir()
			workspace := filepath.Join(owned, "go-workspace")
			home := filepath.Join(workspace, ".runner-home.fixture1")
			if err := os.Mkdir(workspace, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(workspace, ".github-actions-runner"), 0755); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "missing_home":
			case "symlink_home":
				if err := os.Symlink(t.TempDir(), home); err != nil {
					t.Fatal(err)
				}
			default:
				if err := os.MkdirAll(filepath.Join(home, "tmp"), 0700); err != nil {
					t.Fatal(err)
				}
				if mode == "duplicate_home" {
					if err := os.Mkdir(filepath.Join(workspace, ".runner-home.fixture2"), 0700); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "nonprivate_home" {
					if err := os.Chmod(home, 0755); err != nil {
						t.Fatal(err)
					}
				}
			}
			env := []string{"owned=" + owned, fmt.Sprintf("runtime_uid=%d", os.Getuid()), fmt.Sprintf("runtime_gid=%d", os.Getgid())}
			out, err := runnerImageArchitectureShell(t, gate+"\ncheck_workspace \"$owned/go-workspace\"", env)
			accepted := mode == "owned" || mode == "unclean_module_cache"
			if (err == nil) != accepted {
				t.Fatalf("workspace receipt accepted=%v want %v: %v %s", err == nil, accepted, err, out)
			}
			if mode == "unclean_module_cache" {
				moduleDir := filepath.Join(home, "go/pkg/mod/example.invalid/dependency@v1.0.0")
				if err := os.MkdirAll(moduleDir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(moduleDir, 0500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(moduleDir, 0700) })
				outside := t.TempDir()
				if err := os.Chmod(outside, 0500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(outside, 0700) })
				if err := os.Symlink(outside, filepath.Join(workspace, "outside-link")); err != nil {
					t.Fatal(err)
				}
				out, err := runnerImageArchitectureShell(t, cleanup+"\nrestore_workspace_permissions", env)
				if err != nil {
					t.Fatalf("restore owned module cache: %v %s", err, out)
				}
				for path, want := range map[string]os.FileMode{moduleDir: 0700, outside: 0500} {
					info, err := os.Stat(path)
					if err != nil || info.Mode().Perm() != want {
						t.Fatalf("%s mode changed unexpectedly: %v %v", path, info, err)
					}
				}
			}
		})
	}
}
