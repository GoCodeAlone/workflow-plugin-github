package githubplugin_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestRunnerImageSDKArchitecturePins(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the image architecture selector is a POSIX shell block")
	}
	data, err := os.ReadFile("cmd/github-actions-runner-job/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	source := string(data)
	const start = "case \"$TARGETARCH\" in"
	begin := strings.Index(source, start)
	if begin < 0 || strings.Count(source, start) != 1 {
		t.Fatal("missing unique SDK archive architecture selector")
	}
	finish := strings.Index(source[begin:], "esac;")
	if finish < 0 {
		t.Fatal("unterminated SDK architecture selector")
	}
	selector := strings.ReplaceAll(source[begin:begin+finish+len("esac;")], "\\\n", "")
	for _, tc := range []struct {
		arch, checksum string
	}{
		{"amd64", "7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840"},
		{"arm64", "3392582988a273a87ab5043ee1b2c9c17a2c3c00580bf9326c47a2e0aaaeac92"},
		{"unsupported", ""},
	} {
		t.Run(tc.arch, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// Execute only the real selector: no download, extraction, or Docker.
			cmd := exec.CommandContext(ctx, "sh", "-c", "set -eu\nTARGETARCH=$1\n"+selector+"\nprintf '%s' \"$go_sha256\"", "sdk-selector-test", tc.arch)
			cmd.Env = append(os.Environ(), "ENV=/dev/null", "LC_ALL=C")
			got, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			if tc.checksum == "" {
				if err == nil {
					t.Fatal("unsupported SDK architecture accepted")
				}
				return
			}
			if err != nil || string(got) != tc.checksum {
				t.Fatalf("SDK archive selection: %q, %v; want %s", got, err, tc.checksum)
			}
		})
	}
}

// Exercise the actual Actions Runner selector without fetching or executing it.
func TestRunnerImageActionsRunnerArchitecturePins(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the image architecture selector is a POSIX shell block")
	}
	data, err := os.ReadFile("cmd/github-actions-runner-job/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	source := string(data)
	const version = "ARG ACTIONS_RUNNER_VERSION=2.338.2\n"
	if strings.Count(source, "ARG ACTIONS_RUNNER_VERSION=") != 1 || !strings.Contains(source, version) {
		t.Fatal("Actions Runner version must match the reviewed official release")
	}
	const start = "runner_arch=\"${TARGETARCH}\";"
	begin := strings.Index(source, start)
	if begin < 0 || strings.Count(source, start) != 1 {
		t.Fatal("missing unique Actions Runner architecture selector")
	}
	finish := strings.Index(source[begin:], "esac;")
	if finish < 0 {
		t.Fatal("unterminated Actions Runner architecture selector")
	}
	selector := strings.ReplaceAll(source[begin:begin+finish+len("esac;")], "\\\n", "")
	for _, tc := range []struct{ arch, want string }{
		{"amd64", "x64 baebf204307bac6193480852732f0aba2ae97b6c5597c244f4d5558390147c40"},
		{"arm64", "arm64 670adb2f268fe21dcbb58b3db0e0aa9d5b3bddfe2c651481336e561ff86de945"},
		{"unsupported", ""},
	} {
		t.Run(tc.arch, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", "-c", "set -eu\nTARGETARCH=$1\n"+selector+"\nprintf '%s %s' \"$runner_arch\" \"$runner_sha256\"", "runner-selector-test", tc.arch)
			cmd.Env = append(os.Environ(), "ENV=/dev/null", "LC_ALL=C")
			got, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			if tc.want == "" {
				if err == nil {
					t.Fatal("unsupported Actions Runner architecture accepted")
				}
				return
			}
			if err != nil || string(got) != tc.want {
				t.Fatalf("Actions Runner archive selection: %q, %v; want %s", got, err, tc.want)
			}
		})
	}
}

func TestRunnerImageSDKInstallAndQualificationContract(t *testing.T) {
	data, err := os.ReadFile("cmd/github-actions-runner-job/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	dockerfile := string(data)
	for _, want := range []string{
		"FROM mcr.microsoft.com/dotnet/runtime-deps:8.0-jammy",
		"test ! -e /usr/local/go",
		"https://go.dev/dl/go1.27.4.linux-${TARGETARCH}.tar.gz",
		"rm /tmp/go-sdk.tar.gz",
		"ENV PATH=\"/usr/local/go/bin:${PATH}\"",
		"USER runner",
		"x64) runner_sha256=\"baebf204307bac6193480852732f0aba2ae97b6c5597c244f4d5558390147c40\"",
		"arm64) runner_sha256=\"670adb2f268fe21dcbb58b3db0e0aa9d5b3bddfe2c651481336e561ff86de945\"",
	} {
		if !strings.Contains(dockerfile, want) {
			t.Errorf("SDK recipe or preserved runner contract missing %q", want)
		}
	}
	if strings.Contains(dockerfile, "AS go-toolchain") || strings.Contains(dockerfile, "COPY --from=go-toolchain") {
		t.Error("old bundled Go image stage must not override the verified SDK")
	}
	verify := strings.Index(dockerfile, "echo \"${go_sha256}  /tmp/go-sdk.tar.gz\" | sha256sum -c -;")
	extract := strings.Index(dockerfile, "tar -xzf /tmp/go-sdk.tar.gz -C /usr/local;")
	if verify < 0 || extract <= verify {
		t.Error("the fixed archive must be checksum-verified before extraction")
	}
	script, err := os.ReadFile(".github/scripts/qualify-runner-image.sh")
	if err != nil {
		t.Fatal(err)
	}
	hashGuard := fmt.Sprintf(`[[ "$(sha256sum "$dockerfile" | cut -d' ' -f1)" == %x ]]`, sha256.Sum256(data))
	if !strings.Contains(string(script), hashGuard) {
		t.Error("image qualifier Dockerfile identity differs from the actual recipe")
	}
	if !strings.Contains(string(script), "test \"$(go version)\" = \"go version go1.27.4 $2\"") {
		t.Error("real image probe must verify the new bundled SDK version")
	}
}
