package githubplugin_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Exercise the actual qualification gate with inert compiler-version reports.
// This does not build or run an image; hosted image qualification remains required.
func TestRunnerImageQualificationCompilerSelection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the image qualifier runs on Linux with Bash")
	}
	source, err := os.ReadFile(".github/scripts/qualify-runner-image.sh")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	const start = "compiler=$(bounded 10 go env GOVERSION)\n"
	const end = "printf 'source_commit=%s source_tree=%s compiler=%s\\n'"
	begin := strings.Index(text, start)
	finish := strings.Index(text, end)
	if begin < 0 || finish <= begin || strings.Count(text, start) != 1 || strings.Count(text, end) != 1 {
		t.Fatal("could not identify the unique compiler gate in the real image qualifier")
	}
	gate := text[begin:finish]
	for _, tc := range []struct {
		name, module, compiler string
		accepted               bool
	}{
		{"preferred_toolchain", "go 1.26.9\n\ntoolchain go1.27.4\n", "go1.27.4", true},
		{"minimum_is_not_preferred", "go 1.26.9\n\ntoolchain go1.27.4\n", "go1.26.9", false},
		{"wrong_patch", "go 1.26.9\n\ntoolchain go1.27.4\n", "go1.27.3", false},
		{"newer_is_not_exact", "go 1.26.9\n\ntoolchain go1.27.4\n", "go1.28.0", false},
		{"minimum_without_toolchain", "go 1.26.9\n", "go1.26.9", true},
		{"wrong_minimum_without_toolchain", "go 1.26.9\n", "go1.27.4", false},
		{"default_toolchain", "go 1.26.9\n\ntoolchain default\n", "go1.26.9", true},
		{"comments_and_spacing", "// toolchain go1.28.0\n go 1.26.9 // minimum\n\ttoolchain go1.27.4 // preferred\n", "go1.27.4", true},
		{"no_version", "// no compiler selection\n", "go1.27.4", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owned := t.TempDir()
			dir := filepath.Join(owned, "build-source")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.invalid/qualifier\n\n"+tc.module), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// Only the compiler gate is extracted. No Docker, Git, module fetch,
			// build, credentials, or runtime cleanup path is executed.
			cmd := exec.CommandContext(ctx, "bash", "-c", `set -euo pipefail
owned=$1
reported=$2
bounded() { shift; "$@"; }
go() {
  [[ "$#" == 2 && "$1" == env && "$2" == GOVERSION ]]
  printf '%s\n' "$reported"
}
`+gate, "qualifier-compiler-test", owned, tc.compiler)
			cmd.Env = append(os.Environ(), "BASH_ENV=/dev/null", "ENV=/dev/null", "LC_ALL=C")
			output, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("compiler gate exceeded deadline: %v", ctx.Err())
			}
			if (err == nil) != tc.accepted {
				t.Fatalf("compiler gate accepted=%v, want %v (compiler %s): %v\n%s", err == nil, tc.accepted, tc.compiler, err, output)
			}
		})
	}
}
