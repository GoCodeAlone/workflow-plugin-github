package githubplugin_test

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Execute the actual release workflow selector against inert artifact files
// and a recording wfctl. No build, archive, Docker, or release is invoked.
func TestReleaseRequiresExactNativeCapabilityBinary(t *testing.T) {
	data, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	const archiveMarker = "      - name: Verify shipped plugin.json carries tag (post-build)\n        run: |\n"
	const nativeMarker = "      - name: Verify capabilities (runtime truth-check)\n        run: |\n"
	const custodyMarker = "      - name: Capture exact draft asset custody\n"
	const receiptMarker = "      - name: Upload exact draft custody receipt\n"
	const runID = "12345"
	const runAttempt = "1"
	const releaseDirName = "workflow-plugin-github-release-verify-" + runID + "-" + runAttempt
	workflow := string(data)
	if strings.Count(workflow, archiveMarker) != 1 || strings.Count(workflow, nativeMarker) != 1 ||
		strings.Count(workflow, custodyMarker) != 1 || strings.Count(workflow, receiptMarker) != 1 ||
		strings.Index(workflow, archiveMarker) >= strings.Index(workflow, nativeMarker) ||
		strings.Index(workflow, nativeMarker) >= strings.Index(workflow, custodyMarker) ||
		strings.Index(workflow, custodyMarker) >= strings.Index(workflow, receiptMarker) ||
		strings.Contains(workflow, "gh release edit") {
		t.Fatal("native capability verification must follow shipped manifest validation and precede draft custody and receipt, without automatic publication")
	}
	step := func(marker string) string {
		_, after, _ := strings.Cut(workflow, marker)
		var lines []string
		for _, line := range strings.Split(after, "\n") {
			if !strings.HasPrefix(line, "          ") {
				break
			}
			lines = append(lines, strings.TrimPrefix(line, "          "))
		}
		return strings.Join(lines, "\n")
	}
	script := step(archiveMarker) + "\n" + step(nativeMarker)
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatal("bash required", err)
	}
	jq, err := exec.LookPath("jq")
	if err != nil {
		t.Fatal("jq required", err)
	}
	// Build just the real stdlib-only inventory checker once. The fixture
	// delegates the exact workflow's go run invocation to that executable,
	// avoiding repeated compiler setup in its deliberately empty environment.
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal("go required", err)
	}
	validator := filepath.Join(t.TempDir(), "verify-release-archive")
	buildCtx, stopBuild := context.WithTimeout(t.Context(), 30*time.Second)
	defer stopBuild()
	build := exec.CommandContext(buildCtx, goBin, "build", "-o", validator, "./.github/scripts/verify-release-archive.go")
	build.Env = append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off", "GOSUMDB=off")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build archive inventory checker: %v\n%s", err, output)
	}
	for _, name := range []string{"normal", "arm64", "prefix-decoy", "zero", "duplicate", "wrong-name", "wrong-id", "wrong-platform", "wrong-arch", "wrong-os", "unsupported-arch", "missing-path", "nonstring-path", "missing-file", "nonexecutable", "symlink", "multiple-docs", "outside-relative", "outside-absolute", "symlink-parent", "embedded-newline", "trailing-newline", "inventory-symlink", "dist-symlink", "missing-archive", "symlink-archive", "wrong-stamped-version", "archive-binary-mismatch", "wrong-runtime-version", "duplicate-manifest", "duplicate-native", "alias-manifest", "unsafe-member", "link-member", "hardlink-member", "missing-member", "extra-member", "directory-member", "verifier-failure"} {
		t.Run(name, func(t *testing.T) {
			work := t.TempDir()
			for _, dir := range []string{"bin", "dist"} {
				if err := os.Mkdir(filepath.Join(work, dir), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			write := func(path, body string, mode os.FileMode) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(filepath.Join(work, path)), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(work, path), []byte(body), mode); err != nil {
					t.Fatal(err)
				}
			}
			osName, machine, arch := "Linux", "x86_64", "amd64"
			if name == "arm64" {
				machine, arch = "aarch64", "arm64"
			}
			if name == "wrong-os" {
				osName = "Darwin"
			}
			if name == "unsupported-arch" {
				machine, arch = "riscv64", "riscv64"
			}
			variant := "v1"
			if arch == "arm64" {
				variant = "v8.0"
			}
			path := "dist/workflow-plugin-github_linux_" + arch + "_" + variant + "/workflow-plugin-github"
			if runtime.GOOS == "darwin" {
				// GNU realpath -e is available on the actual Linux release runner.
				// Darwin's realpath resolves the same existing physical pathname.
				write("bin/realpath", "#!/bin/sh\n[ \"$#\" = 3 ] && [ \"$1\" = -e ] && [ \"$2\" = -- ] || exit 99\nexec /bin/realpath \"$3\"\n", 0o700)
			}
			write("bin/uname", "#!/bin/sh\ncase \"$1\" in -s) echo "+osName+";; -m) echo "+machine+";; *) exit 1;; esac\n", 0o700)
			verifier := `#!/bin/sh
set -eu
case "$1:$2" in
 plugin:validate-contract)
  [ "$3" = --for-publish ] && [ "$4" = --tag ] && [ "$5" = "$GITHUB_REF_NAME" ] && [ "$6" = --release-dir ] && [ "$8" = . ]
  jq -e --arg tag "${GITHUB_REF_NAME#v}" '.name=="workflow-plugin-github" and .version==$tag' "$7/plugin.json" >/dev/null
  printf 'validated\n' >> "$TEST_SEQUENCE"
  ;;
 plugin:verify-capabilities)
  [ "$3" = --binary ] && [ "$5" = "$RUNNER_TEMP/workflow-plugin-github-release-verify-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" ]
  [ "$(cat "$TEST_SEQUENCE")" = validated ]
  printf '%s\n' "$*" > "$TEST_RECEIPT"
  jq -e --arg tag "${GITHUB_REF_NAME#v}" '.name=="workflow-plugin-github" and .version==$tag' "$5/plugin.json" >/dev/null
  [ "$(cat "$4")" = "inert binary" ]
  [ "$TEST_MODE" != verifier-failure ] || exit 42
  ;;
 *) exit 99;;
esac
`
			write("bin/wfctl", verifier, 0o700)
			write("bin/go", `#!/bin/sh
set -eu
[ "$GOWORK" = off ] && [ "$#" = 4 ] && [ "$1" = run ] && [ "$2" = ./.github/scripts/verify-release-archive.go ] && [ "$3" = linux ]
exec "$TEST_ARCHIVE_VALIDATOR" "$3" "$4"
`, 0o700)
			mode := os.FileMode(0o700)
			if name == "nonexecutable" {
				mode = 0o600
			}
			binaryContent := "inert binary"
			if name == "wrong-runtime-version" {
				binaryContent = "inert wrong runtime version"
			}
			if name == "symlink" {
				write(filepath.Join(filepath.Dir(path), "target"), "inert binary", 0o700)
				if err := os.Symlink("target", filepath.Join(work, path)); err != nil {
					t.Fatal(err)
				}
			} else if name != "missing-file" {
				write(path, binaryContent, mode)
			}
			record := map[string]any{"type": "Binary", "goos": "linux", "goarch": arch, "name": "workflow-plugin-github", "path": path, "extra": map[string]string{"ID": "workflow-plugin-github"}}
			switch name {
			case "wrong-name":
				record["name"] = "workflow-plugin-github-helper"
			case "wrong-id":
				record["extra"] = map[string]string{"ID": "github-cli"}
			case "wrong-platform":
				record["goos"] = "darwin"
			case "wrong-arch":
				record["goarch"] = "arm64"
			case "missing-path":
				delete(record, "path")
			case "nonstring-path":
				record["path"] = 123
			case "outside-relative":
				write("outside/plugin", "outside relative", 0o700)
				record["path"] = "outside/plugin"
			case "outside-absolute":
				write("outside/plugin", "outside absolute", 0o700)
				record["path"] = filepath.Join(work, "outside/plugin")
			case "symlink-parent":
				parent := filepath.Join(work, filepath.Dir(path))
				outside := filepath.Join(work, "outside")
				if err := os.Rename(parent, outside); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, parent); err != nil {
					t.Fatal(err)
				}
			case "embedded-newline":
				write(path+"\nextra", "invalid newline path", 0o700)
				record["path"] = path + "\nextra"
			case "trailing-newline":
				record["path"] = path + "\n"
			}
			records := []map[string]any{record}
			switch name {
			case "zero":
				records = nil
			case "duplicate":
				records = append(records, record)
			case "prefix-decoy":
				decoy := map[string]any{"type": "Binary", "goos": "linux", "goarch": arch, "name": "workflow-plugin-github-helper", "path": "dist/decoy", "extra": map[string]string{"ID": "other"}}
				write("dist/decoy", "not the selected plugin", 0o700)
				records = append([]map[string]any{decoy}, records...)
			}
			if records == nil {
				records = []map[string]any{}
			}
			encoded, err := json.Marshal(records)
			if err != nil {
				t.Fatal(err)
			}
			if name == "multiple-docs" {
				encoded = append([]byte("[]\n"), encoded...)
			}
			if name == "inventory-symlink" {
				write("inventory.json", string(encoded), 0o600)
				if err := os.Symlink("../inventory.json", filepath.Join(work, "dist/artifacts.json")); err != nil {
					t.Fatal(err)
				}
			} else {
				write("dist/artifacts.json", string(encoded), 0o600)
			}
			archive := filepath.Join(work, "dist/workflow-plugin-github-linux-"+arch+".tar.gz")
			manifestVersion := "1.1.2"
			if name == "wrong-stamped-version" {
				manifestVersion = "1.1.1"
			}
			shippedBinary := binaryContent
			if name == "archive-binary-mismatch" {
				shippedBinary = "not the selected binary"
			}
			if name != "missing-archive" {
				archiveTarget := archive
				if name == "symlink-archive" {
					archiveTarget = filepath.Join(work, "outside-archive.tar.gz")
				}
				f, err := os.Create(archiveTarget)
				if err != nil {
					t.Fatal(err)
				}
				gz := gzip.NewWriter(f)
				w := tar.NewWriter(gz)
				type member struct {
					name, body, link string
					kind             byte
				}
				regular := func(name, body string) member { return member{name: name, body: body, kind: tar.TypeReg} }
				members := []member{}
				// Put the conflicting entry before the expected entry so the old
				// extractor's last-entry-wins behavior would conceal it.
				switch name {
				case "duplicate-manifest":
					members = append(members, regular("plugin.json", `{"name":"workflow-plugin-github","version":"1.1.1"}`))
				case "duplicate-native":
					members = append(members, regular("workflow-plugin-github", "different first binary"))
				case "alias-manifest":
					members = append(members, regular("./plugin.json", `{"name":"workflow-plugin-github","version":"1.1.1"}`))
				case "unsafe-member":
					members = append(members, regular("../escape", "unsafe"))
				case "link-member":
					members = append(members, member{name: "extra-link", link: "../outside", kind: tar.TypeSymlink})
				case "hardlink-member":
					members = append(members, member{name: "extra-link", link: "workflow-plugin-github", kind: tar.TypeLink})
				case "extra-member":
					members = append(members, regular("extra", "unexpected"))
				case "directory-member":
					members = append(members, member{name: "extra-dir/", kind: tar.TypeDir})
				}
				members = append(members, regular("plugin.json", `{"name":"workflow-plugin-github","version":"`+manifestVersion+`"}`), regular("workflow-plugin-github", shippedBinary))
				for _, filename := range []string{
					"LICENSE", "README.md", "contracts/github-runner-approved-dispatch.json", "contracts/github-runner-managed-attach.json", "contracts/github-runner-provider.json",
					"examples/github-runner-retained-config.json", "plugin.contracts.json", "provider.contracts.json",
					"schemas/github-runner-approved-dispatch-input.schema.json", "schemas/github-runner-ephemeral-job-input.schema.json", "schemas/github-runner-ephemeral-job-output.schema.json",
					"schemas/github-runner-managed-attach-input.schema.json", "schemas/github-runner-provider.schema.json", "schemas/github-runner-retained-config.schema.json",
					"github-runner-provider", "github-actions-runner-job",
				} {
					if name == "missing-member" && filename == "github-actions-runner-job" {
						continue
					}
					members = append(members, regular(filename, "inert"))
				}
				for _, entry := range members {
					if err := w.WriteHeader(&tar.Header{Name: entry.name, Mode: 0700, Size: int64(len(entry.body)), Typeflag: entry.kind, Linkname: entry.link}); err != nil {
						t.Fatal(err)
					}
					if _, err := w.Write([]byte(entry.body)); err != nil {
						t.Fatal(err)
					}
				}
				if w.Close() != nil || gz.Close() != nil || f.Close() != nil {
					t.Fatal("archive close")
				}
				if name == "symlink-archive" {
					if err := os.Symlink(archiveTarget, archive); err != nil {
						t.Fatal(err)
					}
				}
			}
			if name == "dist-symlink" {
				if err := os.Rename(filepath.Join(work, "dist"), filepath.Join(work, "outside-dist")); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("outside-dist", filepath.Join(work, "dist")); err != nil {
					t.Fatal(err)
				}
			}
			receipt := filepath.Join(work, "receipt")
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			cmd := exec.CommandContext(ctx, bash, "-c", script)
			cmd.Dir = work
			cmd.Env = []string{"PATH=" + filepath.Join(work, "bin") + ":" + filepath.Dir(jq) + ":/usr/bin:/bin", "TEST_RECEIPT=" + receipt, "TEST_MODE=" + name, "TEST_ARCHIVE_VALIDATOR=" + validator, "TEST_SEQUENCE=" + filepath.Join(work, "sequence"), "RUNNER_TEMP=" + work, "GITHUB_REF_NAME=v1.1.2", "GITHUB_RUN_ID=" + runID, "GITHUB_RUN_ATTEMPT=" + runAttempt}
			output, runErr := cmd.CombinedOutput()
			got, receiptErr := os.ReadFile(receipt)
			switch name {
			case "normal", "arm64", "prefix-decoy":
				if runErr != nil || receiptErr != nil || string(got) != "plugin verify-capabilities --binary "+path+" "+filepath.Join(work, releaseDirName)+"\n" {
					t.Fatalf("valid native plugin was not verified exactly: err=%v receipt=%q output=%s", runErr, got, output)
				}
			case "verifier-failure", "wrong-runtime-version":
				if runErr == nil || receiptErr != nil {
					t.Fatal("verifier failure did not prevent draft custody")
				}
			default:
				if runErr == nil || !os.IsNotExist(receiptErr) {
					t.Fatalf("invalid native artifact accepted: err=%v receipt=%q output=%s", runErr, got, output)
				}
			}
			switch name {
			case "duplicate-manifest", "duplicate-native", "alias-manifest", "unsafe-member", "link-member", "hardlink-member", "missing-member", "extra-member", "directory-member":
				if _, err := os.Stat(filepath.Join(work, releaseDirName)); !os.IsNotExist(err) {
					t.Fatal("invalid archive was extracted before inventory refusal")
				}
			}
		})
	}
}
