package main

import (
	"archive/tar"
	"compress/gzip"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The public native qualification builds the real source command with VCS
// metadata. Wrap those bytes in inert archive fixtures; this is not a
// GoReleaser archive or a release publication.
func TestVerifyDarwinARM64RunnerArchive(t *testing.T) {
	binary, source := os.Getenv("GITHUB_NATIVE_RUNNER_JOB_BINARY"), os.Getenv("GITHUB_NATIVE_RUNNER_JOB_SOURCE")
	if binary == "" || source == "" {
		t.Skip("explicit real native command build receipt required")
	}
	data, err := os.ReadFile(binary)
	if err != nil || !validNativeReleaseSource(source) || !validDarwinRunnerReleaseBinary(data, source) {
		t.Fatal("native command build identity unavailable")
	}
	names := []string{
		"LICENSE", "README.md", "contracts/github-runner-approved-dispatch.json",
		"contracts/github-runner-managed-attach.json", "contracts/github-runner-provider.json",
		"examples/github-runner-retained-config.json", "plugin.contracts.json", "plugin.json",
		"provider.contracts.json", "schemas/github-runner-approved-dispatch-input.schema.json",
		"schemas/github-runner-ephemeral-job-input.schema.json", "schemas/github-runner-ephemeral-job-output.schema.json",
		"schemas/github-runner-managed-attach-input.schema.json", "schemas/github-runner-provider.schema.json",
		"schemas/github-runner-retained-config.schema.json", "github-runner-provider", "workflow-plugin-github",
	}
	for _, mode := range []string{"native", "wrong_source", "null_source", "missing_runner", "duplicate_runner", "invalid_runner", "nonexecuting_runner", "unsupported_amd64"} {
		t.Run(mode, func(t *testing.T) {
			archive := filepath.Join(t.TempDir(), "inert.tar.gz")
			f, err := os.Create(archive)
			if err != nil {
				t.Fatal(err)
			}
			gz := gzip.NewWriter(f)
			tw := tar.NewWriter(gz)
			write := func(name string, mode int64, body []byte) {
				t.Helper()
				if err := tw.WriteHeader(&tar.Header{Name: name, Mode: mode, Typeflag: tar.TypeReg, Size: int64(len(body))}); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write(body); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range names {
				write(name, 0644, []byte("inert"))
			}
			if mode != "missing_runner" {
				body, perm := data, int64(0755)
				if mode == "invalid_runner" {
					body = []byte("not a native binary")
				}
				if mode == "nonexecuting_runner" {
					perm = 0644
				}
				write("github-actions-runner-job", perm, body)
			}
			if mode == "duplicate_runner" {
				write("github-actions-runner-job", 0755, data)
			}
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			platform, expected := "darwin-arm64", source
			switch mode {
			case "wrong_source":
				expected = strings.Repeat("1", 40)
				if expected == source {
					expected = strings.Repeat("2", 40)
				}
			case "null_source":
				expected = strings.Repeat("0", 40)
			case "unsupported_amd64":
				platform, expected = "darwin", ""
			}
			if err := verifyReleaseArchiveForSource(platform, archive, expected); (err == nil) != (mode == "native") {
				t.Fatalf("unexpected archive verifier disposition: %v", err)
			}
		})
	}
}

// The public native qualification builds the real source command with VCS
// metadata. Wrap those bytes in inert archive fixtures; this is not a
// GoReleaser archive or a release publication.
func TestVerifyWindowsAMD64RunnerArchive(t *testing.T) {
	binaryPath, source := os.Getenv("GITHUB_WINDOWS_RUNNER_JOB_BINARY"), os.Getenv("GITHUB_WINDOWS_RUNNER_JOB_SOURCE")
	if binaryPath == "" || source == "" {
		t.Skip("explicit real Windows native command build receipt required")
	}
	data, err := os.ReadFile(binaryPath)
	if err != nil || !validNativeReleaseSource(source) || !validWindowsRunnerReleaseBinary(data, source) {
		t.Fatal("Windows native command build identity unavailable")
	}
	names := []string{
		"LICENSE", "README.md", "contracts/github-runner-approved-dispatch.json",
		"contracts/github-runner-managed-attach.json", "contracts/github-runner-provider.json",
		"examples/github-runner-retained-config.json", "plugin.contracts.json", "plugin.json",
		"provider.contracts.json", "schemas/github-runner-approved-dispatch-input.schema.json",
		"schemas/github-runner-ephemeral-job-input.schema.json", "schemas/github-runner-ephemeral-job-output.schema.json",
		"schemas/github-runner-managed-attach-input.schema.json", "schemas/github-runner-provider.schema.json",
		"schemas/github-runner-retained-config.schema.json", "github-runner-provider.exe", "workflow-plugin-github.exe",
	}
	for _, mode := range []string{"native", "wrong_source", "null_source", "missing_runner", "duplicate_runner", "invalid_runner", "wrong_machine", "dll", "gui_subsystem", "alias_runner", "unsupported_arm64"} {
		t.Run(mode, func(t *testing.T) {
			archive := filepath.Join(t.TempDir(), "inert.tar.gz")
			f, err := os.Create(archive)
			if err != nil {
				t.Fatal(err)
			}
			gz := gzip.NewWriter(f)
			tw := tar.NewWriter(gz)
			write := func(name string, mode int64, body []byte) {
				t.Helper()
				if err := tw.WriteHeader(&tar.Header{Name: name, Mode: mode, Typeflag: tar.TypeReg, Size: int64(len(body))}); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write(body); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range names {
				write(name, 0644, []byte("inert"))
			}
			if mode != "missing_runner" {
				body, perm := data, int64(0644)
				if mode == "invalid_runner" {
					body = []byte("not a native binary")
				}
				if mode == "wrong_machine" || mode == "dll" || mode == "gui_subsystem" {
					body = append([]byte(nil), data...)
					peOffset := int(binary.LittleEndian.Uint32(body[0x3c:0x40]))
					switch mode {
					case "wrong_machine":
						binary.LittleEndian.PutUint16(body[peOffset+4:peOffset+6], 0xaa64)
					case "dll":
						at := peOffset + 22
						binary.LittleEndian.PutUint16(body[at:at+2], binary.LittleEndian.Uint16(body[at:at+2])|0x2000)
					case "gui_subsystem":
						at := peOffset + 24 + 68
						binary.LittleEndian.PutUint16(body[at:at+2], 2)
					}
				}
				member := "github-actions-runner-job.exe"
				if mode == "alias_runner" {
					member = "github-actions-runner-job"
				}
				write(member, perm, body)
			}
			if mode == "duplicate_runner" {
				write("github-actions-runner-job.exe", 0755, data)
			}
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			platform, expected := "windows-amd64", source
			switch mode {
			case "wrong_source":
				expected = strings.Repeat("1", 40)
				if expected == source {
					expected = strings.Repeat("2", 40)
				}
			case "null_source":
				expected = strings.Repeat("0", 40)
			case "unsupported_arm64":
				platform, expected = "windows-arm64", source
			}
			if err := verifyReleaseArchiveForSource(platform, archive, expected); (err == nil) != (mode == "native") {
				t.Fatalf("unexpected archive verifier disposition: %v", err)
			}
		})
	}
}
