// Validate the exact provider archive inventory before any extraction.
// This helper performs no filesystem writes and never executes a member.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"debug/macho"
	"debug/pe"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
)

func verifyReleaseArchive(platform, archive string) error {
	return verifyReleaseArchiveForSource(platform, archive, "")
}

func verifyReleaseArchiveForSource(platform, archive, source string) error {
	expected := map[string]bool{
		"LICENSE":   false,
		"README.md": false,
		"contracts/github-runner-approved-dispatch.json":            false,
		"contracts/github-runner-managed-attach.json":               false,
		"contracts/github-runner-provider.json":                     false,
		"examples/github-runner-retained-config.json":               false,
		"plugin.contracts.json":                                     false,
		"plugin.json":                                               false,
		"provider.contracts.json":                                   false,
		"schemas/github-runner-approved-dispatch-input.schema.json": false,
		"schemas/github-runner-ephemeral-job-input.schema.json":     false,
		"schemas/github-runner-ephemeral-job-output.schema.json":    false,
		"schemas/github-runner-managed-attach-input.schema.json":    false,
		"schemas/github-runner-provider.schema.json":                false,
		"schemas/github-runner-retained-config.schema.json":         false,
		"github-runner-provider":                                    false,
		"workflow-plugin-github":                                    false,
	}
	switch platform {
	case "linux":
		expected["github-actions-runner-job"] = false
	case "darwin":
		// Legacy Darwin AMD64 archive, without the runner job.
	case "darwin-arm64":
		if !validNativeReleaseSource(source) {
			return errors.New("Darwin ARM64 archive requires exact source")
		}
		expected["github-actions-runner-job"] = false
	case "windows-amd64":
		if !validNativeReleaseSource(source) {
			return errors.New("Windows AMD64 archive requires exact source")
		}
		delete(expected, "github-runner-provider")
		delete(expected, "workflow-plugin-github")
		expected["github-runner-provider.exe"] = false
		expected["workflow-plugin-github.exe"] = false
		expected["github-actions-runner-job.exe"] = false
	default:
		return errors.New("unsupported archive platform")
	}
	f, err := os.Open(archive)
	if err != nil {
		return errors.New("archive unavailable")
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return errors.New("invalid compressed archive")
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return errors.New("invalid archive inventory")
		}
		if seen, ok := expected[h.Name]; !ok || seen || h.Typeflag != tar.TypeReg || h.Linkname != "" || h.Mode&07000 != 0 {
			return errors.New("unexpected, duplicate or unsafe archive member")
		}
		// The configured member names fit standard tar headers. Permit only
		// timestamp extensions, not PAX path aliases, links, sizes or xattrs.
		for key := range h.PAXRecords {
			switch key {
			case "mtime", "atime", "ctime":
			default:
				return errors.New("unsupported archive member metadata")
			}
		}
		if platform == "darwin-arm64" && h.Name == "github-actions-runner-job" {
			if h.Size <= 0 || h.Size > 256<<20 || h.Mode&0111 == 0 {
				return errors.New("invalid Darwin runner binary member")
			}
			data, err := io.ReadAll(io.LimitReader(tr, h.Size))
			if err != nil || int64(len(data)) != h.Size || !validDarwinRunnerReleaseBinary(data, source) {
				return errors.New("Darwin runner binary source or platform differs")
			}
		}
		if platform == "windows-amd64" && h.Name == "github-actions-runner-job.exe" {
			if h.Size <= 0 || h.Size > 256<<20 {
				return errors.New("invalid Windows runner binary member")
			}
			data, err := io.ReadAll(io.LimitReader(tr, h.Size))
			if err != nil || int64(len(data)) != h.Size || !validWindowsRunnerReleaseBinary(data, source) {
				return errors.New("Windows runner binary source or platform differs")
			}
		}
		expected[h.Name] = true
	}
	for _, seen := range expected {
		if !seen {
			return errors.New("missing expected archive member")
		}
	}
	// Finish reading the gzip stream (including its checksum), allowing only
	// zero tar padding after the end marker. Reject hidden trailing records.
	var buf [4096]byte
	for {
		n, err := gz.Read(buf[:])
		for _, b := range buf[:n] {
			if b != 0 {
				return errors.New("unexpected trailing archive data")
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return errors.New("invalid compressed archive trailer")
		}
	}
	return nil
}

func validNativeReleaseSource(source string) bool {
	if len(source) != 40 || source == strings.Repeat("0", 40) {
		return false
	}
	for _, c := range source {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

func validDarwinRunnerReleaseBinary(data []byte, source string) bool {
	m, err := macho.NewFile(bytes.NewReader(data))
	if err != nil || m.Cpu != macho.CpuArm64 || m.Type != macho.TypeExec {
		return false
	}
	info, err := buildinfo.Read(bytes.NewReader(data))
	if err != nil || info.Path != "github.com/GoCodeAlone/workflow-plugin-github/v2/cmd/github-actions-runner-job" ||
		info.GoVersion != runtime.Version() {
		return false
	}
	settings := map[string]string{}
	for _, setting := range info.Settings {
		if _, duplicate := settings[setting.Key]; duplicate {
			return false
		}
		settings[setting.Key] = setting.Value
	}
	return settings["GOOS"] == "darwin" && settings["GOARCH"] == "arm64" && settings["CGO_ENABLED"] == "0" &&
		settings["-buildmode"] == "exe" && settings["vcs"] == "git" && settings["vcs.revision"] == source && settings["vcs.modified"] == "false"
}

// Windows executable mode bits are not Unix permission evidence. Verify the
// actual console PE image, exact architecture, and Go VCS/build metadata.
func validWindowsRunnerReleaseBinary(data []byte, source string) bool {
	image, err := pe.NewFile(bytes.NewReader(data))
	if err != nil {
		return false
	}
	defer image.Close()
	if image.Machine != pe.IMAGE_FILE_MACHINE_AMD64 || image.Characteristics&pe.IMAGE_FILE_EXECUTABLE_IMAGE == 0 || image.Characteristics&pe.IMAGE_FILE_DLL != 0 {
		return false
	}
	optional, ok := image.OptionalHeader.(*pe.OptionalHeader64)
	section := image.Section(".text")
	if !ok || section == nil || optional.Subsystem != pe.IMAGE_SUBSYSTEM_WINDOWS_CUI ||
		optional.AddressOfEntryPoint < section.VirtualAddress ||
		uint64(optional.AddressOfEntryPoint) >= uint64(section.VirtualAddress)+uint64(section.VirtualSize) {
		return false
	}
	info, err := buildinfo.Read(bytes.NewReader(data))
	if err != nil || info.Path != "github.com/GoCodeAlone/workflow-plugin-github/v2/cmd/github-actions-runner-job" ||
		info.GoVersion != runtime.Version() {
		return false
	}
	settings := map[string]string{}
	for _, setting := range info.Settings {
		if _, duplicate := settings[setting.Key]; duplicate {
			return false
		}
		settings[setting.Key] = setting.Value
	}
	return settings["GOOS"] == "windows" && settings["GOARCH"] == "amd64" && settings["CGO_ENABLED"] == "0" &&
		settings["-buildmode"] == "exe" && settings["vcs"] == "git" && settings["vcs.revision"] == source && settings["vcs.modified"] == "false"
}

func main() {
	if len(os.Args) != 3 && len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: verify-release-archive linux|darwin archive | darwin-arm64|windows-amd64 archive source")
		os.Exit(1)
	}
	source := ""
	if len(os.Args) == 4 {
		if os.Args[1] != "darwin-arm64" && os.Args[1] != "windows-amd64" {
			os.Exit(1)
		}
		source = os.Args[3]
	}
	if err := verifyReleaseArchiveForSource(os.Args[1], os.Args[2], source); err != nil {
		fmt.Fprintln(os.Stderr, "archive inventory:", err)
		os.Exit(1)
	}
	fmt.Println("archive inventory verified")
}
