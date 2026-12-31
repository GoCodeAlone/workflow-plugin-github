package runnerapi

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"debug/macho"
	"debug/pe"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
)

const maxNativeProviderReleaseArchive int64 = 256 << 20

// Runtime-only expanded bound. The provider release has three executable
// members and a small fixed metadata inventory; the legacy CLI remains exact.
const maxNativeProviderExpandedArchive int64 = 1 << 30

// NativeOwnerReleaseExpectation is supplied by a trusted loader after
// verifying signed update provenance and binding its exact archive digest to
// an independently verified immutable provider release source/toolchain.
// Neither an archive nor workload JSON is the authority for these values.
type NativeOwnerReleaseExpectation struct {
	OS, Arch                  string
	ComponentRef, ContractID  string
	SourceRevision, GoVersion string
	ArchiveDigest             string
	ArchiveSizeBytes          int64
}

// NativeOwnerReleaseExecutable contains only the exact selected executable
// bytes from the checked provider release stream. It is not external signature
// verification, local custody, or a grant to install or execute anything.
type NativeOwnerReleaseExecutable struct {
	descriptor OwnerTrustedNativePackageDescriptor
	data       []byte
	digest     string
}

func (e NativeOwnerReleaseExecutable) Descriptor() OwnerTrustedNativePackageDescriptor {
	return e.descriptor
}

func (e NativeOwnerReleaseExecutable) Digest() string   { return e.digest }
func (e NativeOwnerReleaseExecutable) SizeBytes() int64 { return int64(len(e.data)) }

// WriteTo writes the selected immutable bytes only after the complete archive
// was verified. The trusted caller owns a fresh no-follow destination, must
// independently hold/recheck the actual executable there, and owns cleanup.
func (e NativeOwnerReleaseExecutable) WriteTo(w io.Writer) (int64, error) {
	if len(e.data) == 0 || w == nil {
		return 0, ErrOwnerTrustedNativePackageUnavailable
	}
	// Hide bytes.Reader.WriteTo so a destination receives only copied
	// chunks, not a writable slice aliasing the verified member.
	return io.Copy(w, nativeReleaseReaderOnly{Reader: bytes.NewReader(e.data)})
}

type nativeReleaseReaderOnly struct{ io.Reader }

// VerifyProviderReleaseArchiveFile preserves the release packaging verifier's
// structural inventory and exact native binary source checks. It performs
// no writes and never executes members. The release CLI passes its own exact
// build toolchain version; a runtime loader must not substitute its version.
func VerifyProviderReleaseArchiveFile(platform, archive, source, goVersion string) error {
	expected, nativeMember, err := providerReleaseInventory(platform, source)
	if err != nil {
		return err
	}
	f, err := os.Open(archive)
	if err != nil {
		return errors.New("archive unavailable")
	}
	defer f.Close()
	_, err = inspectProviderReleaseArchive(f, expected, nativeMember, source, goVersion, false)
	return err
}

// VerifyNativeOwnerReleaseArchive reads the exact independently authorized
// signed provider archive stream, selecting only the provider's declared
// native executable. All bytes are hashed as read; no member is exposed
// unless the full inventory, archive trailer, size, digest and immutable
// binary source/platform/toolchain match. The separate upstream runner archive
// is not covered by that digest; the provider's held prerequisite verifier
// remains required. No files are opened or created by this runtime API.
func VerifyNativeOwnerReleaseArchive(ctx context.Context, archive io.Reader, expected NativeOwnerReleaseExpectation) (NativeOwnerReleaseExecutable, error) {
	validator := ValidDarwinRunnerReleaseBinary
	if expected.OS == "windows" && expected.Arch == "amd64" {
		validator = ValidWindowsRunnerReleaseBinary
	}
	return verifyNativeOwnerReleaseArchive(ctx, archive, expected, validator)
}

// The validator is private; production always uses the actual provider
// platform executable/buildinfo verifier. Tests can observe when it is invoked.
type nativeReleaseBinaryValidator func([]byte, string, string) bool

func verifyNativeOwnerReleaseArchive(ctx context.Context, archive io.Reader, expected NativeOwnerReleaseExpectation, validate nativeReleaseBinaryValidator) (NativeOwnerReleaseExecutable, error) {
	refused := func() (NativeOwnerReleaseExecutable, error) {
		return NativeOwnerReleaseExecutable{}, ErrOwnerTrustedNativePackageUnavailable
	}
	if ctx == nil || ctx.Err() != nil || validate == nil {
		return refused()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return refused()
	}
	descriptor, err := OwnerTrustedNativePackageForPlatform(expected.OS, expected.Arch)
	if err != nil || archive == nil || expected.ComponentRef != descriptor.ComponentRef ||
		expected.ContractID != descriptor.ContractID || !ValidNativeReleaseSource(expected.SourceRevision) ||
		expected.GoVersion == "" || len(expected.GoVersion) > 64 || strings.TrimSpace(expected.GoVersion) != expected.GoVersion ||
		expected.ArchiveSizeBytes <= 0 || expected.ArchiveSizeBytes > maxNativeProviderReleaseArchive ||
		!validNativeProviderArchiveDigest(expected.ArchiveDigest) {
		return refused()
	}
	inventory, member, err := providerReleaseInventory(expected.OS+"-"+expected.Arch, expected.SourceRevision)
	if err != nil || member != descriptor.ExecutableMember {
		return refused()
	}
	limited := &io.LimitedReader{R: nativeReleaseContextReader{ctx: ctx, reader: archive}, N: expected.ArchiveSizeBytes + 1}
	hash := sha256.New()
	data, err := inspectProviderReleaseArchive(io.TeeReader(limited, hash), inventory, member, expected.SourceRevision, expected.GoVersion, true)
	if err != nil || ctx.Err() != nil || len(data) == 0 || limited.N != 1 ||
		"sha256:"+hex.EncodeToString(hash.Sum(nil)) != expected.ArchiveDigest {
		return refused()
	}
	// Reject a physical stream with extra unread bytes too. It must end
	// exactly at the signed length; no skipped suffix is authenticated.
	var extra [1]byte
	if n, err := limited.Read(extra[:]); n != 0 || err != io.EOF || ctx.Err() != nil {
		return refused()
	}
	// Only the authenticated whole archive may reach the more complex
	// executable parser. The scanner holds bounded raw member bytes but
	// does not interpret executable/buildinfo in the runtime path.
	if !validate(data, expected.SourceRevision, expected.GoVersion) || ctx.Err() != nil {
		return refused()
	}
	memberHash := sha256.Sum256(data)
	return NativeOwnerReleaseExecutable{descriptor: descriptor, data: data, digest: "sha256:" + hex.EncodeToString(memberHash[:])}, nil
}

// The caller owns a local held file and its IO lifetime. Observe cancellation
// between reads; a blocked underlying file read is not made asynchronous.
type nativeReleaseContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r nativeReleaseContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.reader.Read(p)
	if stopped := r.ctx.Err(); stopped != nil {
		return n, stopped
	}
	return n, err
}

func validNativeProviderArchiveDigest(ref string) bool {
	if !strings.HasPrefix(ref, "sha256:") || len(ref) != len("sha256:")+64 || strings.ToLower(ref) != ref {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(ref, "sha256:"))
	return err == nil
}

func providerReleaseInventory(platform, source string) (map[string]bool, string, error) {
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
	nativeMember := ""
	switch platform {
	case "linux":
		expected["github-actions-runner-job"] = false
	case "darwin":
		// Legacy Darwin AMD64 archive, without the runner job.
	case "darwin-arm64":
		if !ValidNativeReleaseSource(source) {
			return nil, "", errors.New("Darwin ARM64 archive requires exact source")
		}
		descriptor, err := OwnerTrustedNativePackageForPlatform("darwin", "arm64")
		if err != nil {
			return nil, "", err
		}
		nativeMember = descriptor.ExecutableMember
		expected[nativeMember] = false
	case "windows-amd64":
		if !ValidNativeReleaseSource(source) {
			return nil, "", errors.New("Windows AMD64 archive requires exact source")
		}
		descriptor, err := OwnerTrustedNativePackageForPlatform("windows", "amd64")
		if err != nil {
			return nil, "", err
		}
		delete(expected, "github-runner-provider")
		delete(expected, "workflow-plugin-github")
		expected["github-runner-provider.exe"] = false
		expected["workflow-plugin-github.exe"] = false
		nativeMember = descriptor.ExecutableMember
		expected[nativeMember] = false
	default:
		return nil, "", errors.New("unsupported archive platform")
	}
	return expected, nativeMember, nil
}

func inspectProviderReleaseArchive(archive io.Reader, expected map[string]bool, nativeMember, source, goVersion string, boundNative bool) ([]byte, error) {
	gz, err := gzip.NewReader(archive)
	if err != nil {
		return nil, errors.New("invalid compressed archive")
	}
	defer gz.Close()
	var payload io.Reader = gz
	var expanded *io.LimitedReader
	if boundNative {
		expanded = &io.LimitedReader{R: gz, N: maxNativeProviderExpandedArchive + 1}
		payload = expanded
	}
	tr := tar.NewReader(payload)
	var native []byte
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, errors.New("invalid archive inventory")
		}
		if seen, ok := expected[h.Name]; !ok || seen || h.Typeflag != tar.TypeReg || h.Linkname != "" || h.Mode&07000 != 0 {
			return nil, errors.New("unexpected, duplicate or unsafe archive member")
		}
		// The configured member names fit standard tar headers. Permit only
		// timestamp extensions, not PAX path aliases, links, sizes or xattrs.
		for key := range h.PAXRecords {
			switch key {
			case "mtime", "atime", "ctime":
			default:
				return nil, errors.New("unsupported archive member metadata")
			}
		}
		if nativeMember != "" && h.Name == nativeMember {
			platform, validate := "Darwin", ValidDarwinRunnerReleaseBinary
			windows := nativeMember == "github-actions-runner-job.exe"
			if windows {
				platform, validate = "Windows", ValidWindowsRunnerReleaseBinary
			}
			if h.Size <= 0 || h.Size > 256<<20 || (!windows && h.Mode&0111 == 0) {
				return nil, errors.New("invalid " + platform + " runner binary member")
			}
			data, err := io.ReadAll(io.LimitReader(tr, h.Size))
			if err != nil || int64(len(data)) != h.Size {
				return nil, errors.New(platform + " runner binary source or platform differs")
			}
			// Legacy release CLI keeps its existing structural binary check
			// during inventory scanning. Runtime must first authenticate the
			// complete compressed stream against the trusted expected digest.
			if !boundNative && !validate(data, source, goVersion) {
				return nil, errors.New(platform + " runner binary source or platform differs")
			}
			native = data
		}
		expected[h.Name] = true
	}
	for _, seen := range expected {
		if !seen {
			return nil, errors.New("missing expected archive member")
		}
	}
	// Finish reading the gzip stream (including its checksum), allowing only
	// zero tar padding after the end marker. Reject hidden trailing records.
	var buf [4096]byte
	for {
		n, err := payload.Read(buf[:])
		for _, b := range buf[:n] {
			if b != 0 {
				return nil, errors.New("unexpected trailing archive data")
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, errors.New("invalid compressed archive trailer")
		}
	}
	if expanded != nil && expanded.N == 0 {
		return nil, errors.New("native provider expanded archive exceeds limit")
	}
	return native, nil
}

func ValidNativeReleaseSource(source string) bool {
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

func ValidDarwinRunnerReleaseBinary(data []byte, source, goVersion string) bool {
	if !ValidNativeReleaseSource(source) || goVersion == "" {
		return false
	}
	m, err := macho.NewFile(bytes.NewReader(data))
	if err != nil || m.Cpu != macho.CpuArm64 || m.Type != macho.TypeExec {
		return false
	}
	info, err := buildinfo.Read(bytes.NewReader(data))
	if err != nil || info.Path != "github.com/GoCodeAlone/workflow-plugin-github/v2/cmd/github-actions-runner-job" ||
		info.GoVersion != goVersion {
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
func ValidWindowsRunnerReleaseBinary(data []byte, source, goVersion string) bool {
	if !ValidNativeReleaseSource(source) || goVersion == "" {
		return false
	}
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
		info.GoVersion != goVersion {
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
