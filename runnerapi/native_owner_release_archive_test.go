package runnerapi

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

func archiveDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

type releaseMutatingWriter struct{}

func (releaseMutatingWriter) Write(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type releaseReadCounter struct {
	reads int
}

func (r *releaseReadCounter) Read([]byte) (int, error) {
	r.reads++
	return 0, io.EOF
}

func TestNativeOwnerReleaseExpectationRejectsBeforeRead(t *testing.T) {
	descriptor, err := OwnerTrustedNativePackageForPlatform("darwin", "arm64")
	if err != nil {
		t.Fatal(err)
	}
	expected := NativeOwnerReleaseExpectation{
		OS: "darwin", Arch: "arm64",
		ComponentRef: descriptor.ComponentRef, ContractID: descriptor.ContractID,
		SourceRevision: strings.Repeat("1", 40), GoVersion: runtime.Version(),
		ArchiveDigest: "sha256:" + strings.Repeat("2", 64), ArchiveSizeBytes: 1,
	}
	for _, mutate := range []func(*NativeOwnerReleaseExpectation){
		func(e *NativeOwnerReleaseExpectation) { e.OS = "windows" },
		func(e *NativeOwnerReleaseExpectation) { e.Arch = "amd64" },
		func(e *NativeOwnerReleaseExpectation) { e.ComponentRef = "provider://wrong/component" },
		func(e *NativeOwnerReleaseExpectation) { e.ContractID = ManagedQueuedWorkflowContractID },
		func(e *NativeOwnerReleaseExpectation) { e.SourceRevision = strings.Repeat("0", 40) },
		func(e *NativeOwnerReleaseExpectation) { e.GoVersion = "" },
		func(e *NativeOwnerReleaseExpectation) { e.ArchiveDigest = "sha256:" + strings.Repeat("A", 64) },
		func(e *NativeOwnerReleaseExpectation) { e.ArchiveSizeBytes = 0 },
		func(e *NativeOwnerReleaseExpectation) { e.ArchiveSizeBytes = maxNativeProviderReleaseArchive + 1 },
	} {
		bad := expected
		mutate(&bad)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		counter := &releaseReadCounter{}
		got, err := VerifyNativeOwnerReleaseArchive(ctx, counter, bad)
		cancel()
		if !errors.Is(err, ErrOwnerTrustedNativePackageUnavailable) || got.SizeBytes() != 0 || counter.reads != 0 {
			t.Fatal("invalid trusted expectation read archive or exposed executable")
		}
	}
	counter := &releaseReadCounter{}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if got, err := VerifyNativeOwnerReleaseArchive(ctx, counter, expected); !errors.Is(err, ErrOwnerTrustedNativePackageUnavailable) || got.SizeBytes() != 0 || counter.reads != 0 {
		t.Fatal("cancelled verification touched archive")
	}
	if got, err := VerifyNativeOwnerReleaseArchive(context.Background(), counter, expected); !errors.Is(err, ErrOwnerTrustedNativePackageUnavailable) || got.SizeBytes() != 0 || counter.reads != 0 {
		t.Fatal("unbounded verification touched archive")
	}
}

// The selected native bytes may be malformed even within a syntactically
// valid archive. They cannot reach the complex executable parser unless the
// complete presented stream first matches the independently trusted digest,
// length and physical EOF.
func TestNativeOwnerReleaseBinaryParserAfterArchiveAuthority(t *testing.T) {
	testNativeOwnerReleaseBinaryParserAfterArchiveAuthority(t, "darwin", "arm64", ValidDarwinRunnerReleaseBinary)
}

func TestWindowsNativeOwnerReleaseBinaryParserAfterArchiveAuthority(t *testing.T) {
	testNativeOwnerReleaseBinaryParserAfterArchiveAuthority(t, "windows", "amd64", ValidWindowsRunnerReleaseBinary)
}

func testNativeOwnerReleaseBinaryParserAfterArchiveAuthority(t *testing.T, osName, arch string, validate nativeReleaseBinaryValidator) {
	t.Helper()
	descriptor, err := OwnerTrustedNativePackageForPlatform(osName, arch)
	if err != nil {
		t.Fatal(err)
	}
	member := []byte("not a native executable")
	source := strings.Repeat("1", 40)
	raw := releaseArchiveFixture(t, osName+"-"+arch, source, member, false, false)
	expected := NativeOwnerReleaseExpectation{
		OS: osName, Arch: arch,
		ComponentRef: descriptor.ComponentRef, ContractID: descriptor.ContractID,
		SourceRevision: source, GoVersion: runtime.Version(),
		ArchiveDigest: archiveDigest(raw), ArchiveSizeBytes: int64(len(raw)),
	}
	for _, test := range []struct {
		name   string
		raw    []byte
		mutate func(*NativeOwnerReleaseExpectation)
		calls  int
	}{
		{"wrong_digest", raw, func(e *NativeOwnerReleaseExpectation) { e.ArchiveDigest = "sha256:" + strings.Repeat("0", 64) }, 0},
		{"wrong_size", raw, func(e *NativeOwnerReleaseExpectation) { e.ArchiveSizeBytes++ }, 0},
		{"unexpected_suffix", append(append([]byte(nil), raw...), 1), nil, 0},
		{"exact_archive_invalid_binary", raw, nil, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := expected
			if test.mutate != nil {
				test.mutate(&want)
			}
			ctx, stop := context.WithTimeout(t.Context(), time.Second)
			defer stop()
			calls := 0
			got, err := verifyNativeOwnerReleaseArchive(ctx, bytes.NewReader(test.raw), want, func(data []byte, gotSource, gotGo string) bool {
				calls++
				if !bytes.Equal(data, member) || gotSource != source || gotGo != want.GoVersion {
					t.Fatal("executable parser received different input")
				}
				return validate(data, gotSource, gotGo)
			})
			if !errors.Is(err, ErrOwnerTrustedNativePackageUnavailable) || got.SizeBytes() != 0 || calls != test.calls {
				t.Fatalf("archive authority did not gate binary parser: calls=%d want %d", calls, test.calls)
			}
		})
	}
}

// The release native qualification supplies the same actual native command
// build and exact VCS source as the existing archive verifier test. Other
// members are inert; this is not a published or signed plugin release.
func TestNativeOwnerReleaseArchiveWithRealDarwinBinary(t *testing.T) {
	testNativeOwnerReleaseArchiveWithRealBinary(t, "darwin", "arm64", "GITHUB_NATIVE_RUNNER_JOB_BINARY", "GITHUB_NATIVE_RUNNER_JOB_SOURCE", ValidDarwinRunnerReleaseBinary)
}

func TestNativeOwnerReleaseArchiveWithRealWindowsBinary(t *testing.T) {
	testNativeOwnerReleaseArchiveWithRealBinary(t, "windows", "amd64", "GITHUB_WINDOWS_RUNNER_JOB_BINARY", "GITHUB_WINDOWS_RUNNER_JOB_SOURCE", ValidWindowsRunnerReleaseBinary)
}

func testNativeOwnerReleaseArchiveWithRealBinary(t *testing.T, osName, arch, binaryEnv, sourceEnv string, validate nativeReleaseBinaryValidator) {
	t.Helper()
	binary, source := os.Getenv(binaryEnv), os.Getenv(sourceEnv)
	if binary == "" || source == "" {
		t.Skip("explicit real native command build receipt required")
	}
	data, err := os.ReadFile(binary)
	if err != nil || !validate(data, source, runtime.Version()) {
		t.Fatal("native command build identity unavailable")
	}
	descriptor, err := OwnerTrustedNativePackageForPlatform(osName, arch)
	if err != nil {
		t.Fatal(err)
	}
	base := releaseArchiveFixture(t, osName+"-"+arch, source, data, false, false)
	duplicate := releaseArchiveFixture(t, osName+"-"+arch, source, data, true, false)
	missing := releaseArchiveFixture(t, osName+"-"+arch, source, data, false, true)
	expected := NativeOwnerReleaseExpectation{
		OS: osName, Arch: arch,
		ComponentRef: descriptor.ComponentRef, ContractID: descriptor.ContractID,
		SourceRevision: source, GoVersion: runtime.Version(),
		ArchiveDigest: archiveDigest(base), ArchiveSizeBytes: int64(len(base)),
	}
	legacy := filepath.Join(t.TempDir(), "native.tar.gz")
	if err := os.WriteFile(legacy, base, 0600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyProviderReleaseArchiveFile(osName+"-"+arch, legacy, source, runtime.Version()); err != nil {
		t.Fatal("legacy verifier rejected exact native inventory", err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	verified, err := VerifyNativeOwnerReleaseArchive(ctx, bytes.NewReader(base), expected)
	stop()
	if err != nil || verified.Descriptor() != descriptor || verified.Digest() != archiveDigest(data) ||
		verified.SizeBytes() != int64(len(data)) {
		t.Fatal("full checked native provider archive did not return exact executable")
	}
	// A caller-provided writer cannot mutate the underlying verified bytes.
	if count, err := verified.WriteTo(releaseMutatingWriter{}); err != nil || count != int64(len(data)) {
		t.Fatal("verified member transfer did not complete")
	}
	var output bytes.Buffer
	if count, err := verified.WriteTo(&output); err != nil || count != int64(len(data)) || !bytes.Equal(output.Bytes(), data) {
		t.Fatal("checked executable bytes changed during transfer")
	}
	// Each archive mutation uses a freshly matching digest/length unless
	// digest/size themselves are the negative control. A signed bad inventory
	// or gzip trailer must never return the already-read native member.
	for _, test := range []struct {
		name   string
		raw    []byte
		mutate func(*NativeOwnerReleaseExpectation)
	}{
		{"wrong_digest", base, func(e *NativeOwnerReleaseExpectation) { e.ArchiveDigest = "sha256:" + strings.Repeat("0", 64) }},
		{"wrong_size", base, func(e *NativeOwnerReleaseExpectation) { e.ArchiveSizeBytes++ }},
		{"wrong_source", base, func(e *NativeOwnerReleaseExpectation) {
			e.SourceRevision = strings.Repeat("1", 40)
			if e.SourceRevision == source {
				e.SourceRevision = strings.Repeat("2", 40)
			}
		}},
		{"wrong_toolchain", base, func(e *NativeOwnerReleaseExpectation) { e.GoVersion += "-wrong" }},
		{"duplicate_native_member", duplicate, nil},
		{"missing_native_member", missing, nil},
		{"unparsed_suffix", append(append([]byte(nil), base...), 1), nil},
		{"truncated_gzip", base[:len(base)-1], nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := expected
			want.ArchiveDigest, want.ArchiveSizeBytes = archiveDigest(test.raw), int64(len(test.raw))
			if test.mutate != nil {
				test.mutate(&want)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			got, err := VerifyNativeOwnerReleaseArchive(ctx, bytes.NewReader(test.raw), want)
			if !errors.Is(err, ErrOwnerTrustedNativePackageUnavailable) || got.SizeBytes() != 0 || got.Digest() != "" {
				t.Fatal("uncertain or invalid archive exposed executable")
			}
			var refused bytes.Buffer
			if n, err := got.WriteTo(&refused); err == nil || n != 0 || refused.Len() != 0 {
				t.Fatal("refused archive exposed member bytes")
			}
		})
	}
}

func TestProviderReleaseArchiveFileLegacyInventory(t *testing.T) {
	for _, platform := range []string{"linux", "darwin"} {
		t.Run(platform, func(t *testing.T) {
			raw := releaseArchiveFixture(t, platform, "", nil, false, false)
			p := filepath.Join(t.TempDir(), "inert.tar.gz")
			if err := os.WriteFile(p, raw, 0600); err != nil {
				t.Fatal(err)
			}
			if err := VerifyProviderReleaseArchiveFile(platform, p, "", runtime.Version()); err != nil {
				t.Fatal("legacy release verifier changed valid inventory", err)
			}
		})
	}
}

func releaseArchiveFixture(t *testing.T, platform, source string, data []byte, duplicate, missing bool) []byte {
	t.Helper()
	expected, native, err := providerReleaseInventory(platform, source)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(expected))
	for name := range expected {
		names = append(names, name)
	}
	sort.Strings(names)
	var raw bytes.Buffer
	gz, err := gzip.NewWriterLevel(&raw, gzip.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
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
		if native != "" && name == native {
			if !missing {
				mode := int64(0755)
				if platform == "windows-amd64" {
					mode = 0644 // Windows PE does not require Unix execute bits.
				}
				write(name, mode, data)
			}
			continue
		}
		write(name, 0644, []byte("inert"))
	}
	if duplicate {
		write(native, 0755, data)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return raw.Bytes()
}
