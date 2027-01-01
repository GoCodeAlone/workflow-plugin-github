//go:build darwin && arm64

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type nativeRunnerTestMember struct {
	header tar.Header
	data   []byte
}

func nativeRunnerTestArchive(t *testing.T, root string, members []nativeRunnerTestMember, trailer []byte) (string, ownerTrustedDarwinArchiveIdentity) {
	t.Helper()
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	tw := tar.NewWriter(gz)
	for _, member := range members {
		h := member.header
		h.Size = int64(len(member.data))
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(member.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	data := append(compressed.Bytes(), trailer...)
	file := filepath.Join(root, "runner.tar.gz")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	identity := ownerTrustedDarwinOfficialArchive()
	identity.size, identity.hash = int64(len(data)), hex.EncodeToString(sum[:])
	return file, identity
}

func nativeRunnerTestRoots(t *testing.T) (string, string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	attempt := filepath.Join(root, "attempt")
	if err := os.Mkdir(attempt, 0700); err != nil {
		t.Fatal(err)
	}
	return root, attempt
}

func TestOwnerTrustedDarwinPackageMaterialization(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Fatal("native qualification must use an ordinary non-root owner")
	}
	const component = "provider://workflow-plugin-github/native-test"
	componentDigest := "sha256:" + strings.Repeat("a", 64)
	prepare := func(ctx context.Context, archive, attempt string, identity ownerTrustedDarwinArchiveIdentity) (ownerTrustedDarwinListenerConfig, error) {
		return prepareOwnerTrustedDarwinPackageWithIdentity(ctx, archive, attempt, "/usr/bin:/bin", component, componentDigest, identity)
	}
	member := func(name string, data []byte) nativeRunnerTestMember {
		return nativeRunnerTestMember{header: tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0755}, data: data}
	}
	t.Run("actual_native_fixture", func(t *testing.T) {
		root, attempt := nativeRunnerTestRoots(t)
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(exe)
		if err != nil {
			t.Fatal(err)
		}
		archive, identity := nativeRunnerTestArchive(t, root, []nativeRunnerTestMember{
			{header: tar.Header{Name: "./", Typeflag: tar.TypeDir, Mode: 0755}},
			{header: tar.Header{Name: "./bin/", Typeflag: tar.TypeDir, Mode: 0755}},
			member("./bin/Runner.Listener", data),
			{header: tar.Header{Name: "./externals/dependency", Typeflag: tar.TypeReg, Mode: 0644}, data: []byte("inert payload")},
		}, nil)
		ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		got, err := prepare(ctx, archive, attempt, identity)
		sum := sha256.Sum256(data)
		if err != nil || got.RunnerDir != filepath.Join(attempt, "runner") || got.Home != filepath.Join(attempt, "home") ||
			got.Temp != filepath.Join(attempt, "temp") || got.ListenerDigest != hex.EncodeToString(sum[:]) ||
			got.ComponentRef != component || got.ComponentDigest != componentDigest {
			t.Fatal("native fixture custody not established")
		}
		materialized, err := os.ReadFile(filepath.Join(got.RunnerDir, "bin", "Runner.Listener"))
		if err != nil || !bytes.Equal(materialized, data) {
			t.Fatal("materialized executable bytes changed")
		}
		dependency, err := os.ReadFile(filepath.Join(got.RunnerDir, "externals", "dependency"))
		info, statErr := os.Stat(filepath.Join(got.RunnerDir, "externals", "dependency"))
		if err != nil || statErr != nil || info.Mode().Perm() != 0600 || string(dependency) != "inert payload" {
			t.Fatal("materialized dependency custody changed")
		}
		// This synthetic archive contains the actual native Go test
		// executable, not the official runner. No process is started and
		// no official archive/package/signature qualification is claimed.
	})
	for _, tc := range []struct {
		name    string
		extra   nativeRunnerTestMember
		trailer []byte
	}{
		{"traversal", member("../escape", []byte("bad")), nil},
		{"absolute", member("/escape", []byte("bad")), nil},
		{"nested_traversal", member("bin/../escape", []byte("bad")), nil},
		{"symlink", nativeRunnerTestMember{header: tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "../escape", Mode: 0777}}, nil},
		{"hardlink", nativeRunnerTestMember{header: tar.Header{Name: "link", Typeflag: tar.TypeLink, Linkname: "bin/Runner.Listener", Mode: 0755}}, nil},
		{"duplicate", member("bin/Runner.Listener", []byte("bad")), nil},
		{"case_collision", member("BIN/other", []byte("bad")), nil},
		{"file_parent_collision", member("bin", []byte("bad")), nil},
		{"credential_file", member(".credentials", []byte("bad")), nil},
		{"environment_file", member(".env", []byte("bad")), nil},
		{"setuid", nativeRunnerTestMember{header: tar.Header{Name: "setuid", Typeflag: tar.TypeReg, Mode: 04755}, data: []byte("bad")}, nil},
		{"pax_metadata", nativeRunnerTestMember{header: tar.Header{Name: "other", Typeflag: tar.TypeReg, Mode: 0755, PAXRecords: map[string]string{"SCHILY.xattr.user.test": "bad"}}, data: []byte("bad")}, nil},
		{"trailing_gzip_data", nativeRunnerTestMember{}, []byte("bad")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, attempt := nativeRunnerTestRoots(t)
			members := []nativeRunnerTestMember{member("bin/Runner.Listener", []byte("inert non-Mach-O"))}
			if tc.extra.header.Name != "" {
				members = append(members, tc.extra)
			}
			archive, identity := nativeRunnerTestArchive(t, root, members, tc.trailer)
			ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if _, err := prepare(ctx, archive, attempt, identity); err == nil {
				t.Fatal("unsafe archive accepted")
			}
			entries, err := os.ReadDir(attempt)
			if err != nil || len(entries) != 0 {
				t.Fatal("unsafe archive wrote before refusal")
			}
		})
	}
	for _, mode := range []string{"wrong_os", "wrong_arch", "wrong_version", "wrong_hash", "wrong_size", "cancelled", "archive_link", "existing_attempt"} {
		t.Run(mode, func(t *testing.T) {
			root, attempt := nativeRunnerTestRoots(t)
			archive, identity := nativeRunnerTestArchive(t, root, []nativeRunnerTestMember{member("bin/Runner.Listener", []byte("inert non-Mach-O"))}, nil)
			ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			switch mode {
			case "wrong_os":
				identity.os = "linux"
			case "wrong_arch":
				identity.arch = "amd64"
			case "wrong_version":
				identity.version = "2.0.0"
			case "wrong_hash":
				identity.hash = strings.Repeat("0", 64)
			case "wrong_size":
				identity.size++
			case "cancelled":
				stop()
			case "archive_link":
				link := archive + ".link"
				if err := os.Symlink(archive, link); err != nil {
					t.Fatal(err)
				}
				archive = link
			case "existing_attempt":
				if err := os.WriteFile(filepath.Join(attempt, "sentinel"), []byte("preserve"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := prepare(ctx, archive, attempt, identity); err == nil {
				t.Fatal("invalid setup accepted")
			}
			entries, err := os.ReadDir(attempt)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "existing_attempt" {
				data, err := os.ReadFile(filepath.Join(attempt, "sentinel"))
				if err != nil || len(entries) != 1 || string(data) != "preserve" {
					t.Fatal("pre-existing attempt modified")
				}
			} else if len(entries) != 0 {
				t.Fatal("invalid setup wrote before refusal")
			}
		})
	}
}

func TestOwnerTrustedDarwinOfficialArchive(t *testing.T) {
	archive := os.Getenv("OWNER_TRUSTED_DARWIN_OFFICIAL_ARCHIVE")
	if archive == "" {
		t.Skip("explicit checksum-pinned official runner archive required")
	}
	archive, err := filepath.EvalSymlinks(archive)
	if err != nil {
		t.Fatal(err)
	}
	_, attempt := nativeRunnerTestRoots(t)
	prepare := func(ctx context.Context, archive, attempt, trustedPath, componentRef, componentDigest string) (*ownerTrustedDarwinListener, error) {
		listener, err := prepareOwnerTrustedDarwinPackageListener(ctx, archive, attempt, trustedPath, componentRef, componentDigest)
		if err != nil {
			// The package helper's errors contain only fixed internal stages.
			t.Logf("official native preparation: %v", err)
		}
		return listener, err
	}
	observeOwnerTrustedDarwinRefusal(t, ownerTrustedDarwinFixtureEntryArgs(archive, attempt), prepare, false)
	for _, name := range []string{"runner", "home", "temp"} {
		if !ownerTrustedDarwinDirectory(filepath.Join(attempt, name)) {
			t.Fatal("official prepared directory custody changed")
		}
	}
	// Exact upstream archive and executable identity, real credential-free
	// --version probe before READY, and invalid handoff refusal. No signed
	// Compute component or actual JIT/job execution is claimed.
}

func TestOwnerTrustedDarwinOfficialLinkMaterialization(t *testing.T) {
	expected := ownerTrustedDarwinOfficialLinks()
	for _, mode := range []string{"exact_six", "nonofficial", "wrong_target", "escaping_target", "unknown_link", "hardlink", "missing_link", "missing_target", "target_link_chain", "target_case_alias", "target_nonexecutable", "target_wrong_size", "link_parent_collision"} {
		t.Run(mode, func(t *testing.T) {
			dir, attempt := nativeRunnerTestRoots(t)
			members := []nativeRunnerTestMember{
				{header: tar.Header{Name: "bin/Runner.Listener", Typeflag: tar.TypeReg, Mode: 0755}, data: []byte("inert listener header")},
				{header: tar.Header{Name: "externals/node20/bin/", Typeflag: tar.TypeDir, Mode: 0755}},
				{header: tar.Header{Name: "externals/node24/bin/", Typeflag: tar.TypeDir, Mode: 0755}},
			}
			for i, v := range expected {
				if i == 0 && mode == "missing_link" {
					continue
				}
				h := tar.Header{Name: v.name, Linkname: v.target, Typeflag: tar.TypeSymlink, Mode: 0777}
				if i == 0 {
					switch mode {
					case "wrong_target":
						h.Linkname = "../lib/node_modules/other.js"
					case "escaping_target":
						h.Linkname = "../../../../../../outside"
					case "unknown_link":
						h.Name = "externals/node20/bin/unreviewed"
					case "hardlink":
						h.Typeflag = tar.TypeLink
					}
				}
				members = append(members, nativeRunnerTestMember{header: h})
			}
			// Links deliberately precede their regular targets in the tar.
			for i, v := range expected {
				if i == 0 && mode == "missing_target" {
					continue
				}
				target := path.Join(path.Dir(v.name), v.target)
				h := tar.Header{Name: target, Typeflag: tar.TypeReg, Mode: 0755}
				data := bytes.Repeat([]byte("x"), int(v.targetBytes))
				if i == 0 {
					switch mode {
					case "target_link_chain":
						h.Typeflag, h.Linkname, data = tar.TypeSymlink, "other.js", nil
					case "target_case_alias":
						h.Name = path.Join(path.Dir(target), strings.ToUpper(path.Base(target)))
					case "target_nonexecutable":
						h.Mode = 0644
					case "target_wrong_size":
						data = append(data, 'x')
					}
				}
				members = append(members, nativeRunnerTestMember{header: h, data: data})
			}
			if mode == "link_parent_collision" {
				members = append(members, nativeRunnerTestMember{header: tar.Header{Name: expected[0].name + "/child", Typeflag: tar.TypeReg, Mode: 0644}, data: []byte("bad")})
			}
			archive, identity := nativeRunnerTestArchive(t, dir, members, nil)
			ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			f, _, err := openOwnerTrustedDarwinArchive(ctx, archive, identity)
			if err != nil {
				t.Fatal("fixture archive custody")
			}
			defer f.Close()
			// The private scanner exercises the reviewed shape using inert
			// synthetic bytes. Public preparation enables this exception only
			// for the exact actual official identity, never these fixtures.
			err = scanOwnerTrustedDarwinArchive(ctx, f, nil, mode != "nonofficial")
			if mode != "exact_six" {
				if err == nil {
					t.Fatal("invalid official link inventory accepted")
				}
				entries, err := os.ReadDir(attempt)
				if err != nil || len(entries) != 0 {
					t.Fatal("rejected inventory wrote before refusal")
				}
				return
			}
			if err != nil {
				t.Fatal("exact six-link shape refused")
			}
			root, err := os.OpenRoot(attempt)
			if err != nil {
				t.Fatal("owned root unavailable")
			}
			defer root.Close()
			if err := scanOwnerTrustedDarwinArchive(ctx, f, root, true); err != nil {
				t.Fatalf("exact six-link materialization refused: %v", err)
			}
			for _, v := range expected {
				target := path.Join(path.Dir(v.name), v.target)
				got, err := root.Readlink(v.name)
				info, targetErr := root.Lstat(target)
				linkInfo, linkErr := root.Stat(v.name)
				if err != nil || got != v.target || targetErr != nil || linkErr != nil || !info.Mode().IsRegular() ||
					info.Size() != v.targetBytes || !os.SameFile(info, linkInfo) {
					t.Fatal("exact link no longer resolves to its direct regular target")
				}
			}
		})
	}
}
