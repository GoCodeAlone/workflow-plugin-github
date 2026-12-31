//go:build windows && amd64

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

func ownerTrustedWindowsFixtureDirectory(t *testing.T, parent, name string, private bool) string {
	t.Helper()
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	sid := user.User.Sid.String()
	sddl := "O:" + sid + "D:P(A;OICI;FA;;;" + sid + ")(A;OICI;FA;;;SY)"
	if !private {
		sddl += "(A;OICI;FR;;;WD)"
	}
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		t.Fatal(err)
	}
	sa := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	name = filepath.Join(parent, name)
	ptr, err := windows.UTF16PtrFromString(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.CreateDirectory(ptr, &sa); err != nil {
		t.Fatal(err)
	}
	return name
}

// The MS-FSA FSCTL_SET_REPARSE_POINT access check distinguishes the
// mount-point tag from the symbolic-link privilege check. Use an actual
// NTFS directory junction in the invocation-owned empty fixture only;
// no developer mode, elevation, command shell or external path.
func ownerTrustedWindowsFixtureJunction(t *testing.T, parent, target string) string {
	t.Helper()
	if !filepath.IsAbs(parent) || filepath.Clean(parent) != parent || filepath.Dir(target) != parent || filepath.Clean(target) != target {
		t.Fatal("junction fixture target is not an exact owned sibling")
	}
	targetEntries, err := os.ReadDir(target)
	if err != nil || len(targetEntries) != 0 {
		t.Fatal("junction fixture target is not empty")
	}
	alias := ownerTrustedWindowsFixtureDirectory(t, parent, "reparse-alias", true)
	ptr, err := windows.UTF16PtrFromString(alias)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(ptr, windows.GENERIC_READ|windows.GENERIC_WRITE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		t.Fatalf("owned junction directory open: %v", err)
	}
	var before windows.ByHandleFileInformation
	if windows.GetFileInformationByHandle(h, &before) != nil || before.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0 || before.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		_ = windows.CloseHandle(h)
		t.Fatal("owned junction preimage differs")
	}
	// Prove the same held alias is a usable ordinary directory BEFORE
	// setting a reparse point; no package write or unrelated path.
	chain, err := ownerTrustedWindowsOpenChain(alias)
	if err != nil {
		_ = windows.CloseHandle(h)
		t.Fatal("ordinary held alias refused before reparse creation")
	}
	for i := len(chain) - 1; i >= 0; i-- {
		if e := chain[i].Close(); e != nil {
			_ = windows.CloseHandle(h)
			t.Fatal(e)
		}
	}
	sub, err := windows.UTF16FromString(`\??\` + target)
	if err != nil {
		_ = windows.CloseHandle(h)
		t.Fatal(err)
	}
	printName, err := windows.UTF16FromString(target)
	if err != nil {
		_ = windows.CloseHandle(h)
		t.Fatal(err)
	}
	// MS-FSCC 2.1.2.5 MOUNT_POINT_REPARSE_DATA_BUFFER (tag 0xA0000003).
	// Offsets and lengths are UTF-16 byte counts, excluding terminators.
	n := 16 + 2*(len(sub)+len(printName))
	if n > windows.MAXIMUM_REPARSE_DATA_BUFFER_SIZE {
		_ = windows.CloseHandle(h)
		t.Fatal("junction buffer exceeds documented bound")
	}
	buf := make([]byte, n)
	binary.LittleEndian.PutUint32(buf[0:4], windows.IO_REPARSE_TAG_MOUNT_POINT)
	binary.LittleEndian.PutUint16(buf[4:6], uint16(n-8))
	binary.LittleEndian.PutUint16(buf[10:12], uint16(2*(len(sub)-1)))
	binary.LittleEndian.PutUint16(buf[12:14], uint16(2*len(sub)))
	binary.LittleEndian.PutUint16(buf[14:16], uint16(2*(len(printName)-1)))
	for i, c := range append(sub, printName...) {
		binary.LittleEndian.PutUint16(buf[16+2*i:18+2*i], c)
	}
	exactReparse := func() bool {
		var data [windows.MAXIMUM_REPARSE_DATA_BUFFER_SIZE]byte
		var returned uint32
		return windows.DeviceIoControl(h, windows.FSCTL_GET_REPARSE_POINT, nil, 0, &data[0], uint32(len(data)), &returned, nil) == nil &&
			returned == uint32(len(buf)) && bytes.Equal(data[:6], buf[:6]) && bytes.Equal(data[8:returned], buf[8:])
	}
	// Cleanup owns only this still-held directory handle. Delete the exact
	// matching reparse tag without following its target or deleting a tree.
	t.Cleanup(func() {
		defer func() {
			if err := windows.CloseHandle(h); err != nil {
				t.Error(err)
			}
		}()
		var info windows.ByHandleFileInformation
		if windows.GetFileInformationByHandle(h, &info) != nil || info.VolumeSerialNumber != before.VolumeSerialNumber || info.FileIndexHigh != before.FileIndexHigh || info.FileIndexLow != before.FileIndexLow {
			t.Error("junction cleanup identity unknown")
			return
		}
		if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
			if !exactReparse() {
				t.Error("junction cleanup tag/target differs")
				return
			}
			var header [8]byte
			binary.LittleEndian.PutUint32(header[:4], windows.IO_REPARSE_TAG_MOUNT_POINT)
			var returned uint32
			if err := windows.DeviceIoControl(h, windows.FSCTL_DELETE_REPARSE_POINT, &header[0], uint32(len(header)), nil, 0, &returned, nil); err != nil {
				t.Errorf("owned junction tag cleanup: %v", err)
				return
			}
			if windows.GetFileInformationByHandle(h, &info) != nil || info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 || info.VolumeSerialNumber != before.VolumeSerialNumber || info.FileIndexHigh != before.FileIndexHigh || info.FileIndexLow != before.FileIndexLow {
				t.Error("junction tag cleanup not confirmed")
			}
		}
	})
	var returned uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_SET_REPARSE_POINT, &buf[0], uint32(len(buf)), nil, 0, &returned, nil); err != nil {
		t.Fatalf("owned NTFS junction setup unavailable: %v", err)
	}
	var tagged windows.ByHandleFileInformation
	if windows.GetFileInformationByHandle(h, &tagged) != nil || tagged.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 || !exactReparse() {
		t.Fatal("actual junction tag/target readback differs")
	}
	want, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.Stat(alias)
	if err != nil || !os.SameFile(want, got) {
		t.Fatal("actual junction did not resolve to the owned target")
	}
	if chain, err := ownerTrustedWindowsOpenChain(alias); err == nil {
		for i := len(chain) - 1; i >= 0; i-- {
			_ = chain[i].Close()
		}
		t.Fatal("actual junction accepted by handle-relative chain")
	}
	return alias
}

func TestOwnerTrustedWindowsPreparedPackageNative(t *testing.T) {
	parent := t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	executable, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	if len(executable) == 0 || len(executable) > ownerTrustedWindowsZIPMaxBytes {
		t.Fatal("test executable out of bounds")
	}
	raw := windowsArchiveFixture(t, []windowsArchiveFixtureMember{{name: "bin/Runner.Listener.exe", content: string(executable), mode: 0600}, {name: "externals/node24/bin/node.exe", content: "synthetic inert data", mode: 0600}})
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	listenerHash := sha256.Sum256(executable)
	archive := filepath.Join(parent, "fixture.zip")
	if err := os.WriteFile(archive, raw, 0600); err != nil {
		t.Fatal(err)
	}
	run := func(a, dir, hash string) (*ownerTrustedWindowsPreparedPackage, error) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		return prepareOwnerTrustedWindowsPackageWithIdentity(ctx, a, dir, int64(len(raw)), hash, hex.EncodeToString(listenerHash[:]))
	}
	t.Run("exact_private", func(t *testing.T) {
		attempt := ownerTrustedWindowsFixtureDirectory(t, parent, "exact", true)
		openForDelete := func(dir string) (windows.Handle, error) {
			ptr, e := windows.UTF16PtrFromString(dir)
			if e != nil {
				return 0, e
			}
			return windows.CreateFile(ptr, windows.DELETE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
		}
		// Matched actual delete access before the held root, then exact
		// sharing refusal while custody is established. No reparse mutation.
		for _, dir := range []string{parent, attempt} {
			h, e := openForDelete(dir)
			if e != nil {
				t.Fatal(e)
			}
			if e = windows.CloseHandle(h); e != nil {
				t.Fatal(e)
			}
		}
		got, err := run(archive, attempt, digest)
		if err != nil || got == nil {
			t.Fatalf("private package refused: %v", err)
		}
		defer func() {
			if err := got.close(); err != nil {
				t.Fatal(err)
			}
		}()
		for _, dir := range []string{parent, attempt, got.runnerDir, filepath.Join(got.runnerDir, "bin")} {
			h, e := openForDelete(dir)
			if e == nil {
				_ = windows.CloseHandle(h)
				t.Fatal("held directory allowed delete access")
			}
			if !errors.Is(e, windows.ERROR_SHARING_VIOLATION) {
				t.Fatalf("directory delete refusal not sharing fence: %v", e)
			}
		}
		if got.listenerDigest != hex.EncodeToString(listenerHash[:]) || got.listener == nil {
			t.Fatal("held listener invalid")
		}
		data, err := os.ReadFile(filepath.Join(got.runnerDir, "externals", "node24", "bin", "node.exe"))
		if err != nil || string(data) != "synthetic inert data" {
			t.Fatal("materialized bytes mismatch")
		}
		for _, d := range []string{got.home, got.temp} {
			entries, e := os.ReadDir(d)
			if e != nil || len(entries) != 0 {
				t.Fatal("attempt directory not pristine")
			}
		}
	})
	t.Run("explicit_owner_create_and_collision", func(t *testing.T) {
		attempt := ownerTrustedWindowsFixtureDirectory(t, parent, "explicit-owner", true)
		held, err := ownerTrustedWindowsOpenChain(attempt)
		if err != nil || len(held) == 0 {
			t.Fatal("private attempt not held")
		}
		defer func() {
			if err := closeOwnerTrustedWindowsDirectoryChain(held); err != nil {
				t.Fatal(err)
			}
		}()
		user, err := windows.GetCurrentProcessToken().GetTokenUser()
		if err != nil {
			t.Fatal(err)
		}
		m, err := newOwnerTrustedWindowsMaterializer(held[len(held)-1], user.User.Sid)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		chain, err := m.directoryChain(ctx, "runner/bin")
		if err != nil || len(chain) != 2 {
			t.Fatal("explicit owner directory creation refused")
		}
		defer func() {
			if err := closeOwnerTrustedWindowsDirectoryChain(chain); err != nil {
				t.Fatal(err)
			}
		}()
		for _, dir := range chain {
			if !ownerTrustedWindowsPrivateACL(dir, user.User.Sid, true) {
				t.Fatal("created directory lacks exact owner/protected inheritable DACL")
			}
		}
		out, err := m.createFile(chain[1], "fixture.exe")
		if err != nil {
			t.Fatal("explicit owner file creation refused")
		}
		if !ownerTrustedWindowsPrivateACLMode(out, user.User.Sid, true, false) {
			_ = out.Close()
			t.Fatal("created file lacks exact owner/protected DACL")
		}
		_, writeErr := out.WriteString("original")
		if closeErr := out.Close(); writeErr != nil || closeErr != nil {
			t.Fatal("owned file write/close refused")
		}
		if replacement, err := m.createFile(chain[1], "fixture.exe"); err == nil || replacement != nil {
			if replacement != nil {
				_ = replacement.Close()
			}
			t.Fatal("exclusive creation replaced an existing file")
		}
		got, err := os.ReadFile(filepath.Join(attempt, "runner", "bin", "fixture.exe"))
		if err != nil || string(got) != "original" {
			t.Fatal("exclusive collision modified original")
		}
		// Unknown preexisting directory, even with the expected owner/DACL,
		// is not silently adopted by this materializer.
		ownerTrustedWindowsFixtureDirectory(t, attempt, "foreign-dir", true)
		if foreign, err := m.directoryChain(ctx, "foreign-dir"); err == nil || len(foreign) != 0 {
			_ = closeOwnerTrustedWindowsDirectoryChain(foreign)
			t.Fatal("foreign directory was silently adopted")
		}
		reopened, err := m.directoryChain(ctx, "runner/bin")
		if err != nil || len(reopened) != 2 {
			t.Fatal("exact known directory chain did not reopen")
		}
		if err := closeOwnerTrustedWindowsDirectoryChain(reopened); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("broad_owner_acl", func(t *testing.T) {
		attempt := ownerTrustedWindowsFixtureDirectory(t, parent, "broad", false)
		got, err := run(archive, attempt, digest)
		if got != nil || err == nil {
			t.Fatal("broad ACL accepted")
		}
		entries, e := os.ReadDir(attempt)
		if e != nil || len(entries) != 0 {
			t.Fatal("refused root mutated")
		}
	})
	t.Run("wrong_archive_digest", func(t *testing.T) {
		attempt := ownerTrustedWindowsFixtureDirectory(t, parent, "wrong-digest", true)
		got, err := run(archive, attempt, "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
		if got != nil || err == nil {
			t.Fatal("wrong digest accepted")
		}
		entries, e := os.ReadDir(attempt)
		if e != nil || len(entries) != 0 {
			t.Fatal("refused root mutated")
		}
	})
	t.Run("nonempty_root", func(t *testing.T) {
		attempt := ownerTrustedWindowsFixtureDirectory(t, parent, "nonempty", true)
		marker := filepath.Join(attempt, "existing")
		if err := os.WriteFile(marker, []byte("original"), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := run(archive, attempt, digest)
		if got != nil || err == nil {
			t.Fatal("nonempty root accepted")
		}
		data, e := os.ReadFile(marker)
		if e != nil || string(data) != "original" {
			t.Fatal("foreign content modified")
		}
	})
	t.Run("reparse_attempt_alias", func(t *testing.T) {
		actual := ownerTrustedWindowsFixtureDirectory(t, parent, "reparse-target", true)
		alias := ownerTrustedWindowsFixtureJunction(t, parent, actual)
		got, err := run(archive, alias, digest)
		if got != nil || err == nil {
			t.Fatal("reparse root accepted")
		}
		entries, e := os.ReadDir(actual)
		if e != nil || len(entries) != 0 {
			t.Fatal("reparse target mutated")
		}
	})
	t.Run("archive_hardlink", func(t *testing.T) {
		attempt := ownerTrustedWindowsFixtureDirectory(t, parent, "hardlink", true)
		alias := filepath.Join(parent, "alias.zip")
		if err := os.Link(archive, alias); err != nil {
			t.Fatal(err)
		}
		got, err := run(alias, attempt, digest)
		if got != nil || err == nil {
			t.Fatal("hardlinked archive accepted")
		}
		entries, e := os.ReadDir(attempt)
		if e != nil || len(entries) != 0 {
			t.Fatal("refused root mutated")
		}
	})
}
