//go:build windows && amd64

package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"debug/pe"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Exact listener digest independently observed from the checksum-bound official archive.
const ownerTrustedWindowsRunnerListenerSHA256 = "0cb7dd9418d9cbc58bbb9d4c6e73398bda0fd607c19535a4dd537fbf7673d6ad"

var errOwnerTrustedWindowsPackage = errors.New("owner-trusted Windows runner package refused")

// Owner-private workspace, not a security sandbox against the same SID or
// administrators. Keep all checked ancestor handles and the exact listener
// file open without share-delete until the owning launcher has settled.
type ownerTrustedWindowsPreparedPackage struct {
	root                                  *os.Root
	held                                  []*os.File
	listener                              *os.File
	runnerDir, home, temp, listenerDigest string
}

func (*ownerTrustedWindowsPreparedPackage) String() string {
	return "[owner-private runner distribution]"
}
func (*ownerTrustedWindowsPreparedPackage) GoString() string {
	return "[owner-private runner distribution]"
}

func (p *ownerTrustedWindowsPreparedPackage) close() error {
	var err error
	if p.listener != nil {
		err = errors.Join(err, p.listener.Close())
		p.listener = nil
	}
	if p.root != nil {
		err = errors.Join(err, p.root.Close())
		p.root = nil
	}
	for i := len(p.held) - 1; i >= 0; i-- {
		err = errors.Join(err, p.held[i].Close())
	}
	p.held = nil
	if err != nil {
		return errOwnerTrustedWindowsPackage
	}
	return nil
}

func ownerTrustedWindowsFileInfo(f *os.File, directory bool) (windows.ByHandleFileInformation, bool) {
	var info windows.ByHandleFileInformation
	if f == nil {
		return info, false
	}
	h := windows.Handle(f.Fd())
	kind, err := windows.GetFileType(h)
	if err != nil || kind != windows.FILE_TYPE_DISK || windows.GetFileInformationByHandle(h, &info) != nil ||
		info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 ||
		(info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0) != directory ||
		(!directory && info.NumberOfLinks != 1) {
		return info, false
	}
	return info, true
}

// Exact local fixed-volume path only. Open each named ancestor separately
// without following reparse points and retain LIST_DIRECTORY handles without
// share-delete. Metadata-only handles would not enforce delete sharing.
// Reopen every named component after the full chain is held and compare file
// IDs. Each outer ancestor is then nonempty with an exact held child: Windows
// refuses setting a reparse point on a nonempty directory (MS-FSA 2.1.5.10.37).
// Share modes do NOT fence attributes-only access. The final owner-private
// root must additionally establish its own protected ACL, created by the
// trusted launcher; this is not same-SID or administrator isolation.
func ownerTrustedWindowsOpenChain(name string) ([]*os.File, error) {
	vol := filepath.VolumeName(name)
	if len(vol) != 2 || vol[1] != ':' || !filepath.IsAbs(name) || filepath.Clean(name) != name || strings.ContainsAny(name, "\x00\r\n\"") {
		return nil, errOwnerTrustedWindowsPackage
	}
	drive := vol + "\\"
	d, err := windows.UTF16PtrFromString(drive)
	// DRIVE_FIXED is the documented Win32 GetDriveType value 3.
	if err != nil || windows.GetDriveType(d) != 3 {
		return nil, errOwnerTrustedWindowsPackage
	}
	var held []*os.File
	fail := func() ([]*os.File, error) {
		for i := len(held) - 1; i >= 0; i-- {
			_ = held[i].Close()
		}
		return nil, errOwnerTrustedWindowsPackage
	}
	h, err := windows.CreateFile(d, windows.FILE_LIST_DIRECTORY|windows.FILE_READ_ATTRIBUTES|windows.READ_CONTROL, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return fail()
	}
	root := os.NewFile(uintptr(h), drive)
	if root == nil {
		_ = windows.CloseHandle(h)
		return fail()
	}
	held = append(held, root)
	rootInfo, ok := ownerTrustedWindowsFileInfo(root, true)
	var filesystem [32]uint16
	if !ok || windows.GetVolumeInformationByHandle(h, nil, 0, nil, nil, nil, &filesystem[0], uint32(len(filesystem))) != nil || windows.UTF16ToString(filesystem[:]) != "NTFS" {
		return fail()
	}
	current := drive
	if name != drive {
		for _, part := range strings.Split(strings.TrimPrefix(name, drive), "\\") {
			if !validOwnerTrustedWindowsZIPName(part) || strings.Contains(part, "/") {
				return fail()
			}
			current = filepath.Join(current, part)
			f, e := ownerTrustedWindowsOpenRelative(held[len(held)-1], part, current, true)
			if e != nil {
				return fail()
			}
			held = append(held, f)
			info, ok := ownerTrustedWindowsFileInfo(f, true)
			if !ok || info.VolumeSerialNumber != rootInfo.VolumeSerialNumber {
				return fail()
			}
		}
	}
	// Verify complete named chain with exact volume/file identity after
	// handle-relative parent/child acquisition. Every outer directory
	// now contains a direct held child protected against deletion.
	for _, f := range held {
		ptr, e := windows.UTF16PtrFromString(f.Name())
		if e != nil {
			return fail()
		}
		h, e := windows.CreateFile(ptr, windows.FILE_LIST_DIRECTORY|windows.FILE_READ_ATTRIBUTES|windows.READ_CONTROL, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
		if e != nil {
			return fail()
		}
		named := os.NewFile(uintptr(h), f.Name())
		if named == nil {
			_ = windows.CloseHandle(h)
			return fail()
		}
		original, ok := ownerTrustedWindowsFileInfo(f, true)
		current, nowOK := ownerTrustedWindowsFileInfo(named, true)
		closeErr := named.Close()
		if !ok || !nowOK || closeErr != nil || original.VolumeSerialNumber != current.VolumeSerialNumber || original.FileIndexHigh != current.FileIndexHigh || original.FileIndexLow != current.FileIndexLow {
			return fail()
		}
	}
	return held, nil
}

// NtCreateFile is the pinned x/sys handle-relative interface. Only a
// single validated child name may be resolved relative to the previous
// exact directory handle; neither an absolute path nor a reparse is allowed.
func ownerTrustedWindowsOpenRelative(parent *os.File, part, name string, directory bool) (*os.File, error) {
	if parent == nil || !validOwnerTrustedWindowsZIPName(part) || strings.Contains(part, "/") {
		return nil, errOwnerTrustedWindowsPackage
	}
	child, err := windows.NewNTUnicodeString(part)
	if err != nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	oa := windows.OBJECT_ATTRIBUTES{Length: uint32(unsafe.Sizeof(windows.OBJECT_ATTRIBUTES{})), RootDirectory: windows.Handle(parent.Fd()), ObjectName: child, Attributes: windows.OBJ_CASE_INSENSITIVE | windows.OBJ_DONT_REPARSE}
	var iosb windows.IO_STATUS_BLOCK
	var h windows.Handle
	access := uint32(windows.GENERIC_READ | windows.SYNCHRONIZE)
	share := uint32(windows.FILE_SHARE_READ)
	options := uint32(windows.FILE_NON_DIRECTORY_FILE | windows.FILE_SYNCHRONOUS_IO_NONALERT | windows.FILE_OPEN_REPARSE_POINT)
	if directory {
		access = windows.FILE_LIST_DIRECTORY | windows.FILE_READ_ATTRIBUTES | windows.READ_CONTROL | windows.SYNCHRONIZE
		share |= windows.FILE_SHARE_WRITE
		options = windows.FILE_DIRECTORY_FILE | windows.FILE_SYNCHRONOUS_IO_NONALERT | windows.FILE_OPEN_REPARSE_POINT
	}
	if err = windows.NtCreateFile(&h, access, &oa, &iosb, nil, 0, share, windows.FILE_OPEN, options, 0, 0); err != nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	f := os.NewFile(uintptr(h), name)
	if f == nil {
		_ = windows.CloseHandle(h)
		return nil, errOwnerTrustedWindowsPackage
	}
	if _, ok := ownerTrustedWindowsFileInfo(f, directory); !ok {
		_ = f.Close()
		return nil, errOwnerTrustedWindowsPackage
	}
	return f, nil
}

// Exact user-owned protected DACL at attempt root, and owner-only or SYSTEM
// access on all derived entries. Reject null/default ACL, any other ACE type
// or principal; root allows inherited child object/container rights.
func ownerTrustedWindowsPrivateACLDiagnostic(f *os.File, owner *windows.SID, root bool) string {
	sd, err := windows.GetSecurityInfo(windows.Handle(f.Fd()), windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil || sd == nil || !sd.IsValid() {
		return "descriptor"
	}
	actual, defaulted, err := sd.Owner()
	if err != nil || actual == nil {
		return "owner_absent_or_read_error"
	}
	if defaulted || !actual.Equals(owner) {
		return fmt.Sprintf("owner_identity defaulted=%t user_equal=%t builtin_admin_equal=%t", defaulted, actual.Equals(owner), actual.IsWellKnown(windows.WinBuiltinAdministratorsSid))
	}
	control, _, err := sd.Control()
	if err != nil || (root && control&windows.SE_DACL_PROTECTED == 0) {
		return "control_or_unprotected_root"
	}
	acl, defaulted, err := sd.DACL()
	if err != nil || defaulted || acl == nil || acl.AceCount == 0 || acl.AceCount > 16 {
		return "dacl_absent_defaulted_or_count"
	}
	ownerAccess := false
	for i := uint32(0); i < uint32(acl.AceCount); i++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if windows.GetAce(acl, i, &ace) != nil || ace == nil || ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE || ace.Header.AceSize < 16 {
			return "ace_type_size_or_read"
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if !sid.IsValid() || uint32(ace.Header.AceSize) < 8+windows.GetLengthSid(sid) {
			return "invalid_sid_or_size"
		}
		isOwner := sid.Equals(owner)
		if !isOwner && !sid.IsWellKnown(windows.WinLocalSystemSid) {
			return "foreign_principal"
		}
		if isOwner && ace.Header.AceFlags&windows.INHERIT_ONLY_ACE == 0 && (!root || ace.Header.AceFlags&(windows.OBJECT_INHERIT_ACE|windows.CONTAINER_INHERIT_ACE) == windows.OBJECT_INHERIT_ACE|windows.CONTAINER_INHERIT_ACE) {
			ownerAccess = true
		}
	}
	if !ownerAccess {
		return "owner_access_missing"
	}
	return ""
}

func ownerTrustedWindowsPrivateACL(f *os.File, owner *windows.SID, root bool) bool {
	reason := ownerTrustedWindowsPrivateACLDiagnostic(f, owner, root)
	if reason != "" {
		fmt.Fprintln(os.Stderr, "native_package_acl_diagnostic="+reason)
	}
	return reason == ""
}

func prepareOwnerTrustedWindowsPackage(ctx context.Context, archive, attempt string) (*ownerTrustedWindowsPreparedPackage, error) {
	return prepareOwnerTrustedWindowsPackageWithIdentity(ctx, archive, attempt, ownerTrustedWindowsRunnerArchiveBytes, ownerTrustedWindowsRunnerArchiveSHA256, ownerTrustedWindowsRunnerListenerSHA256)
}

func prepareOwnerTrustedWindowsPackageWithIdentity(ctx context.Context, archive, attempt string, size int64, digest, listenerDigest string) (result *ownerTrustedWindowsPreparedPackage, err error) {
	fail := func(stage int) (*ownerTrustedWindowsPreparedPackage, error) {
		return nil, fmt.Errorf("%w: signed_source_line=%d", errOwnerTrustedWindowsPackage, stage)
	}
	if ctx == nil || ctx.Err() != nil || size <= 0 || size > ownerTrustedWindowsZIPMaxBytes || !filepath.IsAbs(archive) || filepath.Clean(archive) != archive {
		return fail(254)
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) > 2*time.Minute {
		return fail(258)
	}
	user, e := windows.GetCurrentProcessToken().GetTokenUser()
	if e != nil || user == nil || user.User.Sid == nil {
		return fail(262)
	}
	owner := user.User.Sid
	p := &ownerTrustedWindowsPreparedPackage{}
	defer func() {
		if result == nil {
			_ = p.close()
		}
	}()
	p.held, e = ownerTrustedWindowsOpenChain(attempt)
	if e != nil || len(p.held) == 0 {
		return fail(273)
	}
	attemptFile := p.held[len(p.held)-1]
	if !ownerTrustedWindowsPrivateACL(attemptFile, owner, true) {
		return fail(277)
	}
	archiveParents, e := ownerTrustedWindowsOpenChain(filepath.Dir(archive))
	if e != nil {
		return fail(281)
	}
	p.held = append(p.held, archiveParents...)
	if !validOwnerTrustedWindowsZIPName(filepath.Base(archive)) {
		return fail(285)
	}
	f, e := ownerTrustedWindowsOpenRelative(archiveParents[len(archiveParents)-1], filepath.Base(archive), archive, false)
	if e != nil {
		return fail(289)
	}
	defer f.Close()
	before, ok := ownerTrustedWindowsFileInfo(f, false)
	if !ok || (uint64(before.FileSizeHigh)<<32|uint64(before.FileSizeLow)) != uint64(size) {
		return fail(294)
	}
	raw, e := io.ReadAll(io.LimitReader(ownerTrustedWindowsZIPReader{ctx, f}, size+1))
	if e != nil || int64(len(raw)) != size {
		return fail(298)
	}
	id, e := inspectOwnerTrustedWindowsZIP(ctx, raw, size, digest)
	if e != nil || id.listenerDigest != listenerDigest {
		return fail(302)
	}
	// Only after complete immutable byte/digest/CRC census materialize
	// anything. A partial private attempt is left for owner disposition.
	p.root, e = os.OpenRoot(attempt)
	if e != nil {
		return fail(308)
	}
	heldInfo, e := attemptFile.Stat()
	if e != nil {
		return fail(312)
	}
	rootInfo, e := p.root.Stat(".")
	if e != nil || !os.SameFile(heldInfo, rootInfo) {
		return fail(316)
	}
	r, e := p.root.Open(".")
	if e != nil {
		return fail(320)
	}
	entries, readErr := r.ReadDir(1)
	closeErr := r.Close()
	if readErr != io.EOF || closeErr != nil || len(entries) != 0 {
		return fail(325)
	}
	for _, name := range []string{"runner", "home", "temp"} {
		if ctx.Err() != nil || p.root.Mkdir(name, 0700) != nil {
			return fail(329)
		}
		child, e := p.root.Open(name)
		if e != nil {
			return fail(333)
		}
		_, ok := ownerTrustedWindowsFileInfo(child, true)
		private := ownerTrustedWindowsPrivateACL(child, owner, false)
		closeChildErr := child.Close()
		if !ok || !private || closeChildErr != nil {
			return fail(339)
		}
	}
	p.runnerDir = filepath.Join(attempt, "runner")
	p.home = filepath.Join(attempt, "home")
	p.temp = filepath.Join(attempt, "temp")
	z, e := zip.NewReader(bytes.NewReader(raw), size)
	if e != nil {
		return fail(347)
	}
	// Reuse previously validated names and immutable bytes. Exclusive
	// file creation, no links or replacement; os.Root enforces containment.
	for _, member := range z.File {
		if ctx.Err() != nil {
			return fail(353)
		}
		name := "runner/" + strings.TrimSuffix(member.Name, "/")
		dir := strings.HasSuffix(member.Name, "/")
		parent := path.Dir(name)
		if dir {
			parent = name
		}
		if p.root.MkdirAll(parent, 0700) != nil {
			return fail(362)
		}
		// Every ancestor was freshly created in the private root. Check
		// actual directory/file metadata and ACL before materializing.
		for current := parent; current != "."; current = path.Dir(current) {
			d, e := p.root.Open(current)
			if e != nil {
				return fail(369)
			}
			_, ok := ownerTrustedWindowsFileInfo(d, true)
			private := ownerTrustedWindowsPrivateACL(d, owner, false)
			closeDirErr := d.Close()
			if !ok || !private || closeDirErr != nil {
				return fail(375)
			}
		}
		if dir {
			continue
		}
		in, e := member.Open()
		if e != nil {
			return fail(383)
		}
		out, e := p.root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			_ = in.Close()
			return fail(388)
		}
		n, copyErr := io.Copy(out, io.LimitReader(ownerTrustedWindowsZIPReader{ctx, in}, int64(member.UncompressedSize64)+1))
		inErr := in.Close()
		_, ok := ownerTrustedWindowsFileInfo(out, false)
		private := ownerTrustedWindowsPrivateACL(out, owner, false)
		outErr := out.Close()
		if copyErr != nil || inErr != nil || outErr != nil || uint64(n) != member.UncompressedSize64 || !ok || !private {
			return fail(396)
		}
	}
	// Hold exact fixed direct listener, independently hash extracted bytes
	// and verify AMD64 executable rather than a DLL or other platform.
	for _, dir := range []string{p.runnerDir, p.home, p.temp, filepath.Join(p.runnerDir, "bin")} {
		chain, e := ownerTrustedWindowsOpenChain(dir)
		if e != nil {
			return fail(404)
		}
		p.held = append(p.held, chain...)
		if len(chain) == 0 || !ownerTrustedWindowsPrivateACL(chain[len(chain)-1], owner, false) {
			return fail(408)
		}
	}
	listener := filepath.Join(p.runnerDir, "bin", "Runner.Listener.exe")
	p.listener, e = ownerTrustedWindowsOpenRelative(p.held[len(p.held)-1], filepath.Base(listener), listener, false)
	if e != nil {
		return fail(414)
	}
	if !ownerTrustedWindowsPrivateACL(p.listener, owner, false) {
		return fail(417)
	}
	hash := sha256.New()
	n, e := io.Copy(hash, io.LimitReader(ownerTrustedWindowsZIPReader{ctx, p.listener}, ownerTrustedWindowsZIPMaxBytes+1))
	if e != nil || n <= 0 || n > ownerTrustedWindowsZIPMaxBytes || hex.EncodeToString(hash.Sum(nil)) != id.listenerDigest {
		return fail(422)
	}
	image, e := pe.NewFile(p.listener)
	if e != nil {
		return fail(426)
	}
	if image.Machine != pe.IMAGE_FILE_MACHINE_AMD64 || image.Characteristics&pe.IMAGE_FILE_EXECUTABLE_IMAGE == 0 || image.Characteristics&pe.IMAGE_FILE_DLL != 0 {
		_ = image.Close()
		return fail(430)
	}
	optional, ok := image.OptionalHeader.(*pe.OptionalHeader64)
	text := image.Section(".text")
	valid := ok && text != nil && optional.AddressOfEntryPoint >= text.VirtualAddress && uint64(optional.AddressOfEntryPoint) < uint64(text.VirtualAddress)+uint64(text.VirtualSize)
	if image.Close() != nil || !valid || ctx.Err() != nil {
		return fail(436)
	}
	p.listenerDigest = id.listenerDigest
	return p, nil
}
