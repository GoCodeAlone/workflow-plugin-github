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
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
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
	return ownerTrustedWindowsRelative(parent, part, name, directory, nil)
}

// A nonnil descriptor means exclusive creation, not open-or-create.
// Set the owner and protected DACL at creation: a token's default owner
// may be a group SID rather than its user SID even in a private parent.
func ownerTrustedWindowsRelative(parent *os.File, part, name string, directory bool, sd *windows.SECURITY_DESCRIPTOR) (*os.File, error) {
	if parent == nil || !validOwnerTrustedWindowsZIPName(part) || strings.Contains(part, "/") || (sd != nil && !sd.IsValid()) {
		return nil, errOwnerTrustedWindowsPackage
	}
	child, err := windows.NewNTUnicodeString(part)
	if err != nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	oa := windows.OBJECT_ATTRIBUTES{Length: uint32(unsafe.Sizeof(windows.OBJECT_ATTRIBUTES{})), RootDirectory: windows.Handle(parent.Fd()), ObjectName: child, Attributes: windows.OBJ_CASE_INSENSITIVE | windows.OBJ_DONT_REPARSE, SecurityDescriptor: sd}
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
	disposition := uint32(windows.FILE_OPEN)
	if sd != nil {
		disposition = windows.FILE_CREATE
		if !directory {
			access |= windows.GENERIC_WRITE
		}
	}
	err = windows.NtCreateFile(&h, access, &oa, &iosb, nil, 0, share, disposition, options, 0, 0)
	runtime.KeepAlive(sd)
	if err != nil {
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
func ownerTrustedWindowsPrivateACL(f *os.File, owner *windows.SID, root bool) bool {
	return ownerTrustedWindowsPrivateACLMode(f, owner, root, root)
}

func ownerTrustedWindowsPrivateACLMode(f *os.File, owner *windows.SID, protected, inheritable bool) bool {
	sd, err := windows.GetSecurityInfo(windows.Handle(f.Fd()), windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil || sd == nil || !sd.IsValid() {
		return false
	}
	actual, defaulted, err := sd.Owner()
	if err != nil || defaulted || actual == nil || !actual.Equals(owner) {
		return false
	}
	control, _, err := sd.Control()
	if err != nil || (protected && control&windows.SE_DACL_PROTECTED == 0) {
		return false
	}
	acl, defaulted, err := sd.DACL()
	if err != nil || defaulted || acl == nil || acl.AceCount == 0 || acl.AceCount > 16 {
		return false
	}
	ownerAccess := false
	for i := uint32(0); i < uint32(acl.AceCount); i++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if windows.GetAce(acl, i, &ace) != nil || ace == nil || ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE || ace.Header.AceSize < 16 {
			return false
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if !sid.IsValid() || uint32(ace.Header.AceSize) < 8+windows.GetLengthSid(sid) {
			return false
		}
		isOwner := sid.Equals(owner)
		if !isOwner && !sid.IsWellKnown(windows.WinLocalSystemSid) {
			return false
		}
		if isOwner && ace.Header.AceFlags&windows.INHERIT_ONLY_ACE == 0 && (!inheritable || ace.Header.AceFlags&(windows.OBJECT_INHERIT_ACE|windows.CONTAINER_INHERIT_ACE) == windows.OBJECT_INHERIT_ACE|windows.CONTAINER_INHERIT_ACE) {
			ownerAccess = true
		}
	}
	return ownerAccess
}

// Create a distribution under the authenticated attempt directory using
// its exact held handle. Descriptor creation is independent of the host's
// token default owner; all created names are exclusive and read back before
// use. Only directories created by this materializer can be reopened.
type ownerTrustedWindowsMaterializer struct {
	attempt             *os.File
	owner               *windows.SID
	directorySD, fileSD *windows.SECURITY_DESCRIPTOR
	dirs                map[string]windows.ByHandleFileInformation
}

func newOwnerTrustedWindowsMaterializer(attempt *os.File, owner *windows.SID) (*ownerTrustedWindowsMaterializer, error) {
	if attempt == nil || owner == nil || !owner.IsValid() {
		return nil, errOwnerTrustedWindowsPackage
	}
	sid := owner.String()
	directorySD, err := windows.SecurityDescriptorFromString("O:" + sid + "D:P(A;OICI;FA;;;" + sid + ")(A;OICI;FA;;;SY)")
	if err != nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	fileSD, err := windows.SecurityDescriptorFromString("O:" + sid + "D:P(A;;FA;;;" + sid + ")(A;;FA;;;SY)")
	if err != nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	return &ownerTrustedWindowsMaterializer{attempt: attempt, owner: owner, directorySD: directorySD, fileSD: fileSD, dirs: map[string]windows.ByHandleFileInformation{}}, nil
}

func closeOwnerTrustedWindowsDirectoryChain(held []*os.File) error {
	var err error
	for i := len(held) - 1; i >= 0; i-- {
		err = errors.Join(err, held[i].Close())
	}
	if err != nil {
		return errOwnerTrustedWindowsPackage
	}
	return nil
}

func (m *ownerTrustedWindowsMaterializer) directoryChain(ctx context.Context, name string) ([]*os.File, error) {
	if m == nil || ctx == nil || ctx.Err() != nil || !validOwnerTrustedWindowsZIPName(name) {
		return nil, errOwnerTrustedWindowsPackage
	}
	var held []*os.File
	parent := m.attempt
	current := ""
	fail := func() ([]*os.File, error) {
		_ = closeOwnerTrustedWindowsDirectoryChain(held)
		return nil, errOwnerTrustedWindowsPackage
	}
	for _, part := range strings.Split(name, "/") {
		if ctx.Err() != nil {
			return fail()
		}
		current = path.Join(current, part)
		fullName := filepath.Join(parent.Name(), part)
		var sd *windows.SECURITY_DESCRIPTOR
		prior, known := m.dirs[current]
		if !known {
			sd = m.directorySD
		}
		child, err := ownerTrustedWindowsRelative(parent, part, fullName, true, sd)
		if err != nil {
			return fail()
		}
		held = append(held, child)
		info, ok := ownerTrustedWindowsFileInfo(child, true)
		if !ok || !ownerTrustedWindowsPrivateACL(child, m.owner, true) ||
			(known && (prior.VolumeSerialNumber != info.VolumeSerialNumber || prior.FileIndexHigh != info.FileIndexHigh || prior.FileIndexLow != info.FileIndexLow)) {
			return fail()
		}
		m.dirs[current] = info
		parent = child
	}
	return held, nil
}

// The caller holds the entire directory chain until copying and verifying
// the new file. A new name can never replace an existing object.
func (m *ownerTrustedWindowsMaterializer) createFile(parent *os.File, part string) (*os.File, error) {
	if m == nil || parent == nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	f, err := ownerTrustedWindowsRelative(parent, part, filepath.Join(parent.Name(), part), false, m.fileSD)
	if err != nil {
		return nil, errOwnerTrustedWindowsPackage
	}
	if !ownerTrustedWindowsPrivateACLMode(f, m.owner, true, false) {
		_ = f.Close()
		return nil, errOwnerTrustedWindowsPackage
	}
	return f, nil
}

func prepareOwnerTrustedWindowsPackage(ctx context.Context, archive, attempt string) (*ownerTrustedWindowsPreparedPackage, error) {
	return prepareOwnerTrustedWindowsPackageWithIdentity(ctx, archive, attempt, ownerTrustedWindowsRunnerArchiveBytes, ownerTrustedWindowsRunnerArchiveSHA256, ownerTrustedWindowsRunnerListenerSHA256)
}

func prepareOwnerTrustedWindowsPackageWithIdentity(ctx context.Context, archive, attempt string, size int64, digest, listenerDigest string) (result *ownerTrustedWindowsPreparedPackage, err error) {
	fail := func() (*ownerTrustedWindowsPreparedPackage, error) { return nil, errOwnerTrustedWindowsPackage }
	if ctx == nil || ctx.Err() != nil || size <= 0 || size > ownerTrustedWindowsZIPMaxBytes || !filepath.IsAbs(archive) || filepath.Clean(archive) != archive {
		return fail()
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) > 2*time.Minute {
		return fail()
	}
	user, e := windows.GetCurrentProcessToken().GetTokenUser()
	if e != nil || user == nil || user.User.Sid == nil {
		return fail()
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
		return fail()
	}
	attemptFile := p.held[len(p.held)-1]
	if !ownerTrustedWindowsPrivateACL(attemptFile, owner, true) {
		return fail()
	}
	archiveParents, e := ownerTrustedWindowsOpenChain(filepath.Dir(archive))
	if e != nil {
		return fail()
	}
	p.held = append(p.held, archiveParents...)
	if !validOwnerTrustedWindowsZIPName(filepath.Base(archive)) {
		return fail()
	}
	f, e := ownerTrustedWindowsOpenRelative(archiveParents[len(archiveParents)-1], filepath.Base(archive), archive, false)
	if e != nil {
		return fail()
	}
	defer f.Close()
	before, ok := ownerTrustedWindowsFileInfo(f, false)
	if !ok || (uint64(before.FileSizeHigh)<<32|uint64(before.FileSizeLow)) != uint64(size) {
		return fail()
	}
	raw, e := io.ReadAll(io.LimitReader(ownerTrustedWindowsZIPReader{ctx, f}, size+1))
	if e != nil || int64(len(raw)) != size {
		return fail()
	}
	id, e := inspectOwnerTrustedWindowsZIP(ctx, raw, size, digest)
	if e != nil || id.listenerDigest != listenerDigest {
		return fail()
	}
	// Only after complete immutable byte/digest/CRC census materialize
	// anything. A partial private attempt is left for owner disposition.
	p.root, e = os.OpenRoot(attempt)
	if e != nil {
		return fail()
	}
	heldInfo, e := attemptFile.Stat()
	if e != nil {
		return fail()
	}
	rootInfo, e := p.root.Stat(".")
	if e != nil || !os.SameFile(heldInfo, rootInfo) {
		return fail()
	}
	r, e := p.root.Open(".")
	if e != nil {
		return fail()
	}
	entries, readErr := r.ReadDir(1)
	closeErr := r.Close()
	if readErr != io.EOF || closeErr != nil || len(entries) != 0 {
		return fail()
	}
	materializer, e := newOwnerTrustedWindowsMaterializer(attemptFile, owner)
	if e != nil {
		return fail()
	}
	for _, name := range []string{"runner", "home", "temp"} {
		chain, e := materializer.directoryChain(ctx, name)
		if e != nil || closeOwnerTrustedWindowsDirectoryChain(chain) != nil {
			return fail()
		}
	}
	p.runnerDir = filepath.Join(attempt, "runner")
	p.home = filepath.Join(attempt, "home")
	p.temp = filepath.Join(attempt, "temp")
	z, e := zip.NewReader(bytes.NewReader(raw), size)
	if e != nil {
		return fail()
	}
	// Reuse previously validated names and immutable bytes. All creation
	// is handle-relative under the exact private attempt; no default-owner
	// ACL and no links or replacement. Hold the full parent chain until
	// the new file is copied and verified.
	for _, member := range z.File {
		if ctx.Err() != nil {
			return fail()
		}
		name := "runner/" + strings.TrimSuffix(member.Name, "/")
		dir := strings.HasSuffix(member.Name, "/")
		parent := path.Dir(name)
		if dir {
			parent = name
		}
		chain, e := materializer.directoryChain(ctx, parent)
		if e != nil {
			return fail()
		}
		if dir {
			if closeOwnerTrustedWindowsDirectoryChain(chain) != nil {
				return fail()
			}
			continue
		}
		in, e := member.Open()
		if e != nil {
			_ = closeOwnerTrustedWindowsDirectoryChain(chain)
			return fail()
		}
		out, e := materializer.createFile(chain[len(chain)-1], path.Base(name))
		if e != nil {
			_ = in.Close()
			_ = closeOwnerTrustedWindowsDirectoryChain(chain)
			return fail()
		}
		n, copyErr := io.Copy(out, io.LimitReader(ownerTrustedWindowsZIPReader{ctx, in}, int64(member.UncompressedSize64)+1))
		inErr := in.Close()
		_, ok := ownerTrustedWindowsFileInfo(out, false)
		private := ownerTrustedWindowsPrivateACLMode(out, owner, true, false)
		outErr := out.Close()
		chainErr := closeOwnerTrustedWindowsDirectoryChain(chain)
		if copyErr != nil || inErr != nil || outErr != nil || chainErr != nil || uint64(n) != member.UncompressedSize64 || !ok || !private {
			return fail()
		}
	}
	// Hold exact fixed direct listener, independently hash extracted bytes
	// and verify AMD64 executable rather than a DLL or other platform.
	for _, dir := range []string{p.runnerDir, p.home, p.temp, filepath.Join(p.runnerDir, "bin")} {
		chain, e := ownerTrustedWindowsOpenChain(dir)
		if e != nil {
			return fail()
		}
		p.held = append(p.held, chain...)
		if len(chain) == 0 || !ownerTrustedWindowsPrivateACL(chain[len(chain)-1], owner, true) {
			return fail()
		}
	}
	listener := filepath.Join(p.runnerDir, "bin", "Runner.Listener.exe")
	p.listener, e = ownerTrustedWindowsOpenRelative(p.held[len(p.held)-1], filepath.Base(listener), listener, false)
	if e != nil {
		return fail()
	}
	if !ownerTrustedWindowsPrivateACLMode(p.listener, owner, true, false) {
		return fail()
	}
	hash := sha256.New()
	n, e := io.Copy(hash, io.LimitReader(ownerTrustedWindowsZIPReader{ctx, p.listener}, ownerTrustedWindowsZIPMaxBytes+1))
	if e != nil || n <= 0 || n > ownerTrustedWindowsZIPMaxBytes || hex.EncodeToString(hash.Sum(nil)) != id.listenerDigest {
		return fail()
	}
	image, e := pe.NewFile(p.listener)
	if e != nil {
		return fail()
	}
	if image.Machine != pe.IMAGE_FILE_MACHINE_AMD64 || image.Characteristics&pe.IMAGE_FILE_EXECUTABLE_IMAGE == 0 || image.Characteristics&pe.IMAGE_FILE_DLL != 0 {
		_ = image.Close()
		return fail()
	}
	optional, ok := image.OptionalHeader.(*pe.OptionalHeader64)
	text := image.Section(".text")
	valid := ok && text != nil && optional.AddressOfEntryPoint >= text.VirtualAddress && uint64(optional.AddressOfEntryPoint) < uint64(text.VirtualAddress)+uint64(text.VirtualSize)
	if image.Close() != nil || !valid || ctx.Err() != nil {
		return fail()
	}
	p.listenerDigest = id.listenerDigest
	return p, nil
}
