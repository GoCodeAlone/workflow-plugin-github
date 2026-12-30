//go:build darwin && arm64

package main

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Exact upstream actions/runner v2.338.2 osx-arm64 archive, release asset
// 678461029. The separately signed provider package launcher owns this
// archive and the provider executable; this code never downloads or treats
// a task-supplied digest as a signature.
const ownerTrustedDarwinRunnerVersion = "2.338.2"
const ownerTrustedDarwinRunnerArchiveBytes = 128748638
const ownerTrustedDarwinRunnerArchiveSHA256 = "25a065af409ffa317ab4d5a3b614dd15fc9c40f2172bc1b35a1b1258e919a388"
const maxOwnerTrustedRunnerArchive = 256 << 20
const maxOwnerTrustedRunnerUnpacked = 768 << 20
const maxOwnerTrustedRunnerEntries = 20000

var errOwnerTrustedDarwinPackage = errors.New("owner-trusted native runner package refused")

// Only fixed internal stages are supplied here. Never expose member names,
// archive paths, raw metadata, or underlying filesystem errors.
func ownerTrustedDarwinPackageStage(stage string) error {
	return fmt.Errorf("%w: %s", errOwnerTrustedDarwinPackage, stage)
}

type ownerTrustedDarwinArchiveIdentity struct {
	os, arch, version, hash string
	size                    int64
}

func ownerTrustedDarwinOfficialArchive() ownerTrustedDarwinArchiveIdentity {
	return ownerTrustedDarwinArchiveIdentity{
		os: "darwin", arch: "arm64", version: ownerTrustedDarwinRunnerVersion,
		hash: ownerTrustedDarwinRunnerArchiveSHA256, size: ownerTrustedDarwinRunnerArchiveBytes,
	}
}

// The owning signed-package loader passes the exact independently verified
// component identity, archive location and fresh private attempt directory.
// They are never workload configuration or additional execution authority.
// No installation, network, registration or runner process occurs here.
func prepareOwnerTrustedDarwinPackage(ctx context.Context, archive, attempt, trustedPath, componentRef, componentDigest string) (ownerTrustedDarwinListenerConfig, error) {
	return prepareOwnerTrustedDarwinPackageWithIdentity(ctx, archive, attempt, trustedPath, componentRef, componentDigest, ownerTrustedDarwinOfficialArchive())
}

// The identity parameter is private so the inert extraction tests can use
// small synthetic archives. Only the official compiled identity is used by
// the production entry above.
func prepareOwnerTrustedDarwinPackageWithIdentity(ctx context.Context, archive, attempt, trustedPath, componentRef, componentDigest string, identity ownerTrustedDarwinArchiveIdentity) (ownerTrustedDarwinListenerConfig, error) {
	fail := func(stage string) (ownerTrustedDarwinListenerConfig, error) {
		return ownerTrustedDarwinListenerConfig{}, ownerTrustedDarwinPackageStage(stage)
	}
	if ctx == nil || ctx.Err() != nil {
		return fail("context")
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) > 2*time.Minute {
		return fail("deadline")
	}
	if identity.os != "darwin" || identity.arch != "arm64" || identity.version != ownerTrustedDarwinRunnerVersion ||
		identity.size <= 0 || identity.size > maxOwnerTrustedRunnerArchive || !managedHex(identity.hash, 64) ||
		!strings.HasPrefix(componentRef, "provider://workflow-plugin-github/") || len(componentRef) <= len("provider://workflow-plugin-github/") ||
		!strings.HasPrefix(componentDigest, "sha256:") || !managedHex(strings.TrimPrefix(componentDigest, "sha256:"), 64) ||
		!ownerTrustedDarwinDirectory(attempt) || trustedPath == "" {
		return fail("owner_profile")
	}
	for _, p := range filepath.SplitList(trustedPath) {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fail("trusted_path")
		}
	}
	initialRoot, err := os.Lstat(attempt)
	if err != nil {
		return fail("root_lookup")
	}
	f, stat, err := openOwnerTrustedDarwinArchive(ctx, archive, identity)
	if err != nil {
		return fail("archive_open_identity")
	}
	defer f.Close()
	// Complete read-only validation before creating even the first attempt
	// directory. Reuse exactly the same held archive descriptor for extraction.
	officialLinks := identity == ownerTrustedDarwinOfficialArchive()
	if err := scanOwnerTrustedDarwinArchive(ctx, f, nil, officialLinks); err != nil {
		return ownerTrustedDarwinListenerConfig{}, err
	}
	if !sameOwnerTrustedDarwinArchive(ctx, f, archive, stat, identity) {
		return fail("archive_readback")
	}
	root, err := os.OpenRoot(attempt)
	if err != nil {
		return fail("root_open")
	}
	defer root.Close()
	heldRoot, err := root.Stat(".")
	if err != nil || !os.SameFile(initialRoot, heldRoot) {
		return fail("root_identity")
	}
	rootDir, err := root.Open(".")
	if err != nil {
		return fail("root_read")
	}
	entries, readErr := rootDir.ReadDir(1)
	closeRootErr := rootDir.Close()
	if readErr != io.EOF || closeRootErr != nil || len(entries) != 0 {
		return fail("root_not_empty")
	}
	for _, name := range []string{"runner", "home", "temp"} {
		if ctx.Err() != nil || root.Mkdir(name, 0700) != nil {
			return fail("root_create")
		}
	}
	runnerDir := filepath.Join(attempt, "runner")
	runnerRoot, err := root.OpenRoot("runner")
	if err != nil {
		return fail("runner_root")
	}
	defer runnerRoot.Close()
	// Partial private materialization remains in the exact owner's
	// quarantine. Never delete or retry an uncertain workspace here.
	if err := scanOwnerTrustedDarwinArchive(ctx, f, runnerRoot, officialLinks); err != nil {
		return ownerTrustedDarwinListenerConfig{}, err
	}
	if !sameOwnerTrustedDarwinArchive(ctx, f, archive, stat, identity) {
		return fail("materialized_archive_readback")
	}
	listener := filepath.Join(runnerDir, "bin", "Runner.Listener")
	listenerFile, err := runnerRoot.Open("bin/Runner.Listener")
	if err != nil {
		return fail("listener_open")
	}
	h := sha256.New()
	n, hashErr := io.Copy(h, io.LimitReader(ownerTrustedDarwinContextReader{ctx: ctx, r: listenerFile}, 256<<20+1))
	closeErr := listenerFile.Close()
	listenerDigest := hex.EncodeToString(h.Sum(nil))
	if hashErr != nil || closeErr != nil || n <= 0 || n > 256<<20 || !ownerTrustedDarwinExecutable(listener, listenerDigest) {
		return fail("listener_identity")
	}
	currentRoot, err := os.Lstat(attempt)
	if ctx.Err() != nil || err != nil || !os.SameFile(heldRoot, currentRoot) || !ownerTrustedDarwinDirectory(attempt) {
		return fail("root_final_identity")
	}
	return ownerTrustedDarwinListenerConfig{
		RunnerDir: runnerDir, Home: filepath.Join(attempt, "home"), Temp: filepath.Join(attempt, "temp"), TrustedPath: trustedPath,
		ListenerDigest: listenerDigest, ComponentRef: componentRef, ComponentDigest: componentDigest,
	}, nil
}

func openOwnerTrustedDarwinArchive(ctx context.Context, name string, identity ownerTrustedDarwinArchiveIdentity) (*os.File, unix.Stat_t, error) {
	var st unix.Stat_t
	if !filepath.IsAbs(name) || filepath.Clean(name) != name {
		return nil, st, errOwnerTrustedDarwinPackage
	}
	if actual, err := filepath.EvalSymlinks(name); err != nil || actual != name {
		return nil, st, errOwnerTrustedDarwinPackage
	}
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, st, errOwnerTrustedDarwinPackage
	}
	f := os.NewFile(uintptr(fd), name)
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Uid != uint32(os.Geteuid()) ||
		st.Mode&0022 != 0 || st.Size != identity.size || !sameOwnerTrustedDarwinArchive(ctx, f, name, st, identity) {
		_ = f.Close()
		return nil, st, errOwnerTrustedDarwinPackage
	}
	return f, st, nil
}

func sameOwnerTrustedDarwinArchive(ctx context.Context, f *os.File, name string, expected unix.Stat_t, identity ownerTrustedDarwinArchiveIdentity) bool {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(ownerTrustedDarwinContextReader{ctx: ctx, r: f}, identity.size+1))
	var current, named unix.Stat_t
	same := func(a, b unix.Stat_t) bool {
		return a.Dev == b.Dev && a.Ino == b.Ino && a.Size == b.Size && a.Mode == b.Mode &&
			a.Uid == b.Uid && a.Nlink == b.Nlink && a.Mtim == b.Mtim && a.Ctim == b.Ctim
	}
	return ctx.Err() == nil && err == nil && n == identity.size && hex.EncodeToString(h.Sum(nil)) == identity.hash &&
		unix.Fstat(int(f.Fd()), &current) == nil && unix.Lstat(name, &named) == nil && same(expected, current) && same(current, named)
}

type ownerTrustedDarwinArchiveLink struct {
	name, target string
	targetBytes  int64
}

// The exact checksum-pinned upstream v2.338.2 osx-arm64 asset has these six
// Node tool links, each to a direct regular executable member. No link chain,
// directory link, hardlink, generic relative link, or alternate target is
// supported. This exception is only enabled for the exact official identity.
func ownerTrustedDarwinOfficialLinks() []ownerTrustedDarwinArchiveLink {
	var links []ownerTrustedDarwinArchiveLink
	for _, node := range []string{"node20", "node24"} {
		prefix := "externals/" + node + "/bin/"
		links = append(links,
			ownerTrustedDarwinArchiveLink{prefix + "corepack", "../lib/node_modules/corepack/dist/corepack.js", 174},
			ownerTrustedDarwinArchiveLink{prefix + "npx", "../lib/node_modules/npm/bin/npx-cli.js", 2921},
			ownerTrustedDarwinArchiveLink{prefix + "npm", "../lib/node_modules/npm/bin/npm-cli.js", 54},
		)
	}
	return links
}

// Use the existing release archive verifier's regular-file, timestamp-only
// metadata and zero-padding discipline. Reject case-fold aliases and
// parent/file collisions; only the complete exact official link set is
// admitted after the entire census, never during regular-file materialization.
func scanOwnerTrustedDarwinArchive(ctx context.Context, f *os.File, root *os.Root, officialLinks bool) error {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return ownerTrustedDarwinPackageStage("archive_seek")
	}
	br := bufio.NewReader(ownerTrustedDarwinContextReader{ctx: ctx, r: f})
	gz, err := gzip.NewReader(br)
	if err != nil {
		return ownerTrustedDarwinPackageStage("gzip_header")
	}
	defer gz.Close()
	gz.Multistream(false)
	tr := tar.NewReader(gz)
	seen := map[string]string{}
	dirs := map[string]string{}
	files := map[string]bool{}
	regularExecutables := map[string]int64{}
	links := map[string]string{}
	expectedLinks := ownerTrustedDarwinOfficialLinks()
	var total int64
	count := 0
	rootSeen, listenerSeen := false, false
	for {
		if ctx.Err() != nil {
			return ownerTrustedDarwinPackageStage("scan_context")
		}
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		count++
		if err != nil {
			return ownerTrustedDarwinPackageStage("tar_header")
		}
		if count > maxOwnerTrustedRunnerEntries || h.Size < 0 || h.Size > 256<<20 {
			return ownerTrustedDarwinPackageStage("member_limit")
		}
		if h.Mode&07000 != 0 {
			return ownerTrustedDarwinPackageStage("member_special_mode")
		}
		isLink := h.Typeflag == tar.TypeSymlink
		if (!isLink && h.Linkname != "") || (isLink && (!officialLinks || h.Linkname == "" || h.Size != 0)) {
			return ownerTrustedDarwinPackageStage("member_link")
		}
		isDir := h.Typeflag == tar.TypeDir
		if !isDir && !isLink && h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA {
			return ownerTrustedDarwinPackageStage("member_type")
		}
		for key := range h.PAXRecords {
			switch key {
			case "mtime", "atime", "ctime":
			default:
				return ownerTrustedDarwinPackageStage("member_pax")
			}
		}
		if isDir && (h.Name == "." || h.Name == "./") {
			if rootSeen || h.Size != 0 {
				return ownerTrustedDarwinPackageStage("root_entry")
			}
			rootSeen = true
			continue
		}
		name := strings.TrimPrefix(h.Name, "./")
		if isDir {
			name = strings.TrimSuffix(name, "/")
		}
		if !validOwnerTrustedDarwinMember(name) || (isDir && h.Size != 0) {
			return ownerTrustedDarwinPackageStage("member_name")
		}
		key := strings.ToLower(name)
		if _, duplicate := seen[key]; duplicate {
			return ownerTrustedDarwinPackageStage("member_duplicate")
		}
		seen[key] = name
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			parentKey := strings.ToLower(parent)
			if files[parentKey] || (dirs[parentKey] != "" && dirs[parentKey] != parent) {
				return ownerTrustedDarwinPackageStage("parent_collision")
			}
			dirs[parentKey] = parent
		}
		if isDir {
			if files[key] || (dirs[key] != "" && dirs[key] != name) {
				return ownerTrustedDarwinPackageStage("directory_collision")
			}
			dirs[key] = name
			if root != nil && root.MkdirAll(name, 0700) != nil {
				return ownerTrustedDarwinPackageStage("directory_create")
			}
			continue
		}
		if dirs[key] != "" || total > maxOwnerTrustedRunnerUnpacked-h.Size {
			return ownerTrustedDarwinPackageStage("file_collision_or_total_limit")
		}
		files[key] = true
		if isLink {
			matched := false
			for _, expected := range expectedLinks {
				if name == expected.name && h.Linkname == expected.target {
					matched = true
					break
				}
			}
			if !matched {
				return ownerTrustedDarwinPackageStage("member_link")
			}
			links[name] = h.Linkname
			continue
		}
		total += h.Size
		if h.Mode&0111 != 0 {
			regularExecutables[name] = h.Size
		}
		if name == "bin/Runner.Listener" {
			if h.Size == 0 || h.Mode&0111 == 0 {
				return ownerTrustedDarwinPackageStage("listener_header")
			}
			listenerSeen = true
		}
		if root == nil {
			// Force the read-only validation to consume each member's actual
			// data, not merely seek past an advertised size.
			if _, err := io.CopyN(io.Discard, ownerTrustedDarwinContextReader{ctx: ctx, r: tr}, h.Size); err != nil {
				return ownerTrustedDarwinPackageStage("member_read")
			}
			continue
		}
		if parent := path.Dir(name); parent != "." && root.MkdirAll(parent, 0700) != nil {
			return ownerTrustedDarwinPackageStage("parent_create")
		}
		mode := os.FileMode(0600)
		if h.Mode&0111 != 0 {
			mode |= 0100
		}
		out, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		if err != nil {
			return ownerTrustedDarwinPackageStage("member_create")
		}
		_, copyErr := io.CopyN(out, ownerTrustedDarwinContextReader{ctx: ctx, r: tr}, h.Size)
		closeErr := out.Close()
		if copyErr != nil || closeErr != nil {
			return ownerTrustedDarwinPackageStage("member_write")
		}
	}
	if !listenerSeen {
		return ownerTrustedDarwinPackageStage("listener_missing")
	}
	if officialLinks {
		if len(links) != len(expectedLinks) {
			return ownerTrustedDarwinPackageStage("official_link_inventory")
		}
		for _, expected := range expectedLinks {
			target := path.Join(path.Dir(expected.name), expected.target)
			if links[expected.name] != expected.target || !validOwnerTrustedDarwinMember(target) ||
				regularExecutables[target] != expected.targetBytes {
				return ownerTrustedDarwinPackageStage("official_link_target")
			}
		}
	}
	// Finish the gzip checksum and refuse nonzero or excessive tar padding,
	// concatenated gzip streams and bytes outside the sole gzip stream.
	var pad [4096]byte
	padded := 0
	for {
		n, err := gz.Read(pad[:])
		padded += n
		if padded > 1<<20 {
			return ownerTrustedDarwinPackageStage("padding_limit")
		}
		for _, b := range pad[:n] {
			if b != 0 {
				return ownerTrustedDarwinPackageStage("padding_nonzero")
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return ownerTrustedDarwinPackageStage("gzip_trailer")
		}
	}
	if _, err := br.ReadByte(); err != io.EOF {
		return ownerTrustedDarwinPackageStage("archive_trailing")
	}
	if ctx.Err() != nil {
		return ownerTrustedDarwinPackageStage("scan_context")
	}
	if officialLinks && root != nil {
		// All nonlinks have been exclusively materialized; the complete
		// archive/member graph and gzip trailer have been validated. The
		// exact fixed symlinks are created last, never followed for writes.
		for _, expected := range expectedLinks {
			if ctx.Err() != nil || !materializeOwnerTrustedDarwinOfficialLink(root, expected) {
				return ownerTrustedDarwinPackageStage("official_link_materialize")
			}
		}
	}
	return nil
}

func ownerTrustedDarwinNoLinkParents(root *os.Root, name string) bool {
	parent := path.Dir(name)
	if parent == "." {
		return true
	}
	current := ""
	for _, part := range strings.Split(parent, "/") {
		current = path.Join(current, part)
		info, err := root.Lstat(current)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return false
		}
	}
	return true
}

func materializeOwnerTrustedDarwinOfficialLink(root *os.Root, expected ownerTrustedDarwinArchiveLink) bool {
	target := path.Join(path.Dir(expected.name), expected.target)
	if !validOwnerTrustedDarwinMember(target) || !ownerTrustedDarwinNoLinkParents(root, expected.name) ||
		!ownerTrustedDarwinNoLinkParents(root, target) {
		return false
	}
	targetInfo, err := root.Lstat(target)
	if err != nil || !targetInfo.Mode().IsRegular() || targetInfo.Mode().Perm() != 0700 || targetInfo.Size() != expected.targetBytes {
		return false
	}
	if root.Symlink(expected.target, expected.name) != nil {
		return false
	}
	linkInfo, linkErr := root.Lstat(expected.name)
	linkText, readErr := root.Readlink(expected.name)
	resolved, resolveErr := root.Stat(expected.name)
	currentTarget, targetErr := root.Lstat(target)
	return linkErr == nil && linkInfo.Mode()&os.ModeSymlink != 0 && readErr == nil && linkText == expected.target &&
		resolveErr == nil && targetErr == nil && currentTarget.Mode().IsRegular() &&
		os.SameFile(targetInfo, currentTarget) && os.SameFile(targetInfo, resolved)
}

func validOwnerTrustedDarwinMember(name string) bool {
	if name == "" || len(name) > 1024 || path.Clean(name) != name || name == "." || name == ".." || strings.HasPrefix(name, "../") || strings.HasPrefix(name, "/") || strings.ContainsAny(name, "\\:") {
		return false
	}
	for _, c := range name {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	for _, part := range strings.Split(name, "/") {
		if part == "" || part == "." || part == ".." || strings.TrimSpace(part) != part {
			return false
		}
	}
	switch strings.ToLower(strings.Split(name, "/")[0]) {
	case ".env", ".path", ".runner", ".credentials", ".credentials_rsaparams", ".service", "_work", "_diag":
		// A pristine distribution must not provide prior registration,
		// ambient environment or work history.
		return false
	}
	return true
}

type ownerTrustedDarwinContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ownerTrustedDarwinContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// prepareOwnerTrustedDarwinPackageListener is the actual private native
// component setup seam. The cooperating owner first verifies the signed
// component and binds the fresh attempt workspace, then prepares the
// distribution before JIT issuance. The returned one-use listener alone
// consumes the later exact private handoff. On any setup error retain the
// exact attempt workspace for owner disposition, never retry or delete here.
func prepareOwnerTrustedDarwinPackageListener(ctx context.Context, archive, attempt, trustedPath, componentRef, componentDigest string) (*ownerTrustedDarwinListener, error) {
	config, err := prepareOwnerTrustedDarwinPackage(ctx, archive, attempt, trustedPath, componentRef, componentDigest)
	if err != nil {
		return nil, err
	}
	return newOwnerTrustedDarwinListener(config), nil
}
