package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"path"
	"strings"
)

// The official actions/runner v2.338.2 Windows x64 archive, asset 678460143.
// The owning package launcher must establish signed package and workspace
// custody independently; these constants are not authorization.
const ownerTrustedWindowsRunnerVersion = "2.338.2"
const ownerTrustedWindowsRunnerArchiveBytes = 104210683
const ownerTrustedWindowsRunnerArchiveSHA256 = "a1f17aa987fc8158bc7521d284912267a0d01b7c2c4684b33c86783b5e8221cc"
const ownerTrustedWindowsZIPMaxBytes = 256 << 20
const ownerTrustedWindowsZIPMaxExpanded = 768 << 20
const ownerTrustedWindowsZIPMaxEntries = 20000

var errOwnerTrustedWindowsZIP = errors.New("owner-trusted Windows runner archive refused")

type ownerTrustedWindowsZIPIdentity struct {
	listenerDigest string
}

// The caller owns immutable raw bytes from a held archive descriptor. This
// stage does not unpack, execute, obtain JIT or confer native capability.
// The listener digest is derived from the exact checksum-bound distribution,
// not independently trusted from a task or a filename.
func inspectOwnerTrustedWindowsOfficialZIP(ctx context.Context, raw []byte) (ownerTrustedWindowsZIPIdentity, error) {
	return inspectOwnerTrustedWindowsZIP(ctx, raw, ownerTrustedWindowsRunnerArchiveBytes, ownerTrustedWindowsRunnerArchiveSHA256)
}

func inspectOwnerTrustedWindowsZIP(ctx context.Context, raw []byte, size int64, digest string) (ownerTrustedWindowsZIPIdentity, error) {
	var refused ownerTrustedWindowsZIPIdentity
	if ctx == nil || ctx.Err() != nil || size <= 0 || size > ownerTrustedWindowsZIPMaxBytes || int64(len(raw)) != size || !managedHex(digest, 64) {
		return refused, errOwnerTrustedWindowsZIP
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != digest || ctx.Err() != nil {
		return refused, errOwnerTrustedWindowsZIP
	}
	z, err := zip.NewReader(bytes.NewReader(raw), size)
	if err != nil || len(z.File) == 0 || len(z.File) > ownerTrustedWindowsZIPMaxEntries {
		return refused, errOwnerTrustedWindowsZIP
	}
	seen := map[string]bool{}
	files := map[string]bool{}
	dirs := map[string]string{}
	var total uint64
	var listenerDigest string
	for _, member := range z.File {
		if ctx.Err() != nil {
			return refused, errOwnerTrustedWindowsZIP
		}
		dir := strings.HasSuffix(member.Name, "/")
		name := strings.TrimSuffix(member.Name, "/")
		// Reject encrypted, strong-encrypted, patched-data and unsupported
		// flags; ordinary deflate options, UTF-8 and data descriptors only.
		if !validOwnerTrustedWindowsZIPName(name) || member.Flags & ^uint16(0x080e) != 0 ||
			(member.Method != zip.Store && member.Method != zip.Deflate) ||
			member.ExternalAttrs&0x400 != 0 ||
			(dir && (!member.Mode().IsDir() || member.UncompressedSize64 != 0)) ||
			(!dir && !member.Mode().IsRegular()) ||
			member.UncompressedSize64 > ownerTrustedWindowsZIPMaxBytes {
			return refused, errOwnerTrustedWindowsZIP
		}
		key := strings.ToLower(name)
		if seen[key] {
			return refused, errOwnerTrustedWindowsZIP
		}
		seen[key] = true
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			k := strings.ToLower(parent)
			if files[k] || (dirs[k] != "" && dirs[k] != parent) {
				return refused, errOwnerTrustedWindowsZIP
			}
			dirs[k] = parent
		}
		if dir {
			if files[key] || (dirs[key] != "" && dirs[key] != name) {
				return refused, errOwnerTrustedWindowsZIP
			}
			dirs[key] = name
		} else {
			if dirs[key] != "" || member.UncompressedSize64 > ownerTrustedWindowsZIPMaxExpanded-total {
				return refused, errOwnerTrustedWindowsZIP
			}
			files[key] = true
			total += member.UncompressedSize64
		}
		r, err := member.Open()
		if err != nil {
			return refused, errOwnerTrustedWindowsZIP
		}
		h := sha256.New()
		crc := crc32.NewIEEE()
		// Read through EOF to validate CRC, including directory entries;
		// cap the actual expanded stream rather than trusting its header.
		n, readErr := io.Copy(io.MultiWriter(h, crc), io.LimitReader(ownerTrustedWindowsZIPReader{ctx, r}, int64(member.UncompressedSize64)+1))
		closeErr := r.Close()
		if readErr != nil || closeErr != nil || uint64(n) != member.UncompressedSize64 || crc.Sum32() != member.CRC32 || ctx.Err() != nil {
			return refused, errOwnerTrustedWindowsZIP
		}
		if name == "bin/Runner.Listener.exe" {
			if dir || n == 0 {
				return refused, errOwnerTrustedWindowsZIP
			}
			listenerDigest = hex.EncodeToString(h.Sum(nil))
		}
	}
	if listenerDigest == "" || ctx.Err() != nil {
		return refused, errOwnerTrustedWindowsZIP
	}
	return ownerTrustedWindowsZIPIdentity{listenerDigest: listenerDigest}, nil
}

type ownerTrustedWindowsZIPReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ownerTrustedWindowsZIPReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func validOwnerTrustedWindowsZIPName(name string) bool {
	if name == "" || len(name) > 1024 || path.Clean(name) != name || strings.HasPrefix(name, "/") || strings.ContainsAny(name, "\\:<>\"|?*") {
		return false
	}
	for _, c := range name {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	for _, part := range strings.Split(name, "/") {
		if part == "" || part == "." || part == ".." || strings.TrimSpace(part) != part || strings.HasSuffix(part, ".") {
			return false
		}
		base := strings.ToUpper(strings.TrimRight(strings.SplitN(part, ".", 2)[0], " "))
		switch base {
		case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
			return false
		}
		if len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) && base[3] >= '0' && base[3] <= '9' {
			return false
		}
	}
	switch strings.ToLower(strings.SplitN(name, "/", 2)[0]) {
	case ".env", ".path", ".runner", ".credentials", ".credentials_rsaparams", ".service", "_work", "_diag":
		return false
	}
	return true
}
