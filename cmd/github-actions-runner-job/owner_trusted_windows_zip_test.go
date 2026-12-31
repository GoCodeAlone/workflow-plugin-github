package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"hash/crc32"
	"os"
	"strings"
	"testing"
)

type windowsArchiveFixtureMember struct {
	name, content string
	mode          os.FileMode
	flags         uint16
}

func windowsArchiveFixture(t *testing.T, members []windowsArchiveFixtureMember) []byte {
	t.Helper()
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	for _, m := range members {
		h := &zip.FileHeader{Name: m.name, Method: zip.Store, Flags: m.flags}
		h.SetMode(m.mode)
		f, err := w.CreateHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(m.content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestOwnerTrustedWindowsArchiveCensus(t *testing.T) {
	listener := windowsArchiveFixtureMember{name: "bin/Runner.Listener.exe", content: "synthetic listener bytes", mode: 0600}
	valid := []windowsArchiveFixtureMember{listener, {name: "bin/Runner.Worker.exe", content: "worker", mode: 0600}, {name: "externals/node24/bin/node.exe", content: "node", mode: 0600}}
	sum := sha256.Sum256([]byte(listener.content))
	cases := []struct {
		name    string
		members []windowsArchiveFixtureMember
		want    bool
	}{
		{"complete", valid, true},
		{"missing_listener", valid[1:], false},
		{"listener_case_alias", []windowsArchiveFixtureMember{{name: "bin/runner.listener.exe", content: "x", mode: 0600}}, false},
		{"empty_listener", []windowsArchiveFixtureMember{{name: listener.name, mode: 0600}}, false},
	}
	for _, name := range []string{"../escape", "/absolute", "C:/absolute", "bin\\escape", "bin/a:b", "bin/CON.txt", "bin/CON .txt", "bin/COM1 .dll", "bin/CONIN$ .x", "bin/aux", "bin/LPT9.dll", "bin/a.", "bin/a ", "bin/../a", "bin//a", "bin/a?b", ".runner", "_work/file", ".credentials_rsaparams", "BIN/Runner.Listener.exe", "bin/Runner.Listener.exe/child", "BIN/other", "bin", "bin/é"} {
		cases = append(cases, struct {
			name    string
			members []windowsArchiveFixtureMember
			want    bool
		}{name, append(append([]windowsArchiveFixtureMember{}, valid...), windowsArchiveFixtureMember{name: name, content: "x", mode: 0600}), false})
	}
	cases = append(cases, struct {
		name    string
		members []windowsArchiveFixtureMember
		want    bool
	}{"duplicate", append(append([]windowsArchiveFixtureMember{}, valid...), listener), false},
		struct {
			name    string
			members []windowsArchiveFixtureMember
			want    bool
		}{"symlink", append(append([]windowsArchiveFixtureMember{}, valid...), windowsArchiveFixtureMember{name: "link", content: "bin", mode: os.ModeSymlink | 0777}), false})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := windowsArchiveFixture(t, tc.members)
			h := sha256.Sum256(raw)
			got, err := inspectOwnerTrustedWindowsZIP(context.Background(), raw, int64(len(raw)), hex.EncodeToString(h[:]))
			if (err == nil) != tc.want {
				t.Fatalf("unexpected validation result: %v", err)
			}
			if tc.want && got.listenerDigest != hex.EncodeToString(sum[:]) {
				t.Fatal("listener digest mismatch")
			}
			if !tc.want && got.listenerDigest != "" {
				t.Fatal("partial identity")
			}
		})
	}
	t.Run("wrong_archive_hash", func(t *testing.T) {
		raw := windowsArchiveFixture(t, valid)
		if _, err := inspectOwnerTrustedWindowsZIP(context.Background(), raw, int64(len(raw)), strings.Repeat("0", 64)); err == nil {
			t.Fatal("wrong hash accepted")
		}
	})
	t.Run("canceled", func(t *testing.T) {
		raw := windowsArchiveFixture(t, valid)
		h := sha256.Sum256(raw)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := inspectOwnerTrustedWindowsZIP(ctx, raw, int64(len(raw)), hex.EncodeToString(h[:])); err == nil {
			t.Fatal("canceled read accepted")
		}
	})
	t.Run("raw_no_descriptor_crc", func(t *testing.T) {
		for _, good := range []bool{true, false} {
			var b bytes.Buffer
			w := zip.NewWriter(&b)
			data := []byte(listener.content)
			h := &zip.FileHeader{Name: listener.name, Method: zip.Store, CompressedSize64: uint64(len(data)), UncompressedSize64: uint64(len(data))}
			h.SetMode(0600)
			if good {
				h.CRC32 = crc32.ChecksumIEEE(data)
			}
			f, err := w.CreateRaw(h)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.Write(data); err != nil {
				t.Fatal(err)
			}
			if err = w.Close(); err != nil {
				t.Fatal(err)
			}
			raw := b.Bytes()
			sum := sha256.Sum256(raw)
			got, err := inspectOwnerTrustedWindowsZIP(context.Background(), raw, int64(len(raw)), hex.EncodeToString(sum[:]))
			if (err == nil) != good || (!good && got.listenerDigest != "") {
				t.Fatalf("CRC result: good=%v err=%v", good, err)
			}
		}
	})
	t.Run("corrupt_member_crc", func(t *testing.T) {
		raw := windowsArchiveFixture(t, valid)
		idx := bytes.Index(raw, []byte(listener.content))
		if idx < 0 {
			t.Fatal("fixture missing bytes")
		}
		raw[idx] ^= 1
		h := sha256.Sum256(raw)
		if _, err := inspectOwnerTrustedWindowsZIP(context.Background(), raw, int64(len(raw)), hex.EncodeToString(h[:])); err == nil {
			t.Fatal("bad member CRC accepted")
		}
	})
}
