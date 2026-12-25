// Validate the exact provider archive inventory before any extraction.
// This helper performs no filesystem writes and never executes a member.
package main

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
)

func verifyReleaseArchive(platform, archive string) error {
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
		// The same package layout, without the Linux-only runner job.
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

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: verify-release-archive linux|darwin archive")
		os.Exit(1)
	}
	if err := verifyReleaseArchive(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, "archive inventory:", err)
		os.Exit(1)
	}
	fmt.Println("archive inventory verified")
}
