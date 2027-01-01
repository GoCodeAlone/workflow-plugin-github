// Validate the exact provider archive inventory before any extraction.
// This helper performs no filesystem writes and never executes a member.
package main

import (
	"fmt"
	"os"
	"runtime"

	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
)

func verifyReleaseArchive(platform, archive string) error {
	return verifyReleaseArchiveForSource(platform, archive, "")
}

func verifyReleaseArchiveForSource(platform, archive, source string) error {
	return runnerapi.VerifyProviderReleaseArchiveFile(platform, archive, source, runtime.Version())
}

func validNativeReleaseSource(source string) bool {
	return runnerapi.ValidNativeReleaseSource(source)
}

func validDarwinRunnerReleaseBinary(data []byte, source string) bool {
	return runnerapi.ValidDarwinRunnerReleaseBinary(data, source, runtime.Version())
}

func validWindowsRunnerReleaseBinary(data []byte, source string) bool {
	return runnerapi.ValidWindowsRunnerReleaseBinary(data, source, runtime.Version())
}

func main() {
	if len(os.Args) != 3 && len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: verify-release-archive linux|darwin archive | darwin-arm64|windows-amd64 archive source")
		os.Exit(1)
	}
	source := ""
	if len(os.Args) == 4 {
		if os.Args[1] != "darwin-arm64" && os.Args[1] != "windows-amd64" {
			os.Exit(1)
		}
		source = os.Args[3]
	}
	if err := verifyReleaseArchiveForSource(os.Args[1], os.Args[2], source); err != nil {
		fmt.Fprintln(os.Stderr, "archive inventory:", err)
		os.Exit(1)
	}
	fmt.Println("archive inventory verified")
}
