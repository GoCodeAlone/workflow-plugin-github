//go:build !darwin || !arm64

package main

import (
	"context"
	"os"
)

func runOwnerTrustedDarwinPackageEntry(_ context.Context, _ []string, _, _ *os.File) error {
	return errAgentConfirmedRecord
}
