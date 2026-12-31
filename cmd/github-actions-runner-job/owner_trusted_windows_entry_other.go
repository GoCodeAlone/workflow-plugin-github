//go:build !windows || !amd64

package main

import "context"

func runOwnerTrustedWindowsPackageEntry(_ context.Context, _ []string) error {
	return errAgentConfirmedRecord
}
