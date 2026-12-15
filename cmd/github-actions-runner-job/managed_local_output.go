package main

import (
	"context"
	"io"
)

const managedLocalOutputContract = "github.runner-local-output.v1"

// Trusted package configuration only. This result means bounded local capture
// completed, never GitHub success. Its managed scope must require the server's
// owned-job verifier before leasing/creating a runner. No task can enable it.
func newManagedLocalOutput(c managedListenerConfig, stdout io.Writer) (agentConfirmedContinuation, error) {
	if c.LocalOutputContract != managedLocalOutputContract || stdout == nil {
		return nil, errManagedListener
	}
	// Local-output mode needs no post-launch reporting transport. Lifecycle
	// readiness/completion remain server observations; the local sink only
	// preserves cancellation checks while this process owns its child.
	if c.Report == nil {
		c.Report = func(ctx context.Context, _ managedListenerStatus) error { return ctx.Err() }
	}
	return newManagedListenerWithCapture(c, func(ctx context.Context, launch agentConfirmedLaunch) error {
		return captureManagedOutputs(ctx, c, launch, stdout)
	})
}
