package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func TestPilotOIDCModeSelection(t *testing.T) {
	for _, tc := range []struct {
		name, mode, digest string
		enabled, fail      bool
	}{
		{"default", "", "", false, false}, {"explicit", "controlled-single-job", "sha256:" + strings.Repeat("a", 64), true, false}, {"digest-only", "", "sha256:" + strings.Repeat("a", 64), false, true}, {"mode-only", "controlled-single-job", "", false, true}, {"unknown", "yes", "sha256:" + strings.Repeat("a", 64), false, true}, {"malformed", "controlled-single-job", "sha256:" + strings.Repeat("z", 64), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_OIDC_MODE", tc.mode)
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", tc.digest)
			on, _, err := pilotOIDCModeFromEnvironment()
			if (err != nil) != tc.fail || on != tc.enabled {
				t.Fatal("selection")
			}
		})
	}
}

// The real CLI entrypoint must reject pilot misconfiguration before constructing
// a service or opening a listener. All credential strings here are inert fixtures.
func TestPilotOIDCCLIRefusesBeforeListen(t *testing.T) {
	for _, tc := range []struct{ name, mode, digest, want string }{
		{"partial", "controlled-single-job", "", "pilot"},
		{"missing-tls", "controlled-single-job", "sha256:" + strings.Repeat("a", 64), "pilot requires TLS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GITHUB_RUNNER_PROVIDER_GITHUB_TOKEN", "synthetic-github")
			t.Setenv("GITHUB_RUNNER_PROVIDER_TOKEN", "synthetic-provider")
			t.Setenv("GITHUB_RUNNER_PROVIDER_REPOSITORIES", "owner/repo")
			t.Setenv("GITHUB_RUNNER_PROVIDER_ORGANIZATIONS", "owner")
			t.Setenv("GITHUB_RUNNER_PROVIDER_RUNNER_GROUPS", "pilot")
			t.Setenv("GITHUB_RUNNER_PROVIDER_STATE_DIR", t.TempDir())
			t.Setenv("GITHUB_RUNNER_PROVIDER_TLS_CERT_FILE", "")
			t.Setenv("GITHUB_RUNNER_PROVIDER_TLS_KEY_FILE", "")
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_OIDC_MODE", tc.mode)
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", tc.digest)
			err := run(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), []string{"127.0.0.1:0"})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unexpected rejection: %v", err)
			}
		})
	}
}
