package main

import (
	"errors"
	"os"
	"strings"
)

func pilotOIDCModeFromEnvironment() (bool, string, error) {
	mode := os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_OIDC_MODE")
	digest := os.Getenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256")
	if mode == "" && digest == "" {
		return false, "", nil
	}
	if mode != "controlled-single-job" || len(digest) != 71 || !strings.HasPrefix(digest, "sha256:") {
		return false, "", errors.New("invalid pilot OIDC selection")
	}
	for _, c := range digest[7:] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false, "", errors.New("invalid pilot intent digest")
		}
	}
	return true, digest, nil
}
