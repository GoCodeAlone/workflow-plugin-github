package runnerapi

import (
	"errors"
	"strings"
	"testing"
)

func TestCompatibilityValidationExports(t *testing.T) {
	if err := ValidateApprovedDispatchIdentity(
		ApprovedDispatchContractV1, strings.Repeat("a", 40), "refs/heads/main",
	); err != nil {
		t.Fatal(err)
	}
	if err := ValidateApprovedDispatchIdentity(
		ApprovedDispatchContractV1, strings.Repeat("a", 40), "refs/heads/other",
	); err == nil {
		t.Fatal("wrong ref accepted")
	}
	if err := ValidateJITRunnerIdentity(
		"test.yml", "refs/heads/main", "invalid", "group", nil,
	); !errors.Is(err, ErrInvalidJITIdentity) {
		t.Fatal("legacy sentinel identity lost")
	}
	if err := ValidateStrictPilotRevision(
		"refs/heads/main", strings.Repeat("a", 40),
	); err != nil {
		t.Fatal(err)
	}
}
