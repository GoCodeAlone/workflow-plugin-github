package runnerapi

// Preserve errors.Is identity across the legacy adapter and public API.
var ErrInvalidJITIdentity = errInvalidJITIdentity

func ValidateApprovedDispatchIdentity(contract, sha, ref string) error {
	return validateApprovedDispatchIdentity(contract, sha, ref)
}

func ValidateJITRunnerIdentity(
	workflow, ref, runnerName, runnerGroup string,
	labels []string,
) error {
	return validateJITRunnerIdentity(workflow, ref, runnerName, runnerGroup, labels)
}
