package runnerapi

import "errors"

// OwnerTrustedNativePackageDescriptor describes an expected provider release
// member and a separately pinned upstream prerequisite. It is not a
// signature, a verification receipt, an executable path, an admission grant,
// or an owner scope. OperationID names the static contract operation, not
// a per-attempt identity. The trusted loader must verify the signed provider
// archive and hold the exact executable; the provider-owned native verifier
// independently holds and verifies the prerequisite before execution.
type OwnerTrustedNativePackageDescriptor struct {
	OS, Arch           string
	PluginID           string
	ProviderID         string
	ContractID         string
	OperationID        string
	ComponentRef       string
	ReleaseAsset       string
	ExecutableMember   string
	EntryRole          string
	OutputContract     string
	RunnerPrerequisite NativeRunnerArchiveIdentity
}

// NativeRunnerArchiveIdentity is an upstream asset pin, distinct from a
// signed provider artifact. Neither its digest nor this declaration proves
// an upstream archive is present or verified.
type NativeRunnerArchiveIdentity struct {
	Version   string
	AssetName string
	AssetID   int64
	SizeBytes int64
	SHA256    string
}

var ErrOwnerTrustedNativePackageUnavailable = errors.New("owner-trusted native provider package unavailable")

// OwnerTrustedNativePackageForPlatform selects only a native entry actually
// implemented by the provider release. Exact platform tuples, not task labels,
// environment names or an OCI fallback, select this declaration. The caller
// still needs independent signed release and actual native-runtime evidence.
func OwnerTrustedNativePackageForPlatform(osName, arch string) (OwnerTrustedNativePackageDescriptor, error) {
	if osName == "windows" && arch == "amd64" {
		return OwnerTrustedNativePackageDescriptor{
			OS: "windows", Arch: "amd64",
			PluginID:         "workflow-plugin-github",
			ProviderID:       "github-runner",
			ContractID:       OwnerTrustedWindowsQueuedWorkflowContractID,
			OperationID:      "ephemeral_runner_job",
			ComponentRef:     "provider://workflow-plugin-github/owner-trusted-windows-runner-job",
			ReleaseAsset:     "workflow-plugin-github-windows-amd64.tar.gz",
			ExecutableMember: "github-actions-runner-job.exe",
			EntryRole:        "--owner-trusted-windows-package-v1",
			OutputContract:   "github.runner-native-owner-output.v1",
			RunnerPrerequisite: NativeRunnerArchiveIdentity{
				Version:   "2.338.2",
				AssetName: "actions-runner-win-x64-2.338.2.zip",
				AssetID:   678460143,
				SizeBytes: 104210683,
				SHA256:    "a1f17aa987fc8158bc7521d284912267a0d01b7c2c4684b33c86783b5e8221cc",
			},
		}, nil
	}
	if osName != "darwin" || arch != "arm64" {
		return OwnerTrustedNativePackageDescriptor{}, ErrOwnerTrustedNativePackageUnavailable
	}
	return OwnerTrustedNativePackageDescriptor{
		OS: "darwin", Arch: "arm64",
		PluginID:         "workflow-plugin-github",
		ProviderID:       "github-runner",
		ContractID:       OwnerTrustedDarwinQueuedWorkflowContractID,
		OperationID:      "ephemeral_runner_job",
		ComponentRef:     "provider://workflow-plugin-github/owner-trusted-darwin-runner-job",
		ReleaseAsset:     "workflow-plugin-github-darwin-arm64.tar.gz",
		ExecutableMember: "github-actions-runner-job",
		EntryRole:        "--owner-trusted-darwin-package-v1",
		OutputContract:   "github.runner-native-owner-output.v1",
		RunnerPrerequisite: NativeRunnerArchiveIdentity{
			Version:   "2.338.2",
			AssetName: "actions-runner-osx-arm64-2.338.2.tar.gz",
			AssetID:   678461029,
			SizeBytes: 128748638,
			SHA256:    "25a065af409ffa317ab4d5a3b614dd15fc9c40f2172bc1b35a1b1258e919a388",
		},
	}, nil
}
