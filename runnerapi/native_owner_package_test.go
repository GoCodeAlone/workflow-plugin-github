package runnerapi

import (
	"errors"
	"testing"
)

func TestOwnerTrustedNativePackageDeclaration(t *testing.T) {
	got, err := OwnerTrustedNativePackageForPlatform("darwin", "arm64")
	if err != nil {
		t.Fatal(err)
	}
	if got.OS != "darwin" || got.Arch != "arm64" ||
		got.PluginID != "workflow-plugin-github" || got.ProviderID != "github-runner" || got.ContractID != OwnerTrustedDarwinQueuedWorkflowContractID ||
		got.OperationID != "ephemeral_runner_job" ||
		got.ComponentRef != "provider://workflow-plugin-github/owner-trusted-darwin-runner-job" ||
		got.ReleaseAsset != "workflow-plugin-github-darwin-arm64.tar.gz" ||
		got.ExecutableMember != "github-actions-runner-job" ||
		got.EntryRole != "--owner-trusted-darwin-package-v1" ||
		got.OutputContract != "github.runner-native-owner-output.v1" {
		t.Fatal("native declaration changed or selected another provider")
	}
	want := NativeRunnerArchiveIdentity{
		Version: "2.338.2", AssetName: "actions-runner-osx-arm64-2.338.2.tar.gz",
		AssetID: 678461029, SizeBytes: 128748638,
		SHA256: "25a065af409ffa317ab4d5a3b614dd15fc9c40f2172bc1b35a1b1258e919a388",
	}
	if got.RunnerPrerequisite != want {
		t.Fatal("provider release member and separately pinned prerequisite diverged")
	}
	got.RunnerPrerequisite.SizeBytes = 1
	again, err := OwnerTrustedNativePackageForPlatform("darwin", "arm64")
	if err != nil || again.RunnerPrerequisite != want {
		t.Fatal("caller mutated the fixed package declaration")
	}
	for _, platform := range [][2]string{{"windows", "arm64"}, {"darwin", "amd64"}, {"linux", "amd64"}, {"darwin", "aarch64"}, {"macOS", "arm64"}, {"", ""}} {
		if denied, err := OwnerTrustedNativePackageForPlatform(platform[0], platform[1]); !errors.Is(err, ErrOwnerTrustedNativePackageUnavailable) || denied != (OwnerTrustedNativePackageDescriptor{}) {
			t.Fatalf("unsupported native package declaration: %v", platform)
		}
	}
}

func TestOwnerTrustedWindowsNativePackageDeclaration(t *testing.T) {
	got, err := OwnerTrustedNativePackageForPlatform("windows", "amd64")
	if err != nil {
		t.Fatal(err)
	}
	if got.OS != "windows" || got.Arch != "amd64" ||
		got.PluginID != "workflow-plugin-github" || got.ProviderID != "github-runner" || got.ContractID != OwnerTrustedWindowsQueuedWorkflowContractID ||
		got.OperationID != "ephemeral_runner_job" ||
		got.ComponentRef != "provider://workflow-plugin-github/owner-trusted-windows-runner-job" ||
		got.ReleaseAsset != "workflow-plugin-github-windows-amd64.tar.gz" ||
		got.ExecutableMember != "github-actions-runner-job.exe" ||
		got.EntryRole != "--owner-trusted-windows-package-v1" ||
		got.OutputContract != "github.runner-native-owner-output.v1" {
		t.Fatal("Windows native declaration changed or selected another provider")
	}
	want := NativeRunnerArchiveIdentity{
		Version: "2.338.2", AssetName: "actions-runner-win-x64-2.338.2.zip",
		AssetID: 678460143, SizeBytes: 104210683,
		SHA256: "a1f17aa987fc8158bc7521d284912267a0d01b7c2c4684b33c86783b5e8221cc",
	}
	if got.RunnerPrerequisite != want {
		t.Fatal("Windows provider release and prerequisite differ")
	}
}
