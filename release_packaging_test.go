package githubplugin_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"debug/buildinfo"
	"encoding/json"
	"fmt"
	goversion "go/version"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal/retainedprovider"
	engineplugin "github.com/GoCodeAlone/workflow/plugin"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"gopkg.in/yaml.v3"
)

func TestGitHubCLIReleaseArchiveMatrix(t *testing.T) {
	testGitHubCLIReleaseArchives(t, false)
}

// TestGitHubCLIReleaseArchiveLinuxAMD64 qualifies only the pilot archive pair.
// It preserves the full matrix test and does not qualify fleet platforms.
func TestGitHubCLIReleaseArchiveLinuxAMD64(t *testing.T) {
	testGitHubCLIReleaseArchives(t, true)
}

func testGitHubCLIReleaseArchives(t *testing.T, linuxAMD64Only bool) {
	t.Helper()
	platforms := []string{"linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64", "windows-amd64", "windows-arm64"}
	if linuxAMD64Only {
		platforms = []string{"linux-amd64"}
	}
	base := os.Getenv("GITHUB_PACKAGING_PROOF_DIR")
	if base == "" {
		t.Skip("set GITHUB_PACKAGING_PROOF_DIR for the full GoReleaser archive proof")
	}
	if err := os.MkdirAll(base, 0700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(base, "matrix-")
	if err != nil {
		t.Fatal(err)
	}
	renderDir := newReleaseProofRenderDir(t, ".")
	source, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var config yaml.Node
	if err := yaml.Unmarshal(source, &config); err != nil {
		t.Fatal(err)
	}
	if linuxAMD64Only {
		limitReleaseProofToLinuxAMD64(t, &config)
	}
	config.Content[0].Content = append(config.Content[0].Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "dist"}, &yaml.Node{Kind: yaml.ScalarNode, Value: filepath.Join(dir, "dist")})
	data, err := yaml.Marshal(&config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "goreleaser.yaml")
	if err := os.WriteFile(configPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	revision := releaseProofGit(t, ".", "rev-parse", "--verify", "HEAD")
	if status := releaseProofGit(t, ".", "status", "--porcelain", "--untracked-files=all"); status != "" {
		t.Fatalf("archive qualification requires a clean committed checkout before building:\n%s", status)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "goreleaser", "release", "--snapshot", "--clean", "--parallelism", "2", "--config", configPath)
	cmd.Env = append(os.Environ(), "GORELEASER_RENDER_DIR="+filepath.Clean(renderDir))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("actual GoReleaser archive matrix failed: %v\n%s", err, out)
	}
	if status := releaseProofGit(t, ".", "status", "--porcelain", "--untracked-files=all"); status != "" {
		t.Fatalf("archive rendering dirtied the checkout:\n%s", status)
	}
	if current := releaseProofGit(t, ".", "rev-parse", "--verify", "HEAD"); current != revision {
		t.Fatalf("source HEAD changed during archive build: got %s, want %s", current, revision)
	}
	for _, platform := range platforms {
		path := filepath.Join(dir, "dist", "github-"+platform+".tar.gz")
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := gzip.NewReader(file)
		if err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		tarReader := tar.NewReader(reader)
		binaries := 0
		manifestFound := false
		for {
			header, err := tarReader.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if header.Name == "github" || header.Name == "github.exe" {
				binaries++
			} else if header.Mode&0111 != 0 && header.Typeflag == tar.TypeReg {
				t.Fatalf("unexpected executable in %s: %s", platform, header.Name)
			}
			if header.Name == "plugin.json" {
				var manifest struct {
					Version   string `json:"version"`
					Downloads []struct {
						URL string `json:"url"`
					} `json:"downloads"`
				}
				if err := json.NewDecoder(tarReader).Decode(&manifest); err != nil {
					t.Fatal(err)
				}
				if manifest.Version == "0.0.0" || manifest.Version == "" {
					t.Fatal("archive manifest version was not rendered")
				}
				if _, err := engineplugin.ParseSemver(manifest.Version); err != nil {
					t.Fatalf("archive manifest version is not accepted by the released Workflow host: %v", err)
				}
				for _, download := range manifest.Downloads {
					if !strings.Contains(download.URL, "/download/v"+manifest.Version+"/github-") {
						t.Fatal("archive download URL did not bind the rendered version and dedicated CLI asset")
					}
				}
				manifestFound = true
			}
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if binaries != 1 || !manifestFound {
			t.Fatalf("archive %s does not have one entrypoint and normalized manifest", platform)
		}
		ext := ""
		if strings.HasPrefix(platform, "windows-") {
			ext = ".exe"
		}
		checkReleaseArchiveVCS(t, path, revision, []string{"github" + ext})
		providerBinaries := []string{"workflow-plugin-github" + ext, "github-runner-provider" + ext}
		switch platform {
		case "linux-amd64", "linux-arm64", "darwin-arm64", "windows-amd64":
			providerBinaries = append(providerBinaries, "github-actions-runner-job"+ext)
		}
		providerArchive := filepath.Join(dir, "dist", "workflow-plugin-github-"+platform+".tar.gz")
		checkReleaseArchiveVCS(t, providerArchive, revision, providerBinaries)
		if platform == "darwin-arm64" || platform == "windows-amd64" {
			// Use the same exact Mach-O/PE and complete provider archive
			// inventory verifier as the release workflow.
			verify := exec.CommandContext(ctx, "go", "run", "-mod=readonly", "./.github/scripts/verify-release-archive.go", platform, providerArchive, revision)
			verify.Env = append(os.Environ(), "GOWORK=off")
			if output, err := verify.CombinedOutput(); err != nil {
				t.Fatalf("native release archive %s failed verification: %v\n%s", platform, err, output)
			}
		}
		t.Logf("archive=%s", path)
	}
	t.Logf("proof_dir=%s", dir)
}

func limitReleaseProofToLinuxAMD64(t *testing.T, config *yaml.Node) {
	t.Helper()
	if len(config.Content) != 1 || config.Content[0].Kind != yaml.MappingNode {
		t.Fatal("unexpected release config root")
	}
	root := config.Content[0]
	var builds *yaml.Node
	for i := 0; i < len(root.Content); i += 2 {
		if root.Content[i].Value == "builds" {
			if builds != nil {
				t.Fatal("duplicate release builds")
			}
			builds = root.Content[i+1]
		}
	}
	if builds == nil || builds.Kind != yaml.SequenceNode {
		t.Fatal("missing release builds")
	}
	want := map[string]bool{
		"github-cli": true, "workflow-plugin-github": true,
		"github-runner-provider": true, "github-actions-runner-job": true,
	}
	seen := make(map[string]bool)
	for _, build := range builds.Content {
		if build.Kind != yaml.MappingNode {
			t.Fatal("unexpected release build")
		}
		fields := make(map[string]*yaml.Node)
		for i := 0; i < len(build.Content); i += 2 {
			key := build.Content[i].Value
			if fields[key] != nil {
				t.Fatal("duplicate release build field")
			}
			fields[key] = build.Content[i+1]
		}
		id := fields["id"]
		if id == nil || !want[id.Value] || seen[id.Value] {
			t.Fatal("unexpected or duplicate pilot build identity")
		}
		seen[id.Value] = true
		for key, target := range map[string]string{"goos": "linux", "goarch": "amd64"} {
			node := fields[key]
			if node == nil || node.Kind != yaml.SequenceNode {
				t.Fatal("missing pilot build target")
			}
			found := false
			for _, value := range node.Content {
				found = found || value.Kind == yaml.ScalarNode && value.Value == target
			}
			if !found {
				t.Fatal("pilot target absent from canonical release build")
			}
			*node = yaml.Node{Kind: yaml.SequenceNode, Content: []*yaml.Node{{Kind: yaml.ScalarNode, Value: target}}}
		}
	}
	if len(seen) != len(want) {
		t.Fatal("incomplete pilot build identities")
	}
}

func TestReleaseProofLinuxAMD64Scope(t *testing.T) {
	source, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var config yaml.Node
	if err := yaml.Unmarshal(source, &config); err != nil {
		t.Fatal(err)
	}
	before, err := yaml.Marshal(&config)
	if err != nil {
		t.Fatal(err)
	}
	original := make(map[*yaml.Node]yaml.Node)
	root := config.Content[0]
	for i := 0; i < len(root.Content); i += 2 {
		if root.Content[i].Value != "builds" {
			continue
		}
		for _, build := range root.Content[i+1].Content {
			for j := 0; j < len(build.Content); j += 2 {
				if key := build.Content[j].Value; key == "goos" || key == "goarch" {
					node := build.Content[j+1]
					original[node] = *node
				}
			}
		}
	}
	if len(original) != 8 {
		t.Fatal("expected exactly two selectors for each of four builds")
	}
	limitReleaseProofToLinuxAMD64(t, &config)
	for node, value := range original {
		if node.Kind != yaml.SequenceNode || len(node.Content) != 1 ||
			(node.Content[0].Value != "linux" && node.Content[0].Value != "amd64") {
			t.Fatal("pilot build selector is not a single supported target")
		}
		*node = value
	}
	after, err := yaml.Marshal(&config)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("pilot proof changed config beyond the eight target selectors")
	}
}

func newReleaseProofRenderDir(t *testing.T, root string) string {
	t.Helper()
	dir, err := os.MkdirTemp(root, ".goreleaser-rendered-proof-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func releaseProofGit(t *testing.T, root string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestReleaseProofRenderOutputsStayIgnored(t *testing.T) {
	repo := t.TempDir()
	template := t.TempDir()
	releaseProofGit(t, repo, "init", "--quiet", "--template="+template)
	ignore, err := os.ReadFile(".gitignore")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), ignore, 0600); err != nil {
		t.Fatal(err)
	}
	emptyIgnore := filepath.Join(t.TempDir(), "empty-ignore")
	if err := os.WriteFile(emptyIgnore, nil, 0600); err != nil {
		t.Fatal(err)
	}
	releaseProofGit(t, repo, "config", "core.excludesFile", emptyIgnore)
	renderDir := newReleaseProofRenderDir(t, repo)
	if err := os.WriteFile(filepath.Join(renderDir, "plugin.json"), []byte(`{"version":"1.0.34"}`), 0600); err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(repo, renderDir)
	if err != nil {
		t.Fatal(err)
	}
	if status := releaseProofGit(t, repo, "status", "--porcelain", "--untracked-files=all", "--", relative); status != "" {
		t.Fatalf("generated release render files must not mark the checkout dirty:\n%s", status)
	}
	if err := os.WriteFile(filepath.Join(repo, "must-stay-visible.txt"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if status := releaseProofGit(t, repo, "status", "--porcelain", "--", "must-stay-visible.txt"); !strings.HasPrefix(status, "?? ") {
		t.Fatalf("unrelated untracked changes must remain visible, got %q", status)
	}
}

func releaseBinaryVCS(info *debug.BuildInfo, revision string) error {
	if info == nil || revision == "" {
		return fmt.Errorf("missing binary build information or expected revision")
	}
	want := map[string]string{"vcs": "git", "vcs.revision": revision, "vcs.modified": "false"}
	seen := make(map[string]string)
	for _, setting := range info.Settings {
		if _, required := want[setting.Key]; !required {
			continue
		}
		if _, duplicate := seen[setting.Key]; duplicate {
			return fmt.Errorf("duplicate %s build setting", setting.Key)
		}
		seen[setting.Key] = setting.Value
	}
	for _, key := range []string{"vcs", "vcs.revision", "vcs.modified"} {
		if value, present := seen[key]; !present || value != want[key] {
			return fmt.Errorf("%s = %q (present=%t), want %q", key, value, present, want[key])
		}
	}
	return nil
}

func TestReleaseBinaryVCSRejectsUnprovedProvenance(t *testing.T) {
	revision := strings.Repeat("a", 40)
	valid := []debug.BuildSetting{{Key: "vcs", Value: "git"}, {Key: "vcs.revision", Value: revision}, {Key: "vcs.modified", Value: "false"}}
	for _, tc := range []struct {
		name     string
		settings []debug.BuildSetting
		wantErr  bool
	}{
		{"clean matching source", valid, false},
		{"dirty", append(append([]debug.BuildSetting{}, valid[:2]...), debug.BuildSetting{Key: "vcs.modified", Value: "true"}), true},
		{"wrong revision", []debug.BuildSetting{{Key: "vcs", Value: "git"}, {Key: "vcs.revision", Value: strings.Repeat("b", 40)}, {Key: "vcs.modified", Value: "false"}}, true},
		{"missing modified", valid[:2], true},
		{"missing revision", []debug.BuildSetting{valid[0], valid[2]}, true},
		{"missing vcs", valid[1:], true},
		{"buildvcs disabled", nil, true},
		{"noncanonical modified", []debug.BuildSetting{valid[0], valid[1], {Key: "vcs.modified", Value: "False"}}, true},
		{"duplicate modified", append(append([]debug.BuildSetting{}, valid...), valid[2]), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := releaseBinaryVCS(&debug.BuildInfo{Settings: tc.settings}, revision); (err != nil) != tc.wantErr {
				t.Fatalf("releaseBinaryVCS() = %v, want error=%t", err, tc.wantErr)
			}
		})
	}
	if err := releaseBinaryVCS(nil, revision); err == nil {
		t.Fatal("missing build info must fail closed")
	}
	if err := releaseBinaryVCS(&debug.BuildInfo{Settings: valid}, ""); err == nil {
		t.Fatal("missing expected source revision must fail closed")
	}
}

func checkReleaseArchiveVCS(t *testing.T, path, revision string, binaries []string) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	want, seen := make(map[string]bool), make(map[string]bool)
	for _, name := range binaries {
		want[name] = true
	}
	entries := tar.NewReader(reader)
	for {
		header, err := entries.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !want[header.Name] {
			if header.Name == "github-actions-runner-job" || header.Name == "github-actions-runner-job.exe" {
				t.Fatalf("unexpected runner-job binary %q in %s", header.Name, path)
			}
			continue
		}
		regular := header.Typeflag == tar.TypeReg || header.Typeflag == tar.TypeRegA
		if seen[header.Name] || !regular || header.Size <= 0 || header.Size > 256<<20 {
			t.Fatalf("invalid or duplicate binary member %q in %s", header.Name, path)
		}
		data, err := io.ReadAll(io.LimitReader(entries, header.Size))
		if err != nil {
			t.Fatal(err)
		}
		info, err := buildinfo.Read(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("read binary build info %s/%s: %v", path, header.Name, err)
		}
		if err := releaseBinaryVCS(info, revision); err != nil {
			t.Fatalf("unqualified archive binary %s/%s: %v", path, header.Name, err)
		}
		seen[header.Name] = true
		t.Logf("archive_binary=%s/%s vcs.revision=%s vcs.modified=false", path, header.Name, revision)
	}
	for _, name := range binaries {
		if !seen[name] {
			t.Fatalf("missing archive binary %s/%s", path, name)
		}
	}
}

func TestGitHubCLIReleaseIsSingleEntrypoint(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var release struct {
		Builds   []struct{ ID, Main, Binary string }
		Archives []struct {
			ID    string
			IDs   []string `yaml:"ids"`
			Files []any
		}
	}
	if err := yaml.Unmarshal(data, &release); err != nil {
		t.Fatal(err)
	}
	foundBuild, foundArchive := false, false
	for _, build := range release.Builds {
		if build.ID == "github-cli" {
			foundBuild = build.Main == "./cmd/workflow-plugin-github" && build.Binary == "github"
		}
	}
	for _, archive := range release.Archives {
		if archive.ID == "github-cli" {
			foundArchive = len(archive.IDs) == 1 && archive.IDs[0] == "github-cli"
		}
	}
	if !foundBuild || !foundArchive {
		t.Fatal("release must have a dedicated single-entry github CLI archive")
	}
	data, err = os.ReadFile("plugin.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Capabilities struct {
			CLICommands []struct{ Name string } `json:"cliCommands"`
		} `json:"capabilities"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Capabilities.CLICommands) != 1 || manifest.Capabilities.CLICommands[0].Name != "github" {
		t.Fatal("manifest must contribute only top-level github")
	}
	data, err = os.ReadFile("cmd/workflow-plugin-github/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte("sdk.ServePluginFull(")) {
		t.Fatal("entrypoint must use sdk.ServePluginFull")
	}
}

func TestReleaseArchiveIncludesGitHubRunnerProvider(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	text := string(data)

	if !goreleaserBuildIncludes(text, "github-runner-provider", []string{
		"main: ./cmd/github-runner-provider",
		"binary: github-runner-provider",
	}) {
		t.Fatal("release config must build the versioned github-runner-provider binary")
	}

	if !goreleaserArchiveIncludesBuild(text, "workflow-plugin-github", "github-runner-provider") {
		t.Fatal("release archive must include github-runner-provider so wfctl plugin install/fetch can provide it")
	}

	if _, err := os.Stat("cmd/github-runner-provider/main.go"); err != nil {
		t.Fatalf("github-runner-provider command must exist: %v", err)
	}
}

func TestReleaseArchiveIncludesRetainedProviderOperations(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	archive := listItemWithID(topLevelSection(string(data), "archives:"), "workflow-plugin-github")
	if !strings.Contains(archive, "- README.md") {
		t.Fatal("release archive must include retained-provider operator documentation")
	}

	readmeData, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeData)
	for _, want := range []string{
		"loginctl enable-linger",
		"podman info --format '{{.Host.Security.Rootless}}'",
		"examples/github-runner-retained-config.json",
		"schemas/github-runner-retained-config.schema.json",
		"github-runner-provider retained install -config",
		"GITHUB_RUNNER_PROVIDER_GITHUB_TOKEN",
		"GITHUB_RUNNER_PROVIDER_TOKEN",
		"github-runner-provider retained status -config",
		"github-runner-provider retained uninstall -config",
		"github-runner-provider retained uninstall -config <absolute-config-path> --purge",
		"credential rotation",
		"github-runner-provider retained recover -config",
		"autonomous refresh",
		"GitHub workflow output is orchestration evidence only",
		"STG task, proof, log, and artifact APIs",
	} {
		if !strings.Contains(readme, want) {
			t.Fatalf("retained-provider operations documentation is missing %q", want)
		}
	}
}

func TestReleaseArchiveIncludesRetainedProviderConfigContract(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	archive := listItemWithID(topLevelSection(string(data), "archives:"), "workflow-plugin-github")
	for _, path := range []string{
		"schemas/github-runner-retained-config.schema.json",
		"examples/github-runner-retained-config.json",
	} {
		if !strings.Contains(archive, "- "+path) {
			t.Fatalf("release archive must include retained-provider config contract %q", path)
		}
	}

	example, err := os.ReadFile("examples/github-runner-retained-config.json")
	if err != nil {
		t.Fatalf("read retained-provider config example: %v", err)
	}
	home := t.TempDir()
	runtimeExample := bytes.ReplaceAll(example, []byte("/home/wfcompute"), []byte(filepath.ToSlash(home)))
	config, err := retainedprovider.DecodeConfig(bytes.NewReader(runtimeExample), home)
	if err != nil {
		t.Fatalf("retained-provider config example must pass the shipped runtime decoder: %v", err)
	}
	if config.ProtocolVersion != retainedprovider.ConfigProtocolVersion || config.PluginID != retainedprovider.GitHubPluginID {
		t.Fatalf("retained-provider config example has wrong identity: %+v", config)
	}
	schema, err := os.ReadFile("schemas/github-runner-retained-config.schema.json")
	if err != nil {
		t.Fatalf("read retained-provider config schema: %v", err)
	}
	if !json.Valid(schema) {
		t.Fatal("retained-provider config schema must be valid JSON")
	}
	compiled, err := jsonschema.NewCompiler().Compile("schemas/github-runner-retained-config.schema.json")
	if err != nil {
		t.Fatalf("compile retained-provider config schema: %v", err)
	}
	var exampleDocument any
	if err := json.Unmarshal(example, &exampleDocument); err != nil {
		t.Fatalf("decode retained-provider config example for schema validation: %v", err)
	}
	if err := compiled.Validate(exampleDocument); err != nil {
		t.Fatalf("retained-provider config example must pass the shipped schema: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(example, &fields); err != nil {
		t.Fatalf("decode retained-provider config fields: %v", err)
	}
	validateFields := func(fields map[string]json.RawMessage) error {
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatalf("marshal retained-provider schema fixture: %v", err)
		}
		var document any
		if err := json.Unmarshal(data, &document); err != nil {
			t.Fatalf("decode retained-provider schema fixture: %v", err)
		}
		return compiled.Validate(document)
	}
	delete(fields, "worker_id")
	if err := validateFields(fields); err == nil {
		t.Fatal("retained-provider config schema accepted an example without worker_id")
	}
	if err := json.Unmarshal(example, &fields); err != nil {
		t.Fatalf("reset retained-provider config fields: %v", err)
	}
	delete(fields, "systemctl_path")
	if err := validateFields(fields); err == nil {
		t.Fatal("retained-provider config schema accepted an example without systemctl_path")
	}
	if err := json.Unmarshal(example, &fields); err != nil {
		t.Fatalf("reset retained-provider config fields: %v", err)
	}
	labels := make([]string, 64)
	for index := range labels {
		labels[index] = fmt.Sprintf("label-%d", index)
	}
	fields["labels"], _ = json.Marshal(labels)
	if err := validateFields(fields); err != nil {
		t.Fatalf("retained-provider config schema rejected 64 labels: %v", err)
	}
	labels = append(labels, "label-64")
	fields["labels"], _ = json.Marshal(labels)
	if err := validateFields(fields); err == nil {
		t.Fatal("retained-provider config schema accepted 65 labels")
	}
	fields["labels"] = json.RawMessage(`["self-hosted"]`)
	fields["podman_path"], _ = json.Marshal("/podman")
	if err := validateFields(fields); err != nil {
		t.Fatalf("retained-provider config schema rejected runtime-valid root Podman path: %v", err)
	}
	fields["podman_path"], _ = json.Marshal("/usr/bin/podman\t")
	if err := validateFields(fields); err == nil {
		t.Fatal("retained-provider config schema accepted a control character in an absolute path")
	}
	for _, value := range []string{
		"/home/wfcompute//compute-agent",
		"/home/wfcompute/./compute-agent",
		"/home/wfcompute/bin/../compute-agent",
		"/home/wfcompute/compute-agent/",
	} {
		if err := json.Unmarshal(example, &fields); err != nil {
			t.Fatalf("reset retained-provider config fields: %v", err)
		}
		fields["compute_agent_path"], _ = json.Marshal(value)
		if err := validateFields(fields); err == nil {
			t.Fatalf("retained-provider config schema accepted non-canonical absolute path %q", value)
		}
	}
	for _, tc := range []struct {
		name      string
		field     string
		value     string
		stableURL string
	}{
		{name: "stable underscore", field: "stable_container", value: "provider_name", stableURL: "https://provider_name:18090"},
		{name: "candidate uppercase", field: "candidate_container", value: "Provider-Candidate"},
		{name: "stable trailing dot", field: "stable_container", value: "provider.", stableURL: "https://provider.:18090"},
		{name: "probe suffix exceeds label", field: "candidate_container", value: strings.Repeat("c", 63)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := json.Unmarshal(example, &fields); err != nil {
				t.Fatalf("reset retained-provider config fields: %v", err)
			}
			fields[tc.field], _ = json.Marshal(tc.value)
			if tc.stableURL != "" {
				fields["provider_url"], _ = json.Marshal(tc.stableURL)
			}
			if err := validateFields(fields); err == nil {
				t.Fatalf("retained-provider config schema accepted non-DNS %s %q", tc.field, tc.value)
			}
		})
	}
	for _, field := range []string{"protocol_version", "worker_id", "provider_marker_path", "podman_path", "systemctl_path", "loginctl_path", "ref", "refresh_interval_seconds"} {
		if !bytes.Contains(schema, []byte(`"`+field+`"`)) {
			t.Fatalf("retained-provider config schema is missing %q", field)
		}
	}
}

func TestGitHubRunnerProviderReleaseBuildInjectsVersion(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	build := listItemWithID(topLevelSection(string(data), "builds:"), "github-runner-provider")
	if !strings.Contains(build, "-X github.com/GoCodeAlone/workflow-plugin-github/v2/internal.Version={{.Version}}") {
		t.Fatalf("github-runner-provider release build must inject internal.Version:\n%s", build)
	}
}

func TestReleaseArchiveIncludesGitHubActionsRunnerJob(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	text := string(data)

	if !goreleaserBuildIncludes(text, "github-actions-runner-job", []string{
		"main: ./cmd/github-actions-runner-job",
		"binary: github-actions-runner-job",
	}) {
		t.Fatal("release config must build the versioned github-actions-runner-job binary")
	}

	if !goreleaserArchiveIncludesBuild(text, "workflow-plugin-github", "github-actions-runner-job") {
		t.Fatal("release archive must include github-actions-runner-job so workflow-compute agents receive it through provider package delivery")
	}

	if _, err := os.Stat("cmd/github-actions-runner-job/main.go"); err != nil {
		t.Fatalf("github-actions-runner-job command must exist: %v", err)
	}
	var release struct {
		Builds []struct {
			ID     string
			Goos   []string
			Goarch []string
			Ignore []struct {
				Goos   string
				Goarch string
			}
		}
	}
	if err := yaml.Unmarshal(data, &release); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, build := range release.Builds {
		if build.ID != "github-actions-runner-job" {
			continue
		}
		found++
		if !slices.Equal(build.Goos, []string{"linux", "darwin", "windows"}) || !slices.Equal(build.Goarch, []string{"amd64", "arm64"}) ||
			len(build.Ignore) != 2 || build.Ignore[0].Goos != "darwin" || build.Ignore[0].Goarch != "amd64" ||
			build.Ignore[1].Goos != "windows" || build.Ignore[1].Goarch != "arm64" {
			t.Fatal("runner-job release targets must be exactly Linux amd64/arm64, Darwin arm64 and Windows amd64")
		}
	}
	if found != 1 {
		t.Fatal("expected exactly one runner-job release build")
	}
	archive := listItemWithID(topLevelSection(string(data), "archives:"), "workflow-plugin-github")
	if !strings.Contains(archive, "allow_different_binary_count: true") {
		t.Fatal("release archive must explicitly allow the runner job to be absent from unsupported platform archives")
	}

	requireRunnerJobWorkflowLines(t, ".github/workflows/release.yml", "release",
		"Verify Darwin ARM64 and Windows AMD64 runner-job archives (post-build)", []string{
			"source=$(git rev-parse HEAD)",
			`test "$source" = "$GITHUB_SHA"`,
			"archive=dist/workflow-plugin-github-darwin-arm64.tar.gz",
			`GOWORK=off go run ./.github/scripts/verify-release-archive.go darwin-arm64 "$archive" "$source"`,
			"archive=dist/workflow-plugin-github-windows-amd64.tar.gz",
			`test -f "$archive"`,
			`test ! -L "$archive"`,
			`test "$(realpath -e -- "$archive")" = "$(pwd -P)/$archive"`,
			`GOWORK=off go run ./.github/scripts/verify-release-archive.go windows-amd64 "$archive" "$source"`,
		})
	requireRunnerJobWorkflowLines(t, ".github/workflows/ci.yml", "windows-provider-journal",
		"Qualify Windows AMD64 owner-trusted runner source and distribution", []string{
			`$env:OWNER_TRUSTED_WINDOWS_OFFICIAL_ARCHIVE = Join-Path $scratch "actions-runner-win-x64-2.338.2.zip"`,
			`curl.exe --fail --show-error --location --proto '=https' --proto-redir '=https' --max-time 120 --max-filesize 104210683 https://github.com/actions/runner/releases/download/v2.338.2/actions-runner-win-x64-2.338.2.zip --output $env:OWNER_TRUSTED_WINDOWS_OFFICIAL_ARCHIVE`,
			`if ((Get-Item -LiteralPath $env:OWNER_TRUSTED_WINDOWS_OFFICIAL_ARCHIVE).Length -ne 104210683 -or (Get-FileHash -LiteralPath $env:OWNER_TRUSTED_WINDOWS_OFFICIAL_ARCHIVE -Algorithm SHA256).Hash.ToLowerInvariant() -ne "a1f17aa987fc8158bc7521d284912267a0d01b7c2c4684b33c86783b5e8221cc") { throw "Official Windows runner archive identity differs" }`,
			`"TestOwnerTrustedWindowsOfficialArchiveNative"`,
			`go run -mod=readonly ./.github/scripts/verify-go-test-receipt $receipt $package @required`,
			`$env:GITHUB_WINDOWS_RUNNER_JOB_BINARY = Join-Path $scratch "github-actions-runner-job.exe"`,
			`$env:GITHUB_WINDOWS_RUNNER_JOB_SOURCE = (git rev-parse HEAD)`,
			`if (@(git status --porcelain).Count -ne 0) { throw "Native release build requires a clean source checkout" }`,
			`go build -mod=readonly -trimpath -buildvcs=true -o $env:GITHUB_WINDOWS_RUNNER_JOB_BINARY ./cmd/github-actions-runner-job`,
			`go test -mod=readonly -count=1 -timeout=3m -json -run '^TestVerifyWindowsAMD64RunnerArchive$' ./.github/scripts/verify-release-archive.go ./.github/scripts/verify-release-archive_test.go | Tee-Object -FilePath $receipt`,
			`go run -mod=readonly ./.github/scripts/verify-go-test-receipt $receipt command-line-arguments TestVerifyWindowsAMD64RunnerArchive`,
		})
}

func requireRunnerJobWorkflowLines(t *testing.T, path, job, step string, want []string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string
				Run  string
			}
		}
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, candidate := range workflow.Jobs[job].Steps {
		if candidate.Name != step {
			continue
		}
		found++
		next := 0
		for _, line := range strings.Split(candidate.Run, "\n") {
			if next < len(want) && strings.TrimSpace(line) == want[next] {
				next++
			}
		}
		if next != len(want) {
			t.Fatalf("%s job %s step %q is missing ordered verification line %q", path, job, step, want[next])
		}
	}
	if found != 1 {
		t.Fatalf("%s job %s must contain exactly one step %q", path, job, step)
	}
}

func TestReleaseArchiveIncludesProviderContractsAndSchemas(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	archive := listItemWithID(topLevelSection(string(data), "archives:"), "workflow-plugin-github")
	for _, want := range []string{
		"provider.contracts.json",
		"schemas/github-runner-provider.schema.json",
		"schemas/github-runner-ephemeral-job-input.schema.json",
		"schemas/github-runner-ephemeral-job-output.schema.json",
	} {
		if !strings.Contains(archive, "- "+want) {
			t.Fatalf("release archive must include %q so consumers receive provider contract metadata", want)
		}
	}
	if !strings.Contains(archive, "GORELEASER_RENDER_DIR }}/contracts/github-runner-provider.json") || !strings.Contains(archive, "dst: contracts/github-runner-provider.json") {
		t.Fatal("release archive must map the rendered provider contract to its canonical archive path")
	}
}

func TestReleaseRendersProviderContractVersion(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	config := string(data)
	if !strings.Contains(config, "contracts/github-runner-provider.json") || !strings.Contains(config, `v{{ .Version }}`) {
		t.Fatal("release hooks must render the provider contract version from the release tag")
	}
}

func TestReleaseVersionRenderingDoesNotMutateTrackedManifests(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	config := string(data)
	for _, forbidden := range []string{"/' plugin.json", "/' contracts/github-runner-provider.json"} {
		if strings.Contains(config, forbidden) {
			t.Fatalf("release hooks mutate tracked source manifest via %q", forbidden)
		}
	}
	for _, want := range []string{"GORELEASER_RENDER_DIR"} {
		if !strings.Contains(config, want) {
			t.Fatalf("hermetic release rendering missing %q", want)
		}
	}
	workflowData, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatalf("read release workflow: %v", err)
	}
	workflow := string(workflowData)
	for _, want := range []string{"GORELEASER_RENDER_DIR", ".goreleaser-rendered-${{ github.run_id }}-${{ github.run_attempt }}", "if: always()"} {
		if !strings.Contains(workflow, want) {
			t.Fatalf("release workflow must clean hermetic render staging and is missing %q", want)
		}
	}
	ignoreData, err := os.ReadFile(".gitignore")
	if err != nil {
		t.Fatalf("read .gitignore: %v", err)
	}
	if !strings.Contains(string(ignoreData), ".goreleaser-rendered-*") {
		t.Fatal("unique repo-relative release render directories must remain ignored while GoReleaser assembles archives")
	}
}

func TestReleaseDependencyCheckDoesNotMutateTrackedModules(t *testing.T) {
	data, err := os.ReadFile(".goreleaser.yaml")
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}
	hooks := topLevelSection(string(data), "before:")
	if !strings.Contains(hooks, "go mod tidy -diff") {
		t.Fatal("release hooks must check module tidiness without rewriting go.mod or go.sum")
	}
	if strings.Contains(hooks, "- go mod tidy\n") {
		t.Fatal("release hooks must not mutate tracked module files")
	}
}

func compilerHasHTTP2WindowFix(v string) bool {
	if !goversion.IsValid(v) {
		return false
	}
	if goversion.Compare(v, "go1.27") >= 0 {
		return goversion.Compare(v, "go1.27.2") >= 0
	}
	return goversion.Compare(v, "go1.26.9") >= 0
}

func TestCompilerHTTP2WindowFixFloors(t *testing.T) {
	for v, want := range map[string]bool{
		"go1.26.8": false, "go1.26.9": true, "go1.26.10": true,
		"go1.27.0": false, "go1.27.1": false, "go1.27.2": true,
		"go1.27.3": true, "go1.27rc1": false, "invalid": false,
	} {
		if got := compilerHasHTTP2WindowFix(v); got != want {
			t.Errorf("compilerHasHTTP2WindowFix(%q) = %v, want %v", v, got, want)
		}
	}
}

func moduleToolchainsHaveHTTP2Fix(data []byte) bool {
	moduleGo := ""
	for _, line := range strings.Split(string(data), "\n") {
		line, _, _ = strings.Cut(line, "//")
		fields := strings.Fields(line)
		if len(fields) == 2 && (fields[0] == "go" || fields[0] == "toolchain") {
			v := fields[1]
			if fields[0] == "go" {
				v = "go" + v
				moduleGo = v
			}
			if !compilerHasHTTP2WindowFix(v) {
				return false
			}
		}
	}
	return moduleGo != ""
}

func TestModuleToolchainsHTTP2FixFloors(t *testing.T) {
	for _, tc := range []struct {
		module string
		fixed  bool
	}{
		{"go 1.26.9 // patched baseline\n", true},
		{"go 1.26.8 // old baseline\n", false},
		{"go 1.26.9\ntoolchain go1.27.1 // preferred compiler\n", false},
		{"go 1.26.9\ntoolchain go1.27.2 // patched compiler\n", true},
		{"toolchain go1.27.2\n", false},
	} {
		if got := moduleToolchainsHaveHTTP2Fix([]byte(tc.module)); got != tc.fixed {
			t.Errorf("moduleToolchainsHaveHTTP2Fix(%q) = %v, want %v", tc.module, got, tc.fixed)
		}
	}
}

func TestGoModuleLockfilesCanonicalLF(t *testing.T) {
	attributes, err := os.ReadFile(".gitattributes")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(attributes), "\n")
	for _, want := range []string{"* text=auto eol=lf", "go.mod text eol=lf", "go.sum text eol=lf"} {
		found := 0
		for _, line := range lines {
			if strings.TrimSpace(line) == want {
				found++
			}
		}
		if found != 1 {
			t.Fatalf("Repository text must have one canonical LF attribute: %q", want)
		}
	}
	for _, path := range []string{"go.mod", "go.sum", "runnerapi/go.mod", ".gitattributes", ".github/workflows/ci.yml", ".github/scripts/verify-release-archive.go"} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.ContainsRune(data, '\r') {
			t.Fatalf("Repository source text must use canonical LF on every platform: %s", path)
		}
	}
}

func TestBuildWorkflowsUsePatchedModuleToolchain(t *testing.T) {
	data, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if !moduleToolchainsHaveHTTP2Fix(data) {
		t.Fatal("go.mod must select only compilers satisfying GO-2026-6611's branch-specific fix floors")
	}
	for path, requiredJobs := range map[string][]string{
		".github/workflows/ci.yml":      {"test", "windows-provider-journal", "owner-trusted-darwin-runner-job"},
		".github/workflows/release.yml": {"release", "postpublish-verify-release", "publish-runner-job-image"},
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var workflow struct {
			Jobs map[string]struct {
				Steps []struct {
					Uses string
					With struct {
						GoVersionFile string `yaml:"go-version-file"`
						GoVersion     string `yaml:"go-version"`
					}
				}
			}
		}
		if err := yaml.Unmarshal(data, &workflow); err != nil {
			t.Fatal(err)
		}
		for _, name := range requiredJobs {
			selected := 0
			for _, step := range workflow.Jobs[name].Steps {
				if strings.HasPrefix(step.Uses, "actions/setup-go@") {
					selected++
					if step.With.GoVersionFile != "go.mod" || step.With.GoVersion != "" {
						t.Fatalf("%s job %s must select Go from go.mod without a literal version override", path, name)
					}
				}
			}
			if selected != 1 {
				t.Fatalf("%s job %s must select exactly one module-bound Go toolchain", path, name)
			}
		}
	}
}

func TestReleaseValidatesRenderedArchiveInsteadOfUnversionedSource(t *testing.T) {
	data, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatalf("read release workflow: %v", err)
	}
	workflow := string(data)
	for _, want := range []string{
		"workflow-plugin-github-linux-amd64.tar.gz",
		`tar -xzf "${archive}" -C "${release_dir}"`,
		`--release-dir "${release_dir}"`,
	} {
		if !strings.Contains(workflow, want) {
			t.Fatalf("post-build contract verification must inspect the rendered archive and is missing %q", want)
		}
	}
	if strings.Contains(workflow, "--release-dir . .") {
		t.Fatal("post-build contract verification must not fall back to unversioned source manifests")
	}
}

func TestReleasePublishesGitHubActionsRunnerJobImage(t *testing.T) {
	data, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatalf("read release workflow: %v", err)
	}
	workflow := string(data)
	topPermissions := topLevelSection(workflow, "permissions:")
	if strings.Contains(topPermissions, "packages:") {
		t.Fatal("release workflow must not grant packages permissions at workflow scope")
	}

	job := workflowJobSection(workflow, "publish-runner-job-image")
	if job == "" {
		t.Fatal("release workflow must define publish-runner-job-image job")
	}

	for _, want := range []string{
		"needs: [release, postpublish-verify-release]",
		"github.event_name == 'workflow_dispatch'",
		"inputs.operation == 'image'",
		"needs.release.result == 'skipped'",
		"needs.postpublish-verify-release.result == 'success'",
		"!contains(github.ref_name, '-')",
		"github.repository == 'GoCodeAlone/workflow-plugin-github'",
		"packages: write",
		"GOOS=linux GOARCH=amd64 go build -o dist/github-actions-runner-job-linux-amd64 ./cmd/github-actions-runner-job",
		"GOOS=linux GOARCH=arm64 go build -o dist/github-actions-runner-job-linux-arm64 ./cmd/github-actions-runner-job",
		"docker/login-action@",
		"docker/setup-buildx-action@",
		"docker/build-push-action@",
		"context: .",
		"file: cmd/github-actions-runner-job/Dockerfile",
		"platforms: linux/amd64,linux/arm64",
		"push: true",
		"ghcr.io/gocodealone/workflow-plugin-github/github-actions-runner-job:${{ github.ref_name }}",
	} {
		if !strings.Contains(job, want) {
			t.Fatalf("publish-runner-job-image job must include %q so the runner-job image is available to workflow-compute agents", want)
		}
	}
	if err := validateRunnerJobVersionOnlyTags(data); err != nil {
		t.Fatal(err)
	}
}

const runnerJobVersionTag = "ghcr.io/gocodealone/workflow-plugin-github/github-actions-runner-job:${{ github.ref_name }}"

// Parse the actual publish step, not a raw substring that can coexist with
// a mutable alias or appear in a comment. One exact version tag is required.
func validateRunnerJobVersionOnlyTags(data []byte) error {
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Uses string
				With struct{ Tags string }
			}
		}
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		return err
	}
	publishers := 0
	for _, step := range workflow.Jobs["publish-runner-job-image"].Steps {
		if strings.HasPrefix(step.Uses, "docker/build-push-action@") {
			publishers++
			if strings.TrimSpace(step.With.Tags) != runnerJobVersionTag {
				return fmt.Errorf("runner-job publication requires only the exact release version tag")
			}
		}
	}
	if publishers != 1 {
		return fmt.Errorf("runner-job publication requires exactly one image publish step")
	}
	return nil
}

func TestRunnerJobVersionOnlyTagsRefuseAliases(t *testing.T) {
	data, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateRunnerJobVersionOnlyTags(data); err != nil {
		t.Fatal(err)
	}
	for name, replacement := range map[string]string{
		"latest":        runnerJobVersionTag + "\n            ghcr.io/gocodealone/workflow-plugin-github/github-actions-runner-job:latest",
		"other-alias":   runnerJobVersionTag + "\n            ghcr.io/gocodealone/workflow-plugin-github/github-actions-runner-job:stable",
		"duplicate":     runnerJobVersionTag + "\n            " + runnerJobVersionTag,
		"wrong-version": "ghcr.io/gocodealone/workflow-plugin-github/github-actions-runner-job:v0.0.0",
		"missing-tag":   "",
	} {
		t.Run(name, func(t *testing.T) {
			bad := bytes.Replace(data, []byte(runnerJobVersionTag), []byte(replacement), 1)
			if err := validateRunnerJobVersionOnlyTags(bad); err == nil {
				t.Fatal("non-version-only runner image publication accepted")
			}
		})
	}
}

func TestGitHubActionsRunnerJobImageCarriesCompressedRunnerArchive(t *testing.T) {
	data, err := os.ReadFile("cmd/github-actions-runner-job/Dockerfile")
	if err != nil {
		t.Fatalf("read runner job Dockerfile: %v", err)
	}
	dockerfile := string(data)
	if strings.Contains(dockerfile, "ghcr.io/actions/actions-runner") {
		t.Fatal("runner job image must not inherit the expanded actions-runner image; docker save exceeds workflow-compute package limits")
	}
	for _, want := range []string{
		"ARG ACTIONS_RUNNER_VERSION=",
		"curl --fail --show-error --location --retry 5 --retry-all-errors --retry-delay 2 --connect-timeout 15",
		"actions-runner-linux-${runner_arch}-${ACTIONS_RUNNER_VERSION}.tar.gz",
		`x64) runner_sha256="baebf204307bac6193480852732f0aba2ae97b6c5597c244f4d5558390147c40"`,
		`arm64) runner_sha256="670adb2f268fe21dcbb58b3db0e0aa9d5b3bddfe2c651481336e561ff86de945"`,
		`echo "${runner_sha256}  /opt/actions-runner/actions-runner.tar.gz" | sha256sum -c -`,
		"tar -tzf /opt/actions-runner/actions-runner.tar.gz ./config.sh ./run.sh >/dev/null",
		"mkdir -p /workspace",
		"chown runner:runner /workspace",
		"GITHUB_ACTIONS_RUNNER_ARCHIVE=/opt/actions-runner/actions-runner.tar.gz",
		"GITHUB_ACTIONS_RUNNER_DIR=/workspace/.github-actions-runner",
		"WORKDIR /workspace",
		"ENV HOME=/workspace TMPDIR=/workspace TMP=/workspace TEMP=/workspace",
		"COPY --chmod=0755 cmd/github-actions-runner-job/entrypoint.sh /usr/local/bin/github-actions-runner-job-entrypoint",
		`ENTRYPOINT ["/usr/local/bin/github-actions-runner-job-entrypoint"]`,
	} {
		if !strings.Contains(dockerfile, want) {
			t.Fatalf("runner job Dockerfile must include %q", want)
		}
	}

	entrypoint, err := os.ReadFile("cmd/github-actions-runner-job/entrypoint.sh")
	if err != nil {
		t.Fatalf("read runner job entrypoint: %v", err)
	}
	entrypointText := string(entrypoint)
	for _, want := range []string{
		"${GITHUB_ACTIONS_RUNNER_ARCHIVE:-/opt/actions-runner/actions-runner.tar.gz}",
		"${GITHUB_ACTIONS_RUNNER_DIR:-$workspace/.github-actions-runner}",
		`[ ! -f "$archive" ]`,
		"runner archive not found",
		`prepare_runner_runtime /workspace`,
		`owned_workspace_directory "$workspace" "$runner_dir"`,
		`tar --no-same-owner -xzf "$archive" -C "$runner_dir"`,
		`exec /usr/local/bin/github-actions-runner-job "$@"`,
	} {
		if !strings.Contains(entrypointText, want) {
			t.Fatalf("runner job entrypoint must include %q", want)
		}
	}
	if strings.Contains(dockerfile, "WORKDIR /home/runner") ||
		strings.Contains(dockerfile, "GITHUB_ACTIONS_RUNNER_DIR=/home/runner/actions-runner") ||
		strings.Contains(entrypointText, "GITHUB_ACTIONS_RUNNER_DIR:-/home/runner/actions-runner") {
		t.Fatal("runner job image must extract the runner under the writable /workspace mount, not /home/runner")
	}
}

func TestReleaseArchiveCheckRejectsProviderBuildOutsideArchive(t *testing.T) {
	config := `
builds:
  - id: workflow-plugin-github
    main: ./cmd/workflow-plugin-github
  - id: github-runner-provider
    main: ./cmd/github-runner-provider
    binary: github-runner-provider

archives:
  - id: workflow-plugin-github
    ids:
      - workflow-plugin-github
`

	if goreleaserArchiveIncludesBuild(config, "workflow-plugin-github", "github-runner-provider") {
		t.Fatal("archive check must reject configs that build github-runner-provider without packaging it")
	}
}

func goreleaserBuildIncludes(config, id string, required []string) bool {
	builds := topLevelSection(config, "builds:")
	build := listItemWithID(builds, id)
	if build == "" {
		return false
	}
	for _, want := range required {
		if !strings.Contains(build, want) {
			return false
		}
	}
	return true
}

func goreleaserArchiveIncludesBuild(config, archiveID, buildID string) bool {
	archives := topLevelSection(config, "archives:")
	archive := listItemWithID(archives, archiveID)
	return strings.Contains(archive, "ids:") && strings.Contains(archive, "- "+buildID)
}

func topLevelSection(config, header string) string {
	lines := strings.Split(config, "\n")
	for i, line := range lines {
		if line != header {
			continue
		}

		var section []string
		for _, next := range lines[i+1:] {
			if next != "" && !strings.HasPrefix(next, " ") && !strings.HasPrefix(next, "\t") {
				break
			}
			section = append(section, next)
		}
		return strings.Join(section, "\n")
	}
	return ""
}

func workflowJobSection(config, jobName string) string {
	lines := strings.Split(config, "\n")
	marker := "  " + jobName + ":"
	for i, line := range lines {
		if line != marker {
			continue
		}

		item := []string{line}
		for _, next := range lines[i+1:] {
			if strings.HasPrefix(next, "  ") && !strings.HasPrefix(next, "    ") {
				break
			}
			item = append(item, next)
		}
		return strings.Join(item, "\n")
	}
	return ""
}

func listItemWithID(section, id string) string {
	lines := strings.Split(section, "\n")
	marker := "- id: " + id
	for i, line := range lines {
		if strings.TrimSpace(line) != marker {
			continue
		}

		item := []string{line}
		for _, next := range lines[i+1:] {
			if strings.HasPrefix(next, "  - id: ") {
				break
			}
			item = append(item, next)
		}
		return strings.Join(item, "\n")
	}
	return ""
}

// The tag push must produce only a draft receipt. Image and registry are
// separate explicit postpublication dispatches after an independently
// approved, immutable exact release. Parse real workflow job conditions,
// never comments or a competing condition hidden by a substring match.
func validateReleasePublicationSeparation(data []byte) error {
	var w struct {
		On   map[string]yaml.Node
		Jobs map[string]struct {
			If    string
			Needs []string
			Steps []struct {
				Name string
				Uses string
				Run  string
				With map[string]any
			}
		}
	}
	if err := yaml.Unmarshal(data, &w); err != nil {
		return err
	}
	if len(w.On) != 2 || w.On["push"].Kind == 0 || w.On["workflow_dispatch"].Kind == 0 || len(w.Jobs) != 4 {
		return fmt.Errorf("release workflow requires only tag push and explicit postpublication dispatch")
	}
	pushNode := w.On["push"]
	var push map[string][]string
	if err := pushNode.Decode(&push); err != nil || len(push) != 1 || !slices.Equal(push["tags"], []string{"v*"}) {
		return fmt.Errorf("release producer requires only version tag pushes")
	}
	dispatchNode := w.On["workflow_dispatch"]
	var dispatch struct {
		Inputs map[string]struct {
			Required bool
			Type     string
			Options  []string
		}
	}
	if err := dispatchNode.Decode(&dispatch); err != nil || len(dispatch.Inputs) != 6 ||
		!dispatch.Inputs["operation"].Required || dispatch.Inputs["operation"].Type != "choice" ||
		!slices.Equal(dispatch.Inputs["operation"].Options, []string{"image", "registry"}) {
		return fmt.Errorf("postpublication requires one explicit operation choice")
	}
	for _, key := range []string{"expected_source_sha", "expected_release_id", "expected_darwin_archive_sha256", "expected_linux_archive_sha256"} {
		if input := dispatch.Inputs[key]; !input.Required || input.Type != "string" {
			return fmt.Errorf("postpublication immutable source and asset identity inputs required")
		}
	}
	if input := dispatch.Inputs["expected_image_digest"]; input.Required || input.Type != "string" {
		return fmt.Errorf("registry operation digest input must remain explicitly checked by operation")
	}
	compact := func(value string) string { return strings.Join(strings.Fields(value), " ") }
	if compact(w.Jobs["release"].If) != "github.event_name == 'push'" ||
		compact(w.Jobs["postpublish-verify-release"].If) != "github.event_name == 'workflow_dispatch' && github.repository == 'GoCodeAlone/workflow-plugin-github'" {
		return fmt.Errorf("draft and immutable postpublish verification must have disjoint triggers")
	}
	const imageIf = "always() && github.event_name == 'workflow_dispatch' && inputs.operation == 'image' && needs.release.result == 'skipped' && needs.postpublish-verify-release.result == 'success' && !contains(github.ref_name, '-') && github.repository == 'GoCodeAlone/workflow-plugin-github'"
	const registryIf = "always() && github.event_name == 'workflow_dispatch' && inputs.operation == 'registry' && needs.release.result == 'skipped' && needs.postpublish-verify-release.result == 'success' && needs.publish-runner-job-image.result == 'skipped' && !contains(github.ref_name, '-') && github.repository == 'GoCodeAlone/workflow-plugin-github'"
	image, registry := w.Jobs["publish-runner-job-image"], w.Jobs["notify-workflow-registry"]
	if compact(image.If) != imageIf || strings.Join(image.Needs, ",") != "release,postpublish-verify-release" ||
		compact(registry.If) != registryIf || strings.Join(registry.Needs, ",") != "release,postpublish-verify-release,publish-runner-job-image" {
		return fmt.Errorf("postpublication effects require explicit disjoint operations and successful immutable release verification")
	}
	pre, producer, custody, receipt := -1, -1, -1, -1
	for i, step := range w.Jobs["release"].Steps {
		if strings.Contains(step.Run, "gh release edit") || strings.Contains(step.Run, "gh release create") ||
			strings.HasPrefix(step.Uses, "docker/build-push-action@") || strings.HasPrefix(step.Uses, "peter-evans/repository-dispatch@") {
			return fmt.Errorf("draft path must not publish or dispatch")
		}
		switch {
		case step.Name == "Require fresh draft absence immediately before release build":
			pre = i
		case strings.HasPrefix(step.Uses, "goreleaser/goreleaser-action@"):
			if producer >= 0 || step.With["version"] != "v2.20.7" || step.With["args"] != "release --clean" {
				return fmt.Errorf("one pinned GoReleaser draft producer required")
			}
			producer = i
		case step.Name == "Capture exact draft asset custody":
			custody = i
		case strings.HasPrefix(step.Uses, "actions/upload-artifact@"):
			receipt = i
		}
	}
	if pre < 0 || producer != pre+1 || custody <= producer || receipt != custody+1 {
		return fmt.Errorf("draft absence, producer, custody and receipt order differs")
	}
	guard := -1
	for i, step := range image.Steps {
		if step.Name == "Require unused exact image version immediately before publication" {
			guard = i
		}
		if strings.HasPrefix(step.Uses, "docker/build-push-action@") && (guard < 0 || i != guard+1) {
			return fmt.Errorf("image publisher requires immediate exact version absence guard")
		}
	}
	guard = -1
	for i, step := range registry.Steps {
		if step.Name == "Recheck independently approved immutable source image digest" {
			guard = i
		}
		if strings.HasPrefix(step.Uses, "peter-evans/repository-dispatch@") && (guard < 0 || i != guard+1) {
			return fmt.Errorf("registry dispatch requires immediate approved source image check")
		}
	}
	return validateRunnerJobVersionOnlyTags(data)
}

func TestReleasePublicationSeparation(t *testing.T) {
	data, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateReleasePublicationSeparation(data); err != nil {
		t.Fatal(err)
	}
	for name, pair := range map[string][2]string{
		"branch_push":        {"tags:\n      - 'v*'", "branches:\n      - main"},
		"missing_operation":  {"- registry\n", "- other\n"},
		"tag_image":          {"inputs.operation == 'image'", "inputs.operation == 'image' || github.event_name == 'push'"},
		"registry_on_image":  {"inputs.operation == 'registry'", "inputs.operation == 'image'"},
		"skip_verification":  {"needs.postpublish-verify-release.result == 'success'", "needs.postpublish-verify-release.result != 'failure'"},
		"floating_producer":  {"version: 'v2.20.7'", "version: '~>v2'"},
		"no_draft_preflight": {"name: Require fresh draft absence immediately before release build", "name: Missing preflight"},
		"no_image_guard":     {"name: Require unused exact image version immediately before publication", "name: Missing image guard"},
		"no_registry_guard":  {"name: Recheck independently approved immutable source image digest", "name: Missing registry guard"},
		"auto_publish":       {"- name: Capture exact draft asset custody", "- name: Unapproved publication\n        run: gh release edit v1.2.0 --draft=false\n      - name: Capture exact draft asset custody"},
	} {
		t.Run(name, func(t *testing.T) {
			bad := bytes.Replace(data, []byte(pair[0]), []byte(pair[1]), 1)
			if bytes.Equal(data, bad) {
				t.Fatal("mutation did not change workflow")
			}
			if err := validateReleasePublicationSeparation(bad); err == nil {
				t.Fatal("unsafe release publication lifecycle accepted")
			}
		})
	}
}
