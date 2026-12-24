package providercontract

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// This runs only the exact contract copy/render hooks in an owned fixture.
// It checks recipe membership, not a GoReleaser build or installed pins.
func TestApprovedDispatchReleaseContractAssets(t *testing.T) {
	raw, err := os.ReadFile("../.goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var recipe struct {
		Before struct {
			Hooks []string `yaml:"hooks"`
		} `yaml:"before"`
		Archives []struct {
			ID    string `yaml:"id"`
			Files []any  `yaml:"files"`
		} `yaml:"archives"`
	}
	if err := yaml.Unmarshal(raw, &recipe); err != nil {
		t.Fatal(err)
	}
	var files []any
	for _, archive := range recipe.Archives {
		if archive.ID == "workflow-plugin-github" {
			if files != nil {
				t.Fatal("duplicate provider archive")
			}
			files = archive.Files
		}
	}
	if files == nil {
		t.Fatal("provider archive absent")
	}
	catalog, err := LoadCatalog(os.DirFS(".."))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{CatalogPath: CatalogPath}
	for _, contract := range catalog.Contracts {
		want[contract.Path] = "{{ .Env.GORELEASER_RENDER_DIR }}/" + contract.Path
		for _, schema := range contract.Schemas {
			want[schema.Path] = schema.Path
		}
	}
	seen := map[string]int{}
	for _, file := range files {
		var source, dest string
		switch v := file.(type) {
		case string:
			source, dest = v, v
		case map[string]any:
			source, _ = v["src"].(string)
			dest, _ = v["dst"].(string)
		default:
			t.Fatalf("unsupported archive file entry %T", file)
		}
		if expected, ok := want[dest]; ok {
			if source != expected {
				t.Fatalf("archive source mismatch for %s", dest)
			}
			seen[dest]++
		}
	}
	for path := range want {
		if seen[path] != 1 {
			t.Fatalf("archive membership %s: %d", path, seen[path])
		}
	}
	var hooks []string
	for _, path := range []string{GitHubRunnerContractPath, GitHubRunnerApprovedDispatchContractPath, GitHubRunnerManagedAttachContractPath} {
		expected := []string{
			`cp ` + path + ` "{{ .Env.GORELEASER_RENDER_DIR }}/` + path + `"`,
			`sed -i.bak 's/"version": "v.*"/"version": "v{{ .Version }}"/' "{{ .Env.GORELEASER_RENDER_DIR }}/` + path + `" && rm -f "{{ .Env.GORELEASER_RENDER_DIR }}/` + path + `.bak"`,
		}
		for _, hook := range expected {
			count := 0
			for _, actual := range recipe.Before.Hooks {
				if actual == hook {
					count++
					hooks = append(hooks, actual)
				}
			}
			if count != 1 {
				t.Fatalf("missing/duplicate contract render hook for %s", path)
			}
		}
	}
	if runtime.GOOS == "windows" {
		t.Skip("POSIX release hooks unavailable; archive membership checked")
	}
	root, render := t.TempDir(), t.TempDir()
	assets := releasedCatalogFS(t)
	writeReleasedCatalogFS(t, root, assets)
	writeReleasedCatalogFS(t, render, assets)
	for _, hook := range hooks {
		hook = strings.ReplaceAll(hook, "{{ .Env.GORELEASER_RENDER_DIR }}", render)
		hook = strings.ReplaceAll(hook, "{{ .Version }}", "9.8.7")
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		cmd := exec.CommandContext(ctx, "sh", "-c", hook)
		cmd.Dir = root
		output, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("owned contract render: %v: %s", err, output)
		}
	}
	if _, err := LoadCatalog(os.DirFS(render)); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{GitHubRunnerContractPath, GitHubRunnerApprovedDispatchContractPath, GitHubRunnerManagedAttachContractPath} {
		raw, err := os.ReadFile(filepath.Join(render, path))
		if err != nil {
			t.Fatal(err)
		}
		var value map[string]any
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		if value["version"] != "v9.8.7" {
			t.Fatalf("unrendered version in %s", path)
		}
		if _, err := os.Stat(filepath.Join(render, path+".bak")); !os.IsNotExist(err) {
			t.Fatalf("render left backup: %v", err)
		}
	}
}
