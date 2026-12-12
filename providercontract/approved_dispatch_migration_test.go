package providercontract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
)

// This is catalog custody/migration coverage, not a deployed Compute admission
// test. Both immutable input tuples must remain distinguishable during repin.
func TestApprovedDispatchCatalogCoordinatedRepin(t *testing.T) {
	paths := []string{CatalogPath, GitHubRunnerContractPath, GitHubRunnerInputSchemaPath, GitHubRunnerConfigSchemaPath, GitHubRunnerOutputSchemaPath}
	current := fstest.MapFS{}
	for _, p := range paths {
		b, e := os.ReadFile(filepath.Join("..", p))
		if e != nil {
			t.Fatal(e)
		}
		current[p] = &fstest.MapFile{Data: b, Mode: 0600}
	}
	clone := func(in fstest.MapFS) fstest.MapFS {
		out := fstest.MapFS{}
		for k, v := range in {
			out[k] = &fstest.MapFile{Data: append([]byte(nil), v.Data...), Mode: 0600}
		}
		return out
	}
	old := clone(current)
	for _, p := range []string{CatalogPath, GitHubRunnerContractPath, GitHubRunnerInputSchemaPath} {
		b, e := os.ReadFile(filepath.Join("testdata", "approved_dispatch_v1", filepath.Base(p)))
		if e != nil {
			t.Fatal(e)
		}
		old[p] = &fstest.MapFile{Data: b, Mode: 0600}
	}
	oldDigest := sha256.Sum256(old[GitHubRunnerInputSchemaPath].Data)
	if hex.EncodeToString(oldDigest[:]) != "82e9c1c2d953c7aa8842201a65ff026502550768921c12c3b12003cf16cd451e" {
		t.Fatal("old immutable schema changed")
	}
	newDigest := sha256.Sum256(current[GitHubRunnerInputSchemaPath].Data)
	if oldDigest == newDigest {
		t.Fatal("repin must not reinterpret old digest")
	}
	for name, assets := range map[string]fstest.MapFS{"old-pin": old, "new-pin": current} {
		t.Run(name, func(t *testing.T) {
			catalog, err := LoadCatalog(assets)
			if err != nil {
				t.Fatal(err)
			}
			b, err := json.Marshal(catalog)
			if err != nil {
				t.Fatal(err)
			}
			roundtrip := clone(assets)
			roundtrip[CatalogPath] = &fstest.MapFile{Data: b, Mode: 0600}
			if _, err := LoadCatalog(roundtrip); err != nil {
				t.Fatalf("catalog round trip: %v", err)
			}
		})
	}
	for _, path := range []string{CatalogPath, GitHubRunnerContractPath, GitHubRunnerInputSchemaPath} {
		t.Run("partial-"+path, func(t *testing.T) {
			mixed := clone(current)
			mixed[path] = old[path]
			if _, err := LoadCatalog(mixed); err == nil {
				t.Fatal("partially updated catalog admitted")
			}
			mixed = clone(old)
			mixed[path] = current[path]
			if _, err := LoadCatalog(mixed); err == nil {
				t.Fatal("old pin accepted partial new tuple")
			}
		})
	}
}
