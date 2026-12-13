package providercontract

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"testing/fstest"
)

// Catalog custody/selection tests do not prove installed Compute admission.
func TestApprovedDispatchCatalogCoexistsWithReleasedV1(t *testing.T) {
	current := releasedCatalogFS(t)
	frozenDigests := map[string]string{
		GitHubRunnerContractPath:    "c84118cb607e87397208ff6dae7edce9635cd05993541244ed363455bd666299",
		GitHubRunnerInputSchemaPath: "82e9c1c2d953c7aa8842201a65ff026502550768921c12c3b12003cf16cd451e",
	}
	for _, path := range []string{GitHubRunnerContractPath, GitHubRunnerInputSchemaPath} {
		old, err := os.ReadFile(filepath.Join("testdata", "approved_dispatch_v1", filepath.Base(path)))
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(old)
		if hex.EncodeToString(digest[:]) != frozenDigests[path] {
			t.Fatalf("released v1 fixture identity changed: %s", path)
		}
		if !bytes.Equal(old, current[path].Data) {
			t.Fatalf("released v1 bytes changed: %s", path)
		}
	}
	oldCatalog, err := os.ReadFile(filepath.Join("testdata", "approved_dispatch_v1", CatalogPath))
	if err != nil {
		t.Fatal(err)
	}
	var old Catalog
	if err := json.Unmarshal(oldCatalog, &old); err != nil {
		t.Fatal(err)
	}
	catalog, err := LoadCatalog(current)
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Contracts) != 2 || !reflect.DeepEqual(catalog.Contracts[0], old.Contracts[0]) {
		t.Fatal("released catalog entry changed or coexistence entry missing")
	}
	want := ContractRef{ID: GitHubRunnerApprovedDispatchContractID, Path: GitHubRunnerApprovedDispatchContractPath,
		Schemas: []SchemaRef{{Ref: GitHubRunnerConfigSchemaRef, Path: GitHubRunnerConfigSchemaPath},
			{Ref: GitHubRunnerApprovedDispatchInputSchemaRef, Path: GitHubRunnerApprovedDispatchInputSchemaPath},
			{Ref: GitHubRunnerOutputSchemaRef, Path: GitHubRunnerOutputSchemaPath}}}
	if !reflect.DeepEqual(catalog.Contracts[1], want) {
		t.Fatal("approved contract tuple drifted")
	}
	// Existing v1 consumers can still load exactly their old catalog and assets.
	oldFS := cloneApprovedCatalog(current)
	oldFS[CatalogPath] = &fstest.MapFile{Data: oldCatalog, Mode: 0600}
	delete(oldFS, GitHubRunnerApprovedDispatchContractPath)
	delete(oldFS, GitHubRunnerApprovedDispatchInputSchemaPath)
	if _, err := LoadCatalog(oldFS); err != nil {
		t.Fatalf("old tuple: %v", err)
	}
	for _, path := range []string{GitHubRunnerApprovedDispatchContractPath, GitHubRunnerApprovedDispatchInputSchemaPath} {
		t.Run("missing-"+filepath.Base(path), func(t *testing.T) {
			incomplete := cloneApprovedCatalog(current)
			delete(incomplete, path)
			if _, err := LoadCatalog(incomplete); err == nil {
				t.Fatal("incomplete catalog accepted")
			}
		})
	}
	for _, path := range []string{GitHubRunnerInputSchemaPath, GitHubRunnerApprovedDispatchInputSchemaPath} {
		t.Run("drift-"+filepath.Base(path), func(t *testing.T) {
			drift := cloneApprovedCatalog(current)
			drift[path].Data = append(drift[path].Data, '\n')
			if _, err := LoadCatalog(drift); err == nil {
				t.Fatal("schema drift accepted")
			}
		})
	}
	mixed := cloneApprovedCatalog(current)
	mixed[GitHubRunnerApprovedDispatchInputSchemaPath].Data = append([]byte(nil), current[GitHubRunnerInputSchemaPath].Data...)
	if _, err := LoadCatalog(mixed); err == nil {
		t.Fatal("v1 schema accepted as approved schema")
	}
}

func cloneApprovedCatalog(input fstest.MapFS) fstest.MapFS {
	output := fstest.MapFS{}
	for path, file := range input {
		output[path] = &fstest.MapFile{Data: append([]byte(nil), file.Data...), Mode: 0600}
	}
	return output
}
