package githubplugin

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"sync"

	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/providercontract"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed schemas/github-runner-managed-attach-input.schema.json
var managedAttachInputSchemaDocument []byte

var (
	managedAttachInputSchemaOnce sync.Once
	managedAttachInputSchema     *jsonschema.Schema
	managedAttachInputSchemaErr  error
)

// ValidateManagedAttachRunnerJobInput validates the explicit managed-attach
// schema and exact shared compiler. It grants no authority or reservation.
func ValidateManagedAttachRunnerJobInput(input json.RawMessage) error {
	if _, err := runnerapi.CompileManagedQueuedWorkflowInput(input); err != nil {
		return err
	}
	managedAttachInputSchemaOnce.Do(func() {
		managedAttachInputSchema, managedAttachInputSchemaErr = compileEmbeddedSchema(providercontract.GitHubRunnerManagedAttachInputSchemaRef, managedAttachInputSchemaDocument)
	})
	if managedAttachInputSchemaErr != nil {
		return managedAttachInputSchemaErr
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(input))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil || managedAttachInputSchema.Validate(value) != nil {
		return runnerapi.ErrManagedQueuedWorkflowInput
	}
	return nil
}
