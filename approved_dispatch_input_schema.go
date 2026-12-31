package githubplugin

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/GoCodeAlone/workflow-plugin-github/v2/providercontract"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed schemas/github-runner-approved-dispatch-input.schema.json
var approvedDispatchInputSchemaDocument []byte

var (
	approvedDispatchInputSchemaOnce sync.Once
	approvedDispatchInputSchema     *jsonschema.Schema
	approvedDispatchInputSchemaErr  error
)

// ValidateApprovedDispatchRunnerJobInput validates only the separate approved-head
// dispatch schema. It is compatibility validation, not authorization to dispatch.
func ValidateApprovedDispatchRunnerJobInput(input json.RawMessage) error {
	approvedDispatchInputSchemaOnce.Do(func() {
		approvedDispatchInputSchema, approvedDispatchInputSchemaErr = compileEmbeddedSchema(providercontract.GitHubRunnerApprovedDispatchInputSchemaRef, approvedDispatchInputSchemaDocument)
	})
	if approvedDispatchInputSchemaErr != nil {
		return approvedDispatchInputSchemaErr
	}
	var value any
	if err := json.Unmarshal(input, &value); err != nil {
		return fmt.Errorf("decode approved dispatch input: %w", err)
	}
	return approvedDispatchInputSchema.Validate(value)
}

// ValidateEphemeralRunnerJobInputForContract requires an explicitly selected
// catalog contract. No schema falls back to another on failure.
func ValidateEphemeralRunnerJobInputForContract(contractID string, input json.RawMessage) error {
	switch contractID {
	case providercontract.GitHubRunnerContractID:
		return ValidateEphemeralRunnerJobInput(input)
	case providercontract.GitHubRunnerApprovedDispatchContractID:
		return ValidateApprovedDispatchRunnerJobInput(input)
	case providercontract.GitHubRunnerManagedAttachContractID:
		return ValidateManagedAttachRunnerJobInput(input)
	default:
		return fmt.Errorf("unsupported runner provider contract")
	}
}
