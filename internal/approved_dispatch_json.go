package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// approvedDispatchObject preserves root-key presence before typed decoding.
// These protocol roots use lowercase ASCII snake-case keys; do not accept Go's
// case-folded aliases or JSON's last-duplicate-wins interpretation here.
func approvedDispatchObject(input []byte) (map[string]json.RawMessage, bool, error) {
	d := json.NewDecoder(bytes.NewReader(input))
	first, err := d.Token()
	if err != nil || first != json.Delim('{') {
		return nil, false, errors.New("approved dispatch input must be one JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, false, errors.New("approved dispatch input is malformed")
		}
		key, ok := token.(string)
		if !ok || key == "" {
			return nil, false, errors.New("approved dispatch input key is invalid")
		}
		for _, c := range key {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
				return nil, false, errors.New("approved dispatch input key is not canonical")
			}
		}
		if _, exists := fields[key]; exists {
			return nil, false, errors.New("approved dispatch input has a duplicate key")
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return nil, false, errors.New("approved dispatch input is malformed")
		}
		fields[key] = raw
	}
	if last, err := d.Token(); err != nil || last != json.Delim('}') {
		return nil, false, errors.New("approved dispatch input is malformed")
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, false, errors.New("approved dispatch input must contain exactly one JSON object")
	}
	_, hasContract := fields["dispatch_contract"]
	_, hasSHA := fields["approved_dispatch_head_sha"]
	if !hasContract && !hasSHA {
		return fields, false, nil
	}
	var contract, sha, ref string
	if !hasContract || !hasSHA || !approvedDispatchJSONString(fields["dispatch_contract"], &contract) || !approvedDispatchJSONString(fields["approved_dispatch_head_sha"], &sha) || !approvedDispatchJSONString(fields["ref"], &ref) {
		return nil, false, errors.New("approved dispatch tuple must contain nonempty strings")
	}
	if err := validateApprovedDispatchIdentity(contract, sha, ref); err != nil {
		return nil, false, err
	}
	return fields, true, nil
}

func approvedDispatchJSONString(raw json.RawMessage, value *string) bool {
	return len(raw) > 0 && json.Unmarshal(raw, value) == nil && *value != ""
}

func approvedDispatchNoAttachFields(fields map[string]json.RawMessage) error {
	for _, key := range []string{"expected_head_sha", "expected_run_attempt", "expected_runner_group_id", "expected_repository_id", "workflow_run_id", "workflow_job_id"} {
		if _, exists := fields[key]; exists {
			return errors.New("approved dispatch cannot include attachment fields")
		}
	}
	return nil
}

// ValidateApprovedDispatchInputJSON runs before decoding driver input into
// strings, so explicitly supplied null/empty fields cannot become legacy input.
func ValidateApprovedDispatchInputJSON(input json.RawMessage) error {
	fields, protected, err := approvedDispatchObject(input)
	if err != nil || !protected {
		return err
	}
	var mode string
	if !approvedDispatchJSONString(fields["mode"], &mode) || mode != string(EphemeralRunnerJobModeDispatchThenWait) {
		return errors.New("approved dispatch requires dispatch_then_wait")
	}
	return approvedDispatchNoAttachFields(fields)
}

// Decode the same bounded bytes twice: first preserving presence/uniqueness,
// then applying the endpoint's existing typed unknown-field checks.
func decodeApprovedDispatchProviderRequest(w http.ResponseWriter, r *http.Request, value any, jit bool) (bool, error) {
	input, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		return false, err
	}
	fields, protected, err := approvedDispatchObject(input)
	if err != nil {
		return false, err
	}
	if protected {
		if jit {
			if err := approvedDispatchNoAttachFields(fields); err != nil {
				return false, err
			}
		} else {
			var expected, approved string
			if !approvedDispatchJSONString(fields["expected_head_sha"], &expected) || !approvedDispatchJSONString(fields["approved_dispatch_head_sha"], &approved) || expected != approved {
				return false, errors.New("approved dispatch expected SHA conflicts")
			}
		}
	}
	d := json.NewDecoder(bytes.NewReader(input))
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		return false, err
	}
	return protected, nil
}
