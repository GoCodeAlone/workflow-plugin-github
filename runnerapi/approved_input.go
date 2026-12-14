package runnerapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"
)

var ErrApprovedInput = errors.New("approved workflow input refused")

// ApprovedWorkflowSpec retains constraints the worker must enforce locally.
type ApprovedWorkflowSpec struct {
	WorkerID            string
	TaskID              string
	Organization        string
	RunnerName          string
	RunnerGroup         string
	Labels              []string
	ArtifactPaths       []string
	TimeoutSeconds      int
	RequiredRuntimeCaps []string
}

type approvedInput struct {
	Mode                    string            `json:"mode"`
	Environment             string            `json:"environment"`
	OS                      string            `json:"os"`
	WorkerID                string            `json:"worker_id"`
	TaskID                  string            `json:"task_id"`
	Organization            string            `json:"organization"`
	Repository              string            `json:"repository"`
	Workflow                string            `json:"workflow"`
	Ref                     string            `json:"ref"`
	WorkflowInputs          map[string]string `json:"workflow_inputs"`
	ArtifactPaths           []string          `json:"artifact_paths"`
	RunnerGroup             string            `json:"runner_group"`
	RequirePreflight        bool              `json:"require_preflight"`
	TimeoutSeconds          int               `json:"timeout_seconds"`
	RequiredRuntimeCaps     []string          `json:"required_runtime_caps"`
	DispatchContract        string            `json:"dispatch_contract"`
	ApprovedDispatchHeadSHA string            `json:"approved_dispatch_head_sha"`
}

var (
	approvedEnvironment  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	approvedOrganization = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$`)
	approvedRepository   = regexp.MustCompile(`^[^/\s]+/[^/\s]+$`)
	approvedInputKey     = regexp.MustCompile(`^[a-z0-9_-]{1,100}$`)
	approvedArtifactPath = regexp.MustCompile(`^[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*$`)
)

// CompileApprovedWorkflowInput accepts the released approved-dispatch schema.
// resolvedPath must come from trusted preflight for this repository/workflow.
// Numeric workflow identifiers remain strings; they are not filenames.
// No credentials, network operation, or durable authority is supplied here.
func CompileApprovedWorkflowInput(
	raw []byte, resolvedPath string,
) (ApprovedWorkflowTarget, ApprovedWorkflowSpec, error) {
	fail := func() (ApprovedWorkflowTarget, ApprovedWorkflowSpec, error) {
		return ApprovedWorkflowTarget{}, ApprovedWorkflowSpec{}, ErrApprovedInput
	}
	if len(raw) == 0 || len(raw) > 64<<10 || !utf8.Valid(raw) ||
		!strings.HasPrefix(resolvedPath, ".github/workflows/") ||
		path.Clean(resolvedPath) != resolvedPath ||
		(!strings.HasSuffix(resolvedPath, ".yml") && !strings.HasSuffix(resolvedPath, ".yaml")) {
		return fail()
	}
	fields, err := approvedInputObject(raw)
	if err != nil {
		return fail()
	}
	required := []string{
		"mode", "environment", "os", "worker_id", "task_id", "organization",
		"repository", "workflow", "ref", "runner_group", "require_preflight",
		"dispatch_contract", "approved_dispatch_head_sha",
	}
	allowed := make(map[string]bool)
	for _, key := range required {
		allowed[key] = true
		if _, exists := fields[key]; !exists {
			return fail()
		}
	}
	for _, key := range []string{
		"workflow_inputs", "artifact_paths", "timeout_seconds", "required_runtime_caps",
	} {
		allowed[key] = true
	}
	for key, value := range fields {
		// Exact keys prevent encoding/json's case-insensitive struct aliases.
		if !allowed[key] || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return fail()
		}
	}
	var input approvedInput
	if json.Unmarshal(raw, &input) != nil {
		return fail()
	}
	if input.Mode != "dispatch_then_wait" || input.OS != "linux" ||
		!input.RequirePreflight ||
		validateApprovedDispatchIdentity(
			input.DispatchContract, input.ApprovedDispatchHeadSHA, input.Ref,
		) != nil ||
		!approvedEnvironment.MatchString(input.Environment) ||
		!approvedOrganization.MatchString(input.Organization) ||
		!approvedRepository.MatchString(input.Repository) ||
		!approvedStringLength(input.WorkerID, 1, 256) ||
		!approvedStringLength(input.TaskID, 1, 256) ||
		!approvedStringLength(input.Workflow, 1, 256) ||
		strings.TrimSpace(input.Workflow) != input.Workflow ||
		!approvedStringLength(input.RunnerGroup, 1, 100) ||
		strings.TrimSpace(input.RunnerGroup) == "" ||
		input.TimeoutSeconds < 0 || input.TimeoutSeconds > 21600 {
		return fail()
	}
	owner, _, _, err := parseRepository(input.Repository)
	if err != nil || !strings.EqualFold(owner, input.Organization) {
		return fail()
	}
	if !approvedUniqueStrings(input.ArtifactPaths, 64, 1, 1024) ||
		!approvedUniqueStrings(input.RequiredRuntimeCaps, 64, 1, 128) {
		return fail()
	}
	for _, artifact := range input.ArtifactPaths {
		if !approvedArtifactPath.MatchString(artifact) {
			return fail()
		}
		for _, part := range strings.Split(artifact, "/") {
			if part == "." || part == ".." {
				return fail()
			}
		}
	}

	// Parse the nested object explicitly: json.Unmarshal alone loses duplicates.
	inputs := make(map[string]string)
	if rawInputs, exists := fields["workflow_inputs"]; exists {
		values, err := approvedInputObject(rawInputs)
		if err != nil || len(values) > 22 {
			return fail()
		}
		for key, rawValue := range values {
			var value *string
			if !approvedInputKey.MatchString(key) ||
				json.Unmarshal(rawValue, &value) != nil || value == nil ||
				!approvedStringLength(*value, 0, 65535) {
				return fail()
			}
			inputs[key] = *value
		}
	}

	worker, task := approvedShortID(input.WorkerID), approvedShortID(input.TaskID)
	if worker == "" || task == "" {
		return fail()
	}
	environment := strings.ToLower(strings.TrimSpace(input.Environment))
	name := "wfc-" + environment + "-ghp-linux-" + worker + "-" + task
	spec := ApprovedWorkflowSpec{
		WorkerID: input.WorkerID, TaskID: input.TaskID,
		Organization:        input.Organization,
		RunnerName:          name,
		RunnerGroup:         strings.TrimSpace(input.RunnerGroup),
		ArtifactPaths:       append([]string(nil), input.ArtifactPaths...),
		TimeoutSeconds:      input.TimeoutSeconds,
		RequiredRuntimeCaps: append([]string(nil), input.RequiredRuntimeCaps...),
		Labels: []string{
			"self-hosted", "linux", name,
			"wfc-ghp-" + environment, "wfc-ghp-ephemeral",
		},
	}
	labels, err := json.Marshal(spec.Labels)
	if err != nil {
		return fail()
	}
	// Schema-valid input keys are already canonical. These exact assignments
	// preserve workflowDispatchInputs behavior, including overriding user values.
	inputs["runner_profile"] = "provider"
	inputs["allow_github_hosted_fallback"] = "false"
	inputs["runner_labels_json"] = string(labels)
	encodedInputs, err := json.Marshal(inputs)
	if err != nil || len(inputs) > 25 || len(encodedInputs) > 65535 {
		return fail()
	}
	return ApprovedWorkflowTarget{
		Repository:           input.Repository,
		Workflow:             input.Workflow,
		Ref:                  input.Ref,
		ExpectedWorkflowPath: resolvedPath,
		Contract:             input.DispatchContract,
		ApprovedSHA:          input.ApprovedDispatchHeadSHA,
		Inputs:               inputs,
	}, spec, nil
}

func approvedInputObject(raw []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return nil, ErrApprovedInput
	}
	fields := make(map[string]json.RawMessage)
	for d.More() {
		token, err = d.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, ErrApprovedInput
		}
		if _, duplicate := fields[key]; duplicate {
			return nil, ErrApprovedInput
		}
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, ErrApprovedInput
		}
		fields[key] = value
	}
	token, err = d.Token()
	if err != nil || token != json.Delim('}') ||
		d.Decode(new(any)) != io.EOF {
		return nil, ErrApprovedInput
	}
	return fields, nil
}

func approvedStringLength(value string, minimum, maximum int) bool {
	n := utf8.RuneCountInString(value)
	return n >= minimum && n <= maximum
}

func approvedUniqueStrings(values []string, maximum, minLength, maxLength int) bool {
	if len(values) > maximum {
		return false
	}
	seen := make(map[string]bool)
	for _, value := range values {
		if !approvedStringLength(value, minLength, maxLength) || seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}

// Extracted unchanged in behavior from shortEphemeralID.
func approvedShortID(value string) string {
	canonical := strings.ToLower(strings.TrimSpace(value))
	if canonical == "" {
		return ""
	}
	var safe strings.Builder
	for _, r := range canonical {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			safe.WriteRune(r)
		}
	}
	token := safe.String()
	if token == "" {
		return ""
	}
	if len(token) <= 8 && token == canonical {
		return token
	}
	sum := sha256.Sum256([]byte(canonical))
	tail := token
	if len(tail) > 6 {
		tail = tail[len(tail)-6:]
	}
	return tail + hex.EncodeToString(sum[:])[:6]
}
