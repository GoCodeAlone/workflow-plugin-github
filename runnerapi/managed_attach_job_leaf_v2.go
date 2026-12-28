package runnerapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ManagedQueuedWorkflowContractV2ID identifies the distinct job-leaf compiler
// contract. This primitive does not add a registered provider contract, route,
// discovery/assignment implementation or permission to perform JIT registration.
const ManagedQueuedWorkflowContractV2ID = "github.runner_provider.managed_attach.v2"

const maxManagedJobLeafLabelBytes = 96

// ManagedQueuedWorkflowV2 is intentionally a distinct result type, not an
// alias or embedding of the v1 result. A source pin and slot are correlation
// inputs only; the caller independently authorizes the exact workflow bytes,
// job slot, group, principal, current demand and all external effects.
type ManagedQueuedWorkflowV2 struct {
	RoutingVersion     string
	JobSlot            string
	WorkflowBlobSHA256 string
	Target             QueuedJobTarget
	Spec               ApprovedWorkflowSpec
	RunnerGroupID      int64
	Architecture       string
	RequestDigest      string
}

// CompileManagedQueuedWorkflowInputV2 compiles a single already-selected
// ordinary main-branch job leaf. Existing v1 compilation remains unchanged.
// The exact marker is derived, never accepted as caller-selected authority.
func CompileManagedQueuedWorkflowInputV2(raw []byte) (ManagedQueuedWorkflowV2, error) {
	fail := func() (ManagedQueuedWorkflowV2, error) {
		return ManagedQueuedWorkflowV2{}, ErrManagedQueuedWorkflowInput
	}
	if len(raw) == 0 || len(raw) > 64<<10 || !utf8.Valid(raw) {
		return fail()
	}
	fields, err := approvedInputObject(raw)
	if err != nil || !literalManagedV2FieldNames(raw) {
		return fail()
	}
	// Extract exactly the v2 fields; all remaining fields still pass through
	// the existing strict v1 compiler, including its unknown/null-key checks.
	var version, slot, blobSHA, ref string
	if json.Unmarshal(fields["routing_version"], &version) != nil || version != "v2" ||
		json.Unmarshal(fields["job_slot"], &slot) != nil || !validManagedJobSlot(slot) ||
		json.Unmarshal(fields["workflow_blob_sha256"], &blobSHA) != nil || !validManagedJobBlobSHA(blobSHA) ||
		json.Unmarshal(fields["ref"], &ref) != nil || ref != "refs/heads/main" {
		return fail()
	}
	var repo, run, attempt int64
	if json.Unmarshal(fields["expected_repository_id"], &repo) != nil || repo <= 0 ||
		json.Unmarshal(fields["workflow_run_id"], &run) != nil || run <= 0 ||
		json.Unmarshal(fields["expected_run_attempt"], &attempt) != nil || attempt <= 0 {
		return fail()
	}
	marker := "wfc-job-v2-" + strconv.FormatInt(repo, 10) + "-" + strconv.FormatInt(run, 10) + "-" + strconv.FormatInt(attempt, 10) + "-" + slot
	if len(marker) > maxManagedJobLeafLabelBytes {
		return fail()
	}
	var requested []string
	if json.Unmarshal(fields["required_job_labels"], &requested) != nil || len(requested) != 6 || !exactRunnerObservationLabels(requested, requested) {
		return fail()
	}
	base := make([]string, 0, 5)
	markerCount := 0
	for _, label := range requested {
		if label == marker {
			markerCount++
			continue
		}
		base = append(base, label)
	}
	if markerCount != 1 || len(base) != 5 {
		return fail()
	}
	// Do not re-decode the raw v2 body into v1 or allow alternate-case v2
	// fields. Remove only the exact known fields and project only the validated
	// base labels; the full source identity remains in the v2 result/digest.
	delete(fields, "routing_version")
	delete(fields, "job_slot")
	delete(fields, "workflow_blob_sha256")
	baseRaw, err := json.Marshal(base)
	if err != nil {
		return fail()
	}
	fields["required_job_labels"] = baseRaw
	v1Raw, err := json.Marshal(fields)
	if err != nil {
		return fail()
	}
	v1, err := CompileManagedQueuedWorkflowInput(v1Raw)
	if err != nil || len(v1.Target.Labels) != 5 || len(v1.Spec.Labels) != 6 {
		return fail()
	}
	// v1 permits a subset, whereas v2 must contain the complete derived base
	// inventory (the registration-only name is never a requested job label).
	expectedBase := make([]string, 0, 5)
	for _, label := range v1.Spec.Labels {
		if label != v1.Spec.RunnerName {
			expectedBase = append(expectedBase, label)
		}
	}
	if !exactRunnerObservationLabels(expectedBase, base) {
		return fail()
	}
	v1.Target.Labels = append(v1.Target.Labels, marker)
	slices.Sort(v1.Target.Labels)
	v1.Spec.Labels = append(v1.Spec.Labels, marker)
	if !exactRunnerObservationLabels(v1.Target.Labels, requested) || !exactRunnerObservationLabels(v1.Spec.Labels, v1.Spec.Labels) {
		return fail()
	}
	compiled := ManagedQueuedWorkflowV2{RoutingVersion: version, JobSlot: slot, WorkflowBlobSHA256: blobSHA, Target: v1.Target, Spec: v1.Spec, RunnerGroupID: v1.RunnerGroupID, Architecture: v1.Architecture}
	identity, err := json.Marshal(compiled)
	if err != nil {
		return fail()
	}
	digest := sha256.Sum256(append([]byte(ManagedQueuedWorkflowContractV2ID+"\x00"), identity...))
	compiled.RequestDigest = hex.EncodeToString(digest[:])
	return compiled, nil
}

func validManagedJobSlot(slot string) bool {
	if len(slot) == 0 || len(slot) > 32 {
		return false
	}
	for i, c := range []byte(slot) {
		if c >= 'a' && c <= 'z' {
			continue
		}
		if i > 0 && ((c >= '0' && c <= '9') || c == '-') {
			continue
		}
		return false
	}
	return true
}

func validManagedJobBlobSHA(digest string) bool {
	if len(digest) != 64 || digest != strings.ToLower(digest) {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

// approvedInputObject already establishes one bounded strict object and
// rejects duplicate decoded names. JSON Token normalizes escape spellings;
// this separate v2-only check proves the exact literal raw key tokens for
// the three new fields without altering any v1 decoding behavior.
func literalManagedV2FieldNames(raw []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	for decoder.More() {
		start := decoder.InputOffset()
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return false
		}
		switch key {
		case "routing_version", "job_slot", "workflow_blob_sha256":
			spelling := bytes.TrimSpace(raw[start:decoder.InputOffset()])
			// The decoder may start immediately after the previous value, before
			// the single delimiter separating object members.
			spelling = bytes.TrimSpace(bytes.TrimPrefix(spelling, []byte(",")))
			if !bytes.Equal(spelling, []byte(strconv.Quote(key))) {
				return false
			}
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return false
		}
	}
	return true
}
