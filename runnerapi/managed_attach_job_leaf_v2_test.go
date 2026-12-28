package runnerapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// The exact expected-RED fixture called the existing compiler. Wire only
// this adapter to the distinct v2 implementation; v1 controls stay unchanged.
func compileJobLeafV2Fixture(raw []byte) (ManagedQueuedWorkflowV2, error) {
	return CompileManagedQueuedWorkflowInputV2(raw)
}

// Synthetic public fixture: ordinary non-matrix job slots, no real repository,
// credential, workflow, worker, installation, or private source identifiers.
func jobLeafV2Fixture(slot, marker string) map[string]any {
	in := managedAttachFixture()
	in["routing_version"] = "v2"
	in["job_slot"] = slot
	in["workflow_blob_sha256"] = strings.Repeat("b", 64)
	in["required_job_labels"] = []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral", marker}
	return in
}

func jobLeafV2Raw(t *testing.T, in map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func requireJobLeafV2(t *testing.T, raw []byte, marker, event string, repo, run, attempt, job int64) ManagedQueuedWorkflowV2 {
	t.Helper()
	got, err := compileJobLeafV2Fixture(raw)
	if err != nil {
		t.Fatalf("ordinary v2 job leaf refused: %v", err)
	}
	var input struct {
		RoutingVersion     string `json:"routing_version"`
		JobSlot            string `json:"job_slot"`
		WorkflowBlobSHA256 string `json:"workflow_blob_sha256"`
	}
	if json.Unmarshal(raw, &input) != nil || got.RoutingVersion != "v2" || got.RoutingVersion != input.RoutingVersion || got.JobSlot != input.JobSlot || got.WorkflowBlobSHA256 != input.WorkflowBlobSHA256 {
		t.Fatal("compiled v2 source/slot/version missing")
	}
	if got.Target.RepositoryID != repo || got.Target.RunID != run || got.Target.Attempt != attempt || got.Target.JobID != job || got.Target.Event != event || got.Target.Ref != "refs/heads/main" || got.Target.WorkflowPath != ".github/workflows/ci.yml" || got.RunnerGroupID != 50 || got.Spec.RunnerGroup != "approved" || got.Architecture != "amd64" || len(got.RequestDigest) != 64 {
		t.Fatal("compiled leaf lost exact target identity")
	}
	want := []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral", marker}
	if !exactRunnerObservationLabels(got.Target.Labels, want) {
		t.Fatal("compiled target labels differ from reviewed job labels")
	}
	if got.Spec.RunnerName == "" || len(got.Spec.Labels) != 7 || !exactRunnerObservationLabels(got.Spec.Labels, append(want, got.Spec.RunnerName)) {
		t.Fatal("registration must preserve legacy labels plus exactly one leaf marker")
	}
	// Base labels follow the scheduler's case-insensitive matching rule, but
	// the deterministic route marker must be the literal canonical spelling.
	for _, labels := range [][]string{got.Target.Labels, got.Spec.Labels} {
		count := 0
		for _, label := range labels {
			if label == marker {
				count++
			}
		}
		if count != 1 {
			t.Fatal("compiled marker is not exactly one literal canonical label")
		}
	}
	return got
}

func TestManagedJobLeafV2OrdinaryMainSlots(t *testing.T) {
	for _, tc := range []struct {
		slot, marker string
		job          int64
	}{
		{"build", "wfc-job-v2-10-30-2-build", 40},
		{"test", "wfc-job-v2-10-30-2-test", 41},
		{"validate", "wfc-job-v2-10-30-2-validate", 42},
		{"migration", "wfc-job-v2-10-30-2-migration", 43},
	} {
		t.Run(tc.slot, func(t *testing.T) {
			in := jobLeafV2Fixture(tc.slot, tc.marker)
			in["workflow_job_id"] = tc.job
			requireJobLeafV2(t, jobLeafV2Raw(t, in), tc.marker, "push", 10, 30, 2, tc.job)
		})
	}
}

func TestManagedJobLeafV2ExactIdentityAndV1Isolation(t *testing.T) {
	baseline := jobLeafV2Fixture("build", "wfc-job-v2-10-30-2-build")
	raw := jobLeafV2Raw(t, baseline)
	// Independent v1 control: the old contract must NEVER accept this shape.
	if got, err := CompileManagedQueuedWorkflowInput(raw); !errors.Is(err, ErrManagedQueuedWorkflowInput) || !reflect.DeepEqual(got, ManagedQueuedWorkflow{}) {
		t.Fatal("v1 accepted a v2 request or returned partially compiled scope")
	}
	old, err := CompileManagedQueuedWorkflowInput(jobLeafV2Raw(t, managedAttachFixture()))
	if err != nil || len(old.Spec.Labels) != 6 {
		t.Fatal("v1 control changed")
	}
	t.Run("baseline", func(t *testing.T) {
		got := requireJobLeafV2(t, raw, "wfc-job-v2-10-30-2-build", "push", 10, 30, 2, 40)
		// Different input shapes make this only a nonidentity control, not an
		// independent proof of domain separation. Fixed digest vectors follow.
		if got.RequestDigest == old.RequestDigest {
			t.Fatal("distinct v1 and v2 requests share a digest")
		}
	})
	for _, tc := range []struct {
		name, key               string
		value                   any
		marker, event           string
		repo, run, attempt, job int64
	}{
		{"repository", "expected_repository_id", int64(11), "wfc-job-v2-11-30-2-build", "push", 11, 30, 2, 40},
		{"run", "workflow_run_id", int64(31), "wfc-job-v2-10-31-2-build", "push", 10, 31, 2, 40},
		{"attempt", "expected_run_attempt", int64(3), "wfc-job-v2-10-30-3-build", "push", 10, 30, 3, 40},
		{"job", "workflow_job_id", int64(41), "wfc-job-v2-10-30-2-build", "push", 10, 30, 2, 41},
		{"workflow-bytes", "workflow_blob_sha256", strings.Repeat("c", 64), "wfc-job-v2-10-30-2-build", "push", 10, 30, 2, 40},
		{"dispatch", "event", "workflow_dispatch", "wfc-job-v2-10-30-2-build", "workflow_dispatch", 10, 30, 2, 40},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := jobLeafV2Fixture("build", tc.marker)
			in[tc.key] = tc.value
			// Compile the variant first so every prospective leaf independently
			// reaches the existing compiler during the expected-RED baseline.
			next := requireJobLeafV2(t, jobLeafV2Raw(t, in), tc.marker, tc.event, tc.repo, tc.run, tc.attempt, tc.job)
			got := requireJobLeafV2(t, raw, "wfc-job-v2-10-30-2-build", "push", 10, 30, 2, 40)
			if next.RequestDigest == got.RequestDigest {
				t.Fatal("changed exact admission identity not bound to digest")
			}
		})
	}
}

func TestManagedJobLeafV2Refusals(t *testing.T) {
	// Negative cases are intentionally not evidence until the positive roots
	// pass the real reviewed v2 compiler: the legacy compiler rejects all v2.
	marker := "wfc-job-v2-10-30-2-build"
	for _, tc := range []struct {
		name, key string
		value     any
	}{
		{"version", "routing_version", "v1"}, {"null-version", "routing_version", nil},
		{"slot-empty", "job_slot", ""}, {"slot-case", "job_slot", "Build"}, {"slot-expression", "job_slot", "${{ matrix.os }}"}, {"slot-alias", "job_slot", "build/other"}, {"slot-long", "job_slot", strings.Repeat("b", 33)},
		{"source-digest", "workflow_blob_sha256", strings.Repeat("B", 64)}, {"source-null", "workflow_blob_sha256", nil},
		{"repo-marker-mismatch", "expected_repository_id", int64(11)}, {"run-marker-mismatch", "workflow_run_id", int64(31)}, {"attempt-marker-mismatch", "expected_run_attempt", int64(3)}, {"slot-marker-mismatch", "job_slot", "test"},
		{"group", "expected_runner_group_id", int64(0)}, {"other-ref", "ref", "refs/heads/feature"}, {"pr-separate", "event", "pull_request"}, {"pr-target", "event", "pull_request_target"},
		{"marker-missing", "required_job_labels", []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}},
		{"marker-only", "required_job_labels", []string{marker}},
		{"marker-case-alias", "required_job_labels", []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral", strings.ToUpper(marker)}},
		{"marker-duplicate", "required_job_labels", []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral", marker, strings.ToUpper(marker)}},
		{"second-marker", "required_job_labels", []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral", marker, "wfc-job-v2-10-30-2-test"}},
		{"arbitrary-label", "required_job_labels", []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral", marker, "extra"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := jobLeafV2Fixture("build", marker)
			in[tc.key] = tc.value
			got, err := compileJobLeafV2Fixture(jobLeafV2Raw(t, in))
			if !errors.Is(err, ErrManagedQueuedWorkflowInput) || !reflect.DeepEqual(got, ManagedQueuedWorkflowV2{}) {
				t.Fatal("invalid v2 leaf produced authority")
			}
		})
	}
	for _, field := range []string{"routing_version", "job_slot", "workflow_blob_sha256"} {
		t.Run("missing-"+field, func(t *testing.T) {
			in := jobLeafV2Fixture("build", marker)
			delete(in, field)
			got, err := compileJobLeafV2Fixture(jobLeafV2Raw(t, in))
			if !errors.Is(err, ErrManagedQueuedWorkflowInput) || !reflect.DeepEqual(got, ManagedQueuedWorkflowV2{}) {
				t.Fatal("missing v2 field accepted")
			}
		})
	}
	raw := jobLeafV2Raw(t, jobLeafV2Fixture("build", marker))
	for _, tc := range []struct{ name, tail string }{
		{"duplicate", `,"job_slot":"build"}`}, {"escaped-duplicate", `,"job_\u0073lot":"build"}`}, {"case-alias", `,"Job_Slot":"build"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutated := append(bytes.Clone(raw[:len(raw)-1]), []byte(tc.tail)...)
			got, err := compileJobLeafV2Fixture(mutated)
			if !errors.Is(err, ErrManagedQueuedWorkflowInput) || !reflect.DeepEqual(got, ManagedQueuedWorkflowV2{}) {
				t.Fatal("ambiguous v2 leaf accepted")
			}
		})
	}
}

// Fixed literal digests independently calculated from the canonical JSON field
// order and explicit NUL-separated domain, not the production digest helper.
func TestManagedJobLeafV2FixedDigestDomains(t *testing.T) {
	old := managedAttachFixture()
	old["worker_id"], old["task_id"] = "worker", "task"
	old["required_job_labels"] = []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"}
	v1, err := CompileManagedQueuedWorkflowInput(jobLeafV2Raw(t, old))
	if err != nil || v1.RequestDigest != "b66c00020d824607041dbe1bedc711be4d017e6a0f41c70cde76182e34dbe07b" {
		t.Fatalf("v1 fixed vector changed: %v", err)
	}
	in := jobLeafV2Fixture("build", "wfc-job-v2-10-30-2-build")
	in["worker_id"], in["task_id"] = "worker", "task"
	got := requireJobLeafV2(t, jobLeafV2Raw(t, in), "wfc-job-v2-10-30-2-build", "push", 10, 30, 2, 40)
	if got.RequestDigest != "127de20d7238edb88b09e1d24de137686c6bfe6beac737077d64f37eb2667b9c" {
		t.Fatal("v2 fixed vector changed")
	}
	// Wrong v1 domain over identical v2 identity has a distinct independently
	// computed digest, not merely different input labels.
	if got.RequestDigest == "6831c541d75bd348edb32605205ef3890e91d0791ec04baabd8a5078101d5c83" {
		t.Fatal("wrong digest domain")
	}
	in["required_job_labels"] = []string{"wfc-job-v2-10-30-2-build", "X64", "WFC-GHP-EPHEMERAL", "Linux", "SELF-HOSTED", "WFC-GHP-STAGING"}
	alternate := requireJobLeafV2(t, jobLeafV2Raw(t, in), "wfc-job-v2-10-30-2-build", "push", 10, 30, 2, 40)
	if alternate.RequestDigest != got.RequestDigest {
		t.Fatal("canonical base-label case/order changed v2 identity")
	}
}

func TestManagedJobLeafV2MarkerBound(t *testing.T) {
	// Prefix 11 + three 19-digit positive integers + three separators + slot.
	// The proposed local 96-byte limit is not a claim about the upstream API.
	for _, tc := range []struct {
		name, slot string
		valid      bool
	}{
		{"limit", strings.Repeat("s", 25), true},
		{"one-over", strings.Repeat("s", 26), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := "wfc-job-v2-9223372036854775807-9223372036854775807-9223372036854775807-" + tc.slot
			in := jobLeafV2Fixture(tc.slot, marker)
			in["expected_repository_id"], in["workflow_run_id"], in["expected_run_attempt"] = int64(9223372036854775807), int64(9223372036854775807), int64(9223372036854775807)
			if tc.valid {
				requireJobLeafV2(t, jobLeafV2Raw(t, in), marker, "push", 9223372036854775807, 9223372036854775807, 9223372036854775807, 40)
				return
			}
			got, err := compileJobLeafV2Fixture(jobLeafV2Raw(t, in))
			if !errors.Is(err, ErrManagedQueuedWorkflowInput) || !reflect.DeepEqual(got, ManagedQueuedWorkflowV2{}) {
				t.Fatal("oversized marker accepted")
			}
		})
	}
}

func TestManagedJobLeafV2LiteralFieldNames(t *testing.T) {
	marker := "wfc-job-v2-10-30-2-build"
	raw := jobLeafV2Raw(t, jobLeafV2Fixture("build", marker))
	// Same valid input, exactly one spelling changed; each explicit escaped
	// name is semantically the same JSON key but is not this v2 wire spelling.
	requireJobLeafV2(t, raw, marker, "push", 10, 30, 2, 40)
	for _, tc := range []struct{ literal, escaped string }{
		{`"routing_version"`, `"routing_\u0076ersion"`},
		{`"job_slot"`, `"job_\u0073lot"`},
		{`"workflow_blob_sha256"`, `"workflow_blob_sha\u0032\u0035\u0036"`},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			if bytes.Count(raw, []byte(tc.literal)) != 1 {
				t.Fatal("fixture key missing or repeated")
			}
			changed := bytes.Replace(raw, []byte(tc.literal), []byte(tc.escaped), 1)
			got, err := compileJobLeafV2Fixture(changed)
			if !errors.Is(err, ErrManagedQueuedWorkflowInput) || !reflect.DeepEqual(got, ManagedQueuedWorkflowV2{}) {
				t.Fatal("lone escaped v2 field spelling accepted")
			}
		})
	}
}
