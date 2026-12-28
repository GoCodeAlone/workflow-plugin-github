package runnerapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// This expected-RED fixture is deliberately the existing compiler call, not a
// mock accepting the new contract. The future separately reviewed v2 compiler
// replaces ONLY this adapter call. The v1 calls below must remain unchanged.
func compileJobLeafV2Fixture(raw []byte) (ManagedQueuedWorkflow, error) {
	return CompileManagedQueuedWorkflowInput(raw)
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

func requireJobLeafV2(t *testing.T, raw []byte, marker, event string, repo, run, attempt, job int64) ManagedQueuedWorkflow {
	t.Helper()
	got, err := compileJobLeafV2Fixture(raw)
	if err != nil {
		t.Fatalf("ordinary v2 job leaf refused: %v", err)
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
			if err == nil || !reflect.DeepEqual(got, ManagedQueuedWorkflow{}) {
				t.Fatal("invalid v2 leaf produced authority")
			}
		})
	}
	for _, field := range []string{"routing_version", "job_slot", "workflow_blob_sha256"} {
		t.Run("missing-"+field, func(t *testing.T) {
			in := jobLeafV2Fixture("build", marker)
			delete(in, field)
			got, err := compileJobLeafV2Fixture(jobLeafV2Raw(t, in))
			if err == nil || !reflect.DeepEqual(got, ManagedQueuedWorkflow{}) {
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
			if err == nil || !reflect.DeepEqual(got, ManagedQueuedWorkflow{}) {
				t.Fatal("ambiguous v2 leaf accepted")
			}
		})
	}
}
