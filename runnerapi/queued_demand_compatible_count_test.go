package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Characterize the existing read-only attempt primitive before exposing
// any group-wide census API. Its compatible count survives even when there
// is no exact desired-profile observation. Legacy Discover/VerifySingleCompatible
// intentionally return ErrQueuedDemandAbsent for a lone compatible subset;
// callers must not reinterpret that error as a proven zero-compatible count.
// Synthetic transport only, no live credential, job or registration.
func TestQueuedDemandAttemptCompatibleCountIsNotExactObservation(t *testing.T) {
	want := queuedTarget()
	compiled, err := CompileManagedQueuedWorkflowInput(compatibleDiscoveryInput(t, want))
	if err != nil {
		t.Fatal(err)
	}
	binding := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
	for _, tc := range []struct {
		name      string
		jobLabels [][]string
		partial   bool
		wantCount int
		wantExact bool
		wantErr   error
	}{
		{"empty", nil, false, 0, false, nil},
		{"incompatible", [][]string{{"ubuntu-latest"}}, false, 0, false, nil},
		{"subset_only", [][]string{{"self-hosted"}}, false, 1, false, nil},
		{"registration_name_only", [][]string{{compiled.Spec.RunnerName}}, false, 1, false, nil},
		{"one_exact", [][]string{want.Labels}, false, 1, true, nil},
		{"exact_and_subset", [][]string{want.Labels, {"self-hosted"}}, false, 2, false, nil},
		{"partial_inventory", [][]string{{"self-hosted"}}, true, 0, false, ErrQueuedDemandIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			target := want
			target.JobID = 0 // discovery scan begins without a selected job
			repo := func() map[string]any {
				return map[string]any{"id": target.RepositoryID, "full_name": target.Repository, "private": true, "fork": false, "owner": map[string]any{"id": binding.AccountID}}
			}
			run := func() map[string]any {
				return map[string]any{"id": target.RunID, "repository": repo(), "head_repository": repo(), "workflow_id": target.WorkflowID, "event": target.Event, "run_attempt": target.Attempt, "path": target.WorkflowPath, "head_branch": "release/one", "head_sha": target.HeadSHA, "status": "in_progress", "conclusion": nil}
			}
			runReads, jobReads := 0, 0
			transport := attemptJobTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodGet || r.URL.Scheme != "https" || r.URL.Host != "api.github.com" ||
					r.Header.Get("Authorization") != "Bearer synthetic-token" || r.Body != nil {
					t.Fatal("unexpected non-read-only or foreign provider request")
				}
				var value any
				switch r.URL.Path {
				case "/repos/Example/repo/actions/runs/30":
					runReads++
					value = run()
				case "/repos/Example/repo/actions/runs/30/attempts/2/jobs":
					jobReads++
					if r.URL.RawQuery != "per_page=100" {
						t.Fatal("non-exact attempt inventory")
					}
					jobs := make([]any, 0, len(tc.jobLabels))
					for i, labels := range tc.jobLabels {
						jobs = append(jobs, map[string]any{"id": int64(40 + i), "run_id": target.RunID, "run_attempt": target.Attempt, "head_sha": target.HeadSHA, "head_branch": "release/one", "status": "queued", "conclusion": nil, "runner_id": nil, "runner_group_id": nil, "runner_name": nil, "runner_group_name": nil, "labels": labels})
					}
					total := len(jobs)
					if tc.partial {
						total++
					}
					value = map[string]any{"total_count": total, "jobs": jobs}
				default:
					t.Fatalf("unexpected remote request %s", r.URL.Path)
				}
				raw, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
			})
			discovery := &QueuedDemandDiscovery{
				binding: binding,
				client:  &http.Client{Transport: transport, Timeout: 5 * time.Second},
			}
			got, count, err := discovery.scanAttempt(ctx, "https://api.github.com/repos/Example/repo/actions", "synthetic-token", target, map[int64]bool{}, compiled.Spec.Labels)
			if !errors.Is(err, tc.wantErr) || count != tc.wantCount {
				t.Fatalf("compatible count=%d err=%v, want %d/%v", count, err, tc.wantCount, tc.wantErr)
			}
			if jobReads != 1 || (tc.wantErr == nil && runReads != 2) {
				t.Fatalf("incomplete attempt custody: runs=%d jobs=%d", runReads, jobReads)
			}
			if tc.wantExact {
				if got.ObservedAt.IsZero() || got.Target.JobID != want.JobID || got.Target.RunID != want.RunID {
					t.Fatalf("exact candidate lost: %+v", got)
				}
			} else if !reflect.DeepEqual(got, QueuedJobObservation{}) {
				t.Fatal("non-exact or incomplete attempt produced a candidate")
			}
		})
	}
}
