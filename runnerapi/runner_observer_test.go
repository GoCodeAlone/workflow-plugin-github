package runnerapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRunnerObserverBoundHTTP(t *testing.T) {
	for _, mode := range []string{
		"success", "binding", "organization", "expired",
		"id", "name", "name_case", "labels", "duplicate_labels", "label_case", "duplicate_label_case", "extra_label", "missing_label", "unicode_alias",
		"status", "redirect", "cancel_after_get",
	} {
		t.Run(mode, func(t *testing.T) {
			binding := InstallationBinding{
				AppID: 1, AccountID: 2, InstallationID: 3,
				Generation: 1, CredentialRef: "synthetic-reference",
			}
			target := RunnerObservationTarget{
				Organization: "Example", RunnerID: 42,
				RunnerName: "wfc-test-ghp-linux-one",
				Labels: []string{"self-hosted", "linux",
					"wfc-test-ghp-linux-one", "wfc-ghp-test", "wfc-ghp-ephemeral"},
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			resolver := func(context.Context, InstallationBinding) (InstallationCredential, error) {
				resolved := binding
				org := "Example"
				expiry := time.Now().Add(time.Minute)
				switch mode {
				case "binding":
					resolved.Generation++
				case "organization":
					org = "Other"
				case "expired":
					expiry = time.Now().Add(-time.Minute)
				}
				return NewInstallationCredential(
					resolved, org, "synthetic-token", expiry,
				)
			}
			calls := 0
			transport := approvedCreateTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodGet ||
					r.URL.String() != "https://api.github.com/orgs/Example/actions/runners/42" ||
					r.Header.Get("Authorization") != "Bearer synthetic-token" ||
					r.Body != nil {
					t.Fatal("observer request boundary changed")
				}
				if _, ok := r.Context().Deadline(); !ok {
					t.Fatal("observer deadline missing")
				}
				id, name, status := int64(42), target.RunnerName, "online"
				labels := append([]string(nil), target.Labels...)
				switch mode {
				case "id":
					id++
				case "name":
					name = "different"
				case "name_case":
					name = strings.ToUpper(name)
				case "labels":
					labels[0] = "unexpected"
				case "duplicate_labels":
					labels[1] = labels[0]
				case "label_case":
					labels[1] = "Linux"
					labels[4] = strings.ToUpper(labels[4])
				case "duplicate_label_case":
					labels[1] = strings.ToUpper(labels[0])
				case "extra_label":
					labels = append(labels, "other")
				case "missing_label":
					labels = labels[:len(labels)-1]
				case "unicode_alias":
					// Do not allow a non-ASCII case-fold confusable for an approved ASCII label.
					labels[0] = "ſelf-hosted"

				case "status":
					status = "unknown"
				case "cancel_after_get":
					cancel()
				}
				encodedLabels := make([]map[string]string, 0, len(labels))
				for _, label := range labels {
					encodedLabels = append(encodedLabels, map[string]string{"name": label})
				}
				body, err := json.Marshal(map[string]any{
					"id": id, "name": name, "status": status,
					"busy": false, "labels": encodedLabels,
				})
				if err != nil {
					t.Fatal(err)
				}
				code := http.StatusOK
				header := make(http.Header)
				if mode == "redirect" {
					code = http.StatusTemporaryRedirect
					header.Set("Location", "https://other.example.invalid/runner")
				}
				return &http.Response{
					StatusCode: code, Header: header,
					Body:    io.NopCloser(strings.NewReader(string(body))),
					Request: r,
				}, nil
			})
			observer, err := NewRunnerObserver(binding, target, resolver, transport)
			if err != nil {
				t.Fatal(err)
			}
			// Constructor must own its expected label snapshot.
			original := target.Labels[0]
			target.Labels[0] = "caller-mutated"
			// The fixture response itself uses the originally approved labels.
			target.Labels = append([]string(nil), observer.target.Labels...)
			if observer.target.Labels[0] != original {
				t.Fatal("caller changed observer binding")
			}
			got, err := observer.Observe(ctx)
			if mode == "success" || mode == "label_case" {
				if err != nil || calls != 1 || got.ID != 42 || got.Busy {
					t.Fatal("bound observation failed")
				}
				return
			}
			wantCalls := 1
			if mode == "binding" || mode == "organization" || mode == "expired" {
				wantCalls = 0
			}
			if !errors.Is(err, ErrRunnerObservationRefused) ||
				got.ID != 0 || len(got.Labels) != 0 || calls != wantCalls {
				t.Fatalf("refusal changed: calls=%d want=%d", calls, wantCalls)
			}
		})
	}
}

func TestRunnerObserverZeroValueRefuses(t *testing.T) {
	var observer RunnerObserver
	if _, err := observer.Observe(context.Background()); err != ErrRunnerObservationRefused {
		t.Fatal("zero-value observer admitted")
	}
}

func TestRunnerObserverLabelsRejectCanonicalCollisions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		want, got []string
		ok        bool
	}{
		{"case_and_order", []string{"self-hosted", "linux", "wfc"}, []string{"WFC", "Linux", "SELF-HOSTED"}, true},
		{"duplicate_expected", []string{"linux", "Linux"}, []string{"linux", "Linux"}, false},
		{"duplicate_observed", []string{"linux", "wfc"}, []string{"linux", "Linux"}, false},
		{"extra", []string{"linux"}, []string{"Linux", "extra"}, false},
		{"missing", []string{"linux", "wfc"}, []string{"Linux"}, false},
		{"space", []string{"linux"}, []string{" Linux"}, false},
		{"unicode_alias", []string{"self-hosted"}, []string{"ſelf-hosted"}, false},
		{"unicode_exact", []string{"é"}, []string{"é"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := exactRunnerObservationLabels(tc.want, tc.got); got != tc.ok {
				t.Fatalf("label match=%v want=%v", got, tc.ok)
			}
		})
	}
}
