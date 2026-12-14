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

type dispatchFacadeTransport func(*http.Request) (*http.Response, error)

func (f dispatchFacadeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestApprovedWorkflowDispatcher(t *testing.T) {
	for _, mode := range []string{
		"success", "binding", "organization", "expired",
		"ref_drift", "path_drift", "lost_reply", "cancel_after_post",
		"redirect", "run_drift", "oversize_preflight", "trailing_post",
	} {
		t.Run(mode, func(t *testing.T) {
			sha := strings.Repeat("a", 40)
			binding := InstallationBinding{
				AppID: 1, AccountID: 2, InstallationID: 3,
				Generation: 1, CredentialRef: "synthetic",
			}
			inputs := map[string]string{"proof": "approved"}
			target := ApprovedWorkflowTarget{
				Repository: "Example/repo", Workflow: "pilot.yml",
				Ref:                  "refs/heads/main",
				ExpectedWorkflowPath: ".github/workflows/pilot.yml",
				Contract:             ApprovedDispatchContractV1, ApprovedSHA: sha,
				Inputs: inputs,
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			resolves, gets, posts := 0, 0, 0

			resolve := func(_ context.Context, got InstallationBinding) (InstallationCredential, error) {
				resolves++
				if got != binding {
					t.Fatal("constructor binding changed")
				}
				b := binding
				org := "Example"
				expiry := time.Now().Add(time.Minute)
				switch mode {
				case "binding":
					b.Generation++
				case "organization":
					org = "Different"
				case "expired":
					expiry = time.Now().Add(-time.Second)
				}
				return NewInstallationCredential(b, org, "synthetic-token", expiry)
			}
			transport := dispatchFacadeTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" ||
					r.Header.Get("Authorization") != "Bearer synthetic-token" {
					t.Fatal("origin or authentication changed")
				}
				if _, ok := r.Context().Deadline(); !ok {
					t.Fatal("missing deadline")
				}
				status := http.StatusOK
				var value any
				switch r.Method + " " + r.URL.Path {
				case "GET /repos/Example/repo/actions/workflows/pilot.yml":
					gets++
					path := ".github/workflows/pilot.yml"
					if mode == "path_drift" {
						path = ".github/workflows/different.yml"
					}
					value = map[string]any{"id": 7, "state": "active", "path": path}

				case "GET /repos/Example/repo/git/ref/heads/main":
					gets++
					head := sha
					if mode == "ref_drift" {
						head = strings.Repeat("b", 40)
					}
					value = map[string]any{
						"ref":    "refs/heads/main",
						"object": map[string]any{"type": "commit", "sha": head},
					}

				case "POST /repos/Example/repo/actions/workflows/pilot.yml/dispatches":
					posts++
					var body struct {
						Ref    string            `json:"ref"`
						Inputs map[string]string `json:"inputs"`
					}
					if json.NewDecoder(r.Body).Decode(&body) != nil ||
						body.Ref != "refs/heads/main" ||
						len(body.Inputs) != 1 || body.Inputs["proof"] != "approved" {
						t.Fatal("immutable dispatch target changed")
					}
					if mode == "lost_reply" {
						return nil, errors.New("synthetic lost reply")
					}
					if mode == "cancel_after_post" {
						cancel()
						return nil, context.Canceled
					}
					if mode == "redirect" {
						return &http.Response{
							StatusCode: http.StatusTemporaryRedirect,
							Header:     http.Header{"Location": []string{"https://other.invalid/"}},
							Body:       io.NopCloser(strings.NewReader("")),
						}, nil
					}
					value = map[string]any{
						"workflow_run_id": 99,
						"run_url":         "https://api.github.com/repos/Example/repo/actions/runs/99",
						"html_url":        "https://github.com/Example/repo/actions/runs/99",
					}

				case "GET /repos/Example/repo/actions/runs/99":
					gets++
					head := sha
					if mode == "run_drift" {
						head = strings.Repeat("b", 40)
					}
					value = map[string]any{
						"id": 99, "path": ".github/workflows/pilot.yml",
						"head_sha": head,
					}
				default:
					t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				data, err := json.Marshal(value)
				if mode == "oversize_preflight" && r.Method == http.MethodGet && gets == 1 {
					data = append(data, []byte(strings.Repeat(" ", maxApprovedDispatchResponseBytes))...)
				}
				if mode == "trailing_post" && r.Method == http.MethodPost {
					data = append(data, []byte("{}")...)
				}
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{
					StatusCode: status,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(string(data))),
				}, nil
			})

			dispatcher, err := NewApprovedWorkflowDispatcher(binding, target, resolve, transport)
			if err != nil {
				t.Fatal(err)
			}
			// Neither caller-owned map nor subsequent target edits may change it.
			inputs["proof"] = "changed"
			target.Repository = "Different/repo"
			target.ApprovedSHA = strings.Repeat("c", 40)

			result, err := dispatcher.Dispatch(ctx)
			if mode == "success" {
				if err != nil || !result.Verified ||
					result.RunID != 99 || result.ValidatedHeadSHA != sha {
					t.Fatal("approved dispatch did not verify")
				}
			} else if err == nil || result.Verified {
				t.Fatal("invalid or uncertain dispatch accepted")
			}

			wantPosts := 1
			switch mode {
			case "binding", "organization", "expired":
				wantPosts = 0
				if gets != 0 || !errors.Is(err, ErrApprovedDispatchRefused) {
					t.Fatal("invalid credential reached GitHub")
				}
			case "ref_drift", "path_drift", "oversize_preflight":
				wantPosts = 0
			}
			if posts != wantPosts {
				t.Fatalf("POSTs = %d, want %d", posts, wantPosts)
			}
			beforeGets := gets
			if _, err := dispatcher.Dispatch(context.Background()); !errors.Is(err, ErrApprovedDispatchRefused) {
				t.Fatal("second dispatch was not refused")
			}
			if resolves != 1 || posts != wantPosts || gets != beforeGets {
				t.Fatal("second call performed work")
			}
		})
	}
}

func TestApprovedWorkflowDispatcherDefaultRefuses(t *testing.T) {
	var dispatcher ApprovedWorkflowDispatcher
	if _, err := dispatcher.Dispatch(context.Background()); !errors.Is(err, ErrApprovedDispatchRefused) {
		t.Fatal("zero value accepted")
	}
}
