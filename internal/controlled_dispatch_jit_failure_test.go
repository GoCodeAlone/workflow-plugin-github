package internal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

type receiptRegistrationRecorder struct {
	*receiptClient
	calls int
}

func (c *receiptRegistrationRecorder) GenerateOrgJITConfig(ctx context.Context, r GitHubRunnerJITConfigRequest, token string) (GitHubRunnerJITConfig, error) {
	c.calls++
	return c.receiptClient.GenerateOrgJITConfig(ctx, r, token)
}

func TestOperatorReceiptJITFailureBoundary(t *testing.T) {
	for _, phase := range []string{"positive", "canceled", "open", "write", "file-sync", "directory-sync"} {
		t.Run(phase, func(t *testing.T) {
			m, b, d, cfg := storeFixture(t)
			original := m.client.(*receiptClient)
			recorder := &receiptRegistrationRecorder{receiptClient: original}
			m.client = recorder
			h, err := installOperatorReceipt(m, d, b.Instance, b.Nonce, syntheticCanonical)
			if err != nil {
				t.Fatal(err)
			}
			store := m.controlledDispatch.authority.(*operatorReceiptStore)
			marker := "dispatch-consumed-" + strings.TrimPrefix(store.receiptDigest, "sha256:") + ".json"
			fault := errors.New("synthetic marker failure")
			faultReached := false
			switch phase {
			case "open":
				// A real owned directory collision makes O_EXCL refuse without changing permissions.
				if err := m.stateRoot.Mkdir(marker, 0700); err != nil {
					t.Fatal(err)
				}
			case "write":
				store.write = func(f *os.File, b []byte) error {
					faultReached = true
					if _, err := f.Write(b[:1]); err != nil {
						t.Fatal(err)
					}
					return fault
				}
			case "file-sync":
				store.syncFile = func(*os.File) error { faultReached = true; return fault }
			case "directory-sync":
				store.syncDir = func() error { faultReached = true; return fault }
			}
			_, spec := receiptFixture()
			body := map[string]any{"repository": b.Receipt.Repository, "workflow": b.Receipt.Workflow, "ref": b.Receipt.CanonicalRef, "runner_group": b.Receipt.RunnerGroup, "runner_name": spec.RunnerName, "labels": spec.Labels, "expected_head_sha": b.Receipt.HeadSHA, "expected_runner_group_id": 12, "expected_repository_id": 99}
			raw, _ := json.Marshal(body)
			invoke := func(h http.Handler, canceled bool) int {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if canceled {
					cancel()
				}
				req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/orgs/owner/runners/jitconfig", strings.NewReader(string(raw))).WithContext(ctx)
				req.Header.Set("Authorization", "Bearer synthetic-provider")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				return w.Code
			}
			status := invoke(h, phase == "canceled")
			if phase == "positive" {
				if status != 201 || recorder.calls != 1 {
					t.Fatalf("positive status=%d calls=%d", status, recorder.calls)
				}
			} else {
				if status < 400 || recorder.calls != 0 {
					t.Fatalf("refusal status=%d calls=%d", status, recorder.calls)
				}
				if (phase == "write" || phase == "file-sync" || phase == "directory-sync") && !faultReached {
					t.Fatal("fault was not exercised")
				}
			}
			if invoke(h, phase == "canceled") < 400 {
				t.Fatal("repeat admitted")
			}
			wantCalls := 0
			if phase == "positive" {
				wantCalls = 1
			}
			if recorder.calls != wantCalls {
				t.Fatal("repeat registered")
			}
			if phase == "canceled" {
				if _, err := m.stateRoot.Lstat(marker); !os.IsNotExist(err) {
					t.Fatal("pre-canceled request created marker")
				}
			} else {
				if _, err := m.stateRoot.Lstat(marker); err != nil {
					t.Fatal("marker lost")
				}
			}
			if err := m.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			// A fresh module and authority have no fault hooks or local consumed bit.
			reopened, err := newGitHubRunnerProviderModule("synthetic", cfg, original)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Stop(context.Background()) })
			fresh := &receiptRegistrationRecorder{receiptClient: original}
			reopened.client = fresh
			rh, err := installOperatorReceipt(reopened, d, b.Instance, b.Nonce, syntheticCanonical)
			if err != nil {
				t.Fatal(err)
			}
			// Cancellation before consumption is not a durable tombstone. Recheck the
			// canceled request after reopen; don't claim a valid fresh request is banned.
			if invoke(rh, phase == "canceled") < 400 || fresh.calls != 0 {
				t.Fatal("reopen registered")
			}
		})
	}
}
