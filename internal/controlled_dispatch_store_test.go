package internal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func storeFixture(t *testing.T) (*githubRunnerProviderModule, operatorReceiptBinding, string, map[string]any) {
	t.Helper()
	r, spec := receiptFixture()
	b := operatorReceiptBinding{Instance: strings.Repeat("b", 64), Nonce: strings.Repeat("c", 64), Receipt: r}
	dir := t.TempDir()
	raw, _ := json.Marshal(b)
	if err := os.WriteFile(filepath.Join(dir, operatorReceiptFile), raw, 0400); err != nil {
		t.Fatal(err)
	}
	cfg := map[string]any{"token": "synthetic", "provider_token": "synthetic-provider", "organizations": []any{"owner"}, "repositories": []any{"owner/repo"}, "runner_groups": []any{"pilot"}, "state_dir": dir}
	c := &receiptClient{run: GitHubWorkflowRun{ID: 11, Status: "queued", RunAttempt: 1, Repository: GitHubRunIdentity{99}, HeadRepository: GitHubRunIdentity{99}, WorkflowID: 123, Event: "workflow_dispatch", Actor: GitHubRunIdentity{45}, TriggeringActor: GitHubRunIdentity{45}, Path: r.Workflow, HeadSHA: r.HeadSHA, HeadBranch: "main"}, jobs: []GitHubWorkflowJob{{ID: 22, RunID: 11, HeadSHA: r.HeadSHA, HeadBranch: "main", Status: "queued", Labels: spec.Labels}}}
	c.preflight = GitHubRunnerProviderPreflight{RunnerGroupID: 12, ActionsEnabled: true, SelfHostedAllowed: true, ResolvedWorkflowPath: r.Workflow, ResolvedRefSHA: r.HeadSHA}
	m, err := newGitHubRunnerProviderModule("synthetic", cfg, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
	return m, b, receiptHash(raw), cfg
}
func syntheticCanonical(context.Context, ControlledDispatchReceipt) error { return nil }
func TestOperatorReceiptStoreRefusals(t *testing.T) {
	for _, name := range []string{"digest", "instance", "nonce", "proof", "writable", "symlink"} {
		t.Run(name, func(t *testing.T) {
			m, b, d, _ := storeFixture(t)
			v := CanonicalDispatchVerifier(syntheticCanonical)
			switch name {
			case "digest":
				d = "sha256:" + strings.Repeat("0", 64)
			case "instance":
				b.Instance = strings.Repeat("d", 64)
			case "nonce":
				b.Nonce = strings.Repeat("d", 64)
			case "proof":
				v = nil
			case "writable":
				_ = m.stateRoot.Chmod(operatorReceiptFile, 0600)
			case "symlink":
				_ = m.stateRoot.Rename(operatorReceiptFile, "other")
				if err := os.Symlink("other", filepath.Join(m.config.StateDir, operatorReceiptFile)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := loadOperatorReceipt(m, d, b.Instance, b.Nonce, v); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}
func TestOperatorReceiptConsume(t *testing.T) {
	for _, name := range []string{"parallel-reopen", "tuple", "inconclusive", "write", "file-sync", "dir-sync"} {
		t.Run(name, func(t *testing.T) {
			m, b, d, cfg := storeFixture(t)
			s, err := loadOperatorReceipt(m, d, b.Instance, b.Nonce, syntheticCanonical)
			if err != nil {
				t.Fatal(err)
			}
			fail := func() error { return errors.New("synthetic storage failure") }
			switch name {
			case "tuple":
				r := b.Receipt
				r.TaskID = "other"
				if s.VerifyAndClaim(t.Context(), s.receiptDigest, r) == nil {
					t.Fatal("tuple")
				}
				return
			case "inconclusive":
				s.verify = func(context.Context, ControlledDispatchReceipt) error { return fail() }
				if s.VerifyAndClaim(t.Context(), s.receiptDigest, b.Receipt) == nil {
					t.Fatal("proof")
				}
				return
			case "write":
				s.write = func(f *os.File, b []byte) error { _, _ = f.Write(b[:1]); return fail() }
			case "file-sync":
				s.syncFile = func(*os.File) error { return fail() }
			case "dir-sync":
				s.syncDir = fail
			}
			if name == "parallel-reopen" {
				var wins atomic.Int32
				var wg sync.WaitGroup
				for i := 0; i < 8; i++ {
					other, e := loadOperatorReceipt(m, d, b.Instance, b.Nonce, syntheticCanonical)
					if e != nil {
						t.Fatal(e)
					}
					wg.Add(1)
					go func() {
						defer wg.Done()
						if other.VerifyAndClaim(context.Background(), other.receiptDigest, b.Receipt) == nil {
							wins.Add(1)
						}
					}()
				}
				wg.Wait()
				if wins.Load() != 1 {
					t.Fatalf("wins=%d", wins.Load())
				}
			} else if s.VerifyAndClaim(t.Context(), s.receiptDigest, b.Receipt) == nil {
				t.Fatal("uncertainty accepted")
			}
			if err := m.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			reopened, err := newGitHubRunnerProviderModule("synthetic", cfg, &fakeRunnerClient{})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Stop(context.Background())
			again, err := loadOperatorReceipt(reopened, d, b.Instance, b.Nonce, syntheticCanonical)
			if err != nil {
				t.Fatal(err)
			}
			if again.VerifyAndClaim(t.Context(), again.receiptDigest, b.Receipt) == nil {
				t.Fatal("replay on reopen")
			}
		})
	}
}
func TestOperatorReceiptHandler(t *testing.T) {
	m, b, d, _ := storeFixture(t)
	h, err := installOperatorReceipt(m, d, b.Instance, b.Nonce, syntheticCanonical)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"allow", "auth", "nonce", "task", "run"} {
		t.Run(name, func(t *testing.T) {
			reqBinding := b
			token := "synthetic-provider"
			switch name {
			case "auth":
				token = "wrong"
			case "nonce":
				reqBinding.Nonce = strings.Repeat("d", 64)
			case "task":
				reqBinding.Receipt.TaskID = "other"
			case "run":
				reqBinding.Receipt.RunID++
			}
			raw, _ := json.Marshal(reqBinding)
			req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/controlled-dispatch/readback", strings.NewReader(string(raw)))
			req.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if name == "allow" {
				if w.Code != 200 || !strings.Contains(w.Body.String(), d) || strings.Contains(w.Body.String(), "synthetic-provider") {
					t.Fatal("readback")
				}
			} else if w.Code != 403 {
				t.Fatal("refusal")
			}
		})
	}
	// The existing real JIT handler must consume the storage-backed authority first.
	_, spec := receiptFixture()
	body := map[string]any{"repository": b.Receipt.Repository, "workflow": b.Receipt.Workflow, "ref": b.Receipt.CanonicalRef, "runner_group": b.Receipt.RunnerGroup, "runner_name": spec.RunnerName, "labels": spec.Labels, "expected_head_sha": b.Receipt.HeadSHA, "expected_runner_group_id": 12, "expected_repository_id": 99}
	raw, _ := json.Marshal(body)
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/orgs/owner/runners/jitconfig", strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer synthetic-provider")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if (w.Code == 201) != (i == 0) {
			t.Fatalf("jit %d status %d", i, w.Code)
		}
	}
}
