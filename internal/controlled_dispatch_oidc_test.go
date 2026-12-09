package internal

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"github.com/golang-jwt/jwt/v5"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

type syntheticOIDCReader struct {
	evidence pilotOIDCReadback
	calls    int
}

func (s *syntheticOIDCReader) ReadOIDCAttempt(context.Context, ControlledDispatchReceipt) (pilotOIDCReadback, error) {
	s.calls++
	return s.evidence, nil
}
func TestPilotOIDCPreflight(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{"kty": "RSA", "kid": "synthetic", "use": "sig", "alg": "RS256", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes())}}})
	now := time.Unix(1800000000, 0)
	for _, name := range []string{"runtime-capture", "selector-progress", "selector-terminal-run", "selector-terminal-job", "selector-waiting-job", "selector-later", "selector-duplicate", "selector-wrong-name", "selector-preflight", "selector-assigned", "selector-retry", "selector-unbound-run", "capture-downstream-later", "capture-expired", "capture-drift", "positive-replay-reopen", "signature", "issuer", "audience", "expired", "future", "missing-nbf", "repo", "public", "workflow", "sha", "tag", "attempt", "event", "actor", "check-run", "hosted", "intent", "preflight-id", "preflight-name", "preflight-runner", "preflight-membership", "compute-assigned", "compute-missing", "head-repo", "canceled"} {
		t.Run(name, func(t *testing.T) {
			m, b, d, cfg := storeFixture(t)
			_ = cfg
			if strings.HasPrefix(name, "selector-") || name == "runtime-capture" {
				b.DownstreamName = "approved-compute-job"
				b.Receipt.JobID = 0
				if name == "selector-unbound-run" {
					b.Receipt.RunID = 0
				}
				bytes, _ := json.Marshal(b)
				d = receiptHash(bytes)
				if err := m.stateRoot.Chmod(operatorReceiptFile, 0600); err != nil {
					t.Fatal(err)
				}
				f, err := m.stateRoot.OpenFile(operatorReceiptFile, os.O_WRONLY|os.O_TRUNC, 0600)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = f.Write(bytes); err != nil {
					t.Fatal(err)
				}
				if err = f.Close(); err != nil {
					t.Fatal(err)
				}
				if err = m.stateRoot.Chmod(operatorReceiptFile, 0400); err != nil {
					t.Fatal(err)
				}
			}
			v, err := newPilotOIDCVerifier(pilotOIDCJWKS, jwks, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			intent := pilotOIDCIntent{Binding: b, ApprovedDigest: d, Subject: "repo:owner/repo:ref:refs/heads/main", PreflightJobID: 33, PreflightCheckRunID: 44, PreflightRunnerID: 55, PreflightGroupID: 66, PreflightName: "trusted-preflight"}
			c := pilotOIDCClaims{RegisteredClaims: jwt.RegisteredClaims{Issuer: pilotOIDCIssuer, Subject: intent.Subject, Audience: jwt.ClaimStrings{pilotOIDCAudience}, ExpiresAt: jwt.NewNumericDate(now.Add(5 * time.Minute)), IssuedAt: jwt.NewNumericDate(now.Add(-time.Minute)), NotBefore: jwt.NewNumericDate(now.Add(-time.Minute)), ID: "synthetic-jti"}, Repository: "owner/repo", RepositoryID: "99", Visibility: "private", WorkflowRef: "owner/repo/.github/workflows/pilot.yml@refs/heads/main", WorkflowSHA: b.Receipt.HeadSHA, SHA: b.Receipt.HeadSHA, Ref: "refs/heads/main", RefType: "branch", RunID: "11", Attempt: "1", Event: "workflow_dispatch", ActorID: "45", CheckRunID: "44", RunnerEnvironment: "self-hosted"}
			client := m.client.(*receiptClient)
			if strings.HasPrefix(name, "selector-") {
				client.run.Status = "in_progress"
			}
			reader := &syntheticOIDCReader{evidence: pilotOIDCReadback{Run: client.run, Jobs: []pilotOIDCJob{{GitHubWorkflowJob: GitHubWorkflowJob{ID: 33, RunID: 11, HeadSHA: b.Receipt.HeadSHA, HeadBranch: "main", Status: "in_progress", RunnerID: 55, RunnerGroupID: 66}, Name: "trusted-preflight", CheckRunURL: "https://api.github.com/repos/owner/repo/check-runs/44"}, {GitHubWorkflowJob: client.jobs[0]}}}}
			switch name {
			case "issuer":
				c.Issuer = "https://wrong.invalid"
			case "audience":
				c.Audience = jwt.ClaimStrings{"wrong"}
			case "expired":
				c.ExpiresAt = jwt.NewNumericDate(now.Add(-time.Second))
			case "future":
				c.NotBefore = jwt.NewNumericDate(now.Add(time.Minute))
			case "missing-nbf":
				c.NotBefore = nil
			case "repo":
				c.RepositoryID = "100"
			case "public":
				c.Visibility = "public"
			case "workflow":
				c.WorkflowRef = "other"
			case "sha":
				c.WorkflowSHA = strings.Repeat("b", 40)
			case "tag":
				c.RefType = "tag"
			case "attempt":
				c.Attempt = "2"
			case "event":
				c.Event = "push"
			case "actor":
				c.ActorID = "46"
			case "check-run":
				c.CheckRunID = "22"
			case "hosted":
				c.RunnerEnvironment = "github-hosted"
			case "intent":
				intent.Binding.Nonce = strings.Repeat("d", 64)
			case "preflight-id":
				reader.evidence.Jobs[0].ID++
			case "preflight-name":
				reader.evidence.Jobs[0].Name = "other"
			case "preflight-runner":
				reader.evidence.Jobs[0].RunnerID++
			case "preflight-membership":
				reader.evidence.Jobs[0].RunID++
			case "compute-assigned":
				reader.evidence.Jobs[1].RunnerID = 77
			case "compute-missing":
				reader.evidence.Jobs = reader.evidence.Jobs[:1]
			case "head-repo":
				reader.evidence.Run.HeadRepository.ID++
			}
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
			token.Header["kid"] = "synthetic"
			raw, err := token.SignedString(key)
			if err != nil {
				t.Fatal(err)
			}
			if name == "signature" {
				parts := strings.Split(raw, ".")
				sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
				sig[0] ^= 1
				parts[2] = base64.RawURLEncoding.EncodeToString(sig)
				raw = strings.Join(parts, ".")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if name == "canceled" {
				cancel()
			}

			if name == "runtime-capture" {
				reader.evidence.Jobs = reader.evidence.Jobs[:1]
				intentBytes, _ := json.Marshal(intent)
				f, err := m.stateRoot.OpenFile(pilotIntentFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
				if err != nil {
					t.Fatal(err)
				}
				_, err = f.Write(intentBytes)
				if err != nil {
					t.Fatal(err)
				}
				if err = f.Close(); err != nil {
					t.Fatal(err)
				}
				calls := 0
				h := newPilotRuntimeHandler(m, receiptHash(intentBytes), func(context.Context) (*pilotOIDCVerifier, error) { calls++; return v, nil }, reader, func() time.Time { return now })
				req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/controlled-dispatch/oidc", nil)
				req.Header.Set("Authorization", "Bearer "+raw)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != 200 || calls != 1 || strings.Contains(w.Body.String(), raw) {
					t.Fatalf("runtime %d", w.Code)
				}
				// Actual dedicated handler, canonical driver request encoder,
				// and signed capture. Readback must not bind/consume/register.
				request := CapturedAuthorityForRequest(EphemeralRunnerJobRequest{Repository: b.Receipt.Repository, Workflow: b.Receipt.Workflow, Ref: b.Receipt.CanonicalRef, ExpectedHeadSHA: b.Receipt.HeadSHA, WorkflowRunID: b.Receipt.RunID, ExpectedRunAttempt: b.Receipt.Attempt, ExpectedRepositoryID: b.Receipt.RepositoryID, ExpectedRunnerGroupID: b.Receipt.GroupID, TaskID: b.Receipt.TaskID, WorkerID: b.Receipt.WorkerID}, receiptHash(intentBytes), b.DownstreamName)
				for _, kind := range []string{"positive", "token", "intent", "selector", "task", "ref", "stale", "unknown"} {
					q := request
					token := "synthetic-provider"
					path := CapturedAuthorityPath
					switch kind {
					case "token":
						token = "wrong"
					case "intent":
						q.IntentDigest = "sha256:" + strings.Repeat("b", 64)
					case "selector":
						q.Selector = "other"
					case "task":
						q.TaskID = "other"
					case "ref":
						q.Ref = "refs/tags/main"
					case "stale":
						now = now.Add(time.Hour)
					case "unknown":
						path += "/unknown"
					}
					body, _ := json.Marshal(q)
					rr := httptest.NewRequest("POST", "https://fixture.invalid"+path, strings.NewReader(string(body)))
					rr.Header.Set("Authorization", "Bearer "+token)
					ww := httptest.NewRecorder()
					h.ServeHTTP(ww, rr)
					if kind == "positive" {
						var out CapturedAuthorityResponse
						if ww.Code != 200 || json.Unmarshal(ww.Body.Bytes(), &out) != nil || out.RequestHash != CapturedAuthorityRequestHash(q) {
							t.Fatal("readback positive", ww.Code)
						}
					} else if ww.Code == 200 {
						t.Fatal("readback accepted", kind)
					}
					if kind == "stale" {
						now = now.Add(-time.Hour)
					}
				}
				if _, err := m.stateRoot.Stat("oidc-job-bound-" + b.Instance + "-" + b.Nonce); !os.IsNotExist(err) {
					t.Fatal("readback bound a job")
				}
				if m.controlledDispatch.consumed {
					t.Fatal("readback consumed")
				}
				stored, err := m.stateRoot.ReadFile(oidcCaptureName(b))
				if err != nil || strings.Contains(string(stored), raw) {
					t.Fatal("raw JWT persistence")
				}
				w = httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != 409 || calls != 1 {
					t.Fatal("runtime replay")
				}
				return
			}
			if strings.HasPrefix(name, "selector-") {
				reader.evidence.Jobs = reader.evidence.Jobs[:1]
				err := v.Capture(ctx, raw, intent, reader, m.stateRoot)
				if name == "selector-unbound-run" {
					if err == nil {
						t.Fatal("unbound accepted")
					}
					return
				}
				if err != nil {
					t.Fatal("capture without ID", err)
				}
				if b.Receipt.JobID != 0 {
					t.Fatal("ID was not unknown")
				}
				h, err := installCapturedOIDCSelector(m, intent, reader, func() time.Time { return now })
				if err != nil {
					t.Fatal(err)
				}
				recorder := &receiptRegistrationRecorder{receiptClient: client}
				m.client = recorder
				_, spec := receiptFixture()
				body := map[string]any{"repository": b.Receipt.Repository, "workflow": b.Receipt.Workflow, "ref": b.Receipt.CanonicalRef, "runner_group": b.Receipt.RunnerGroup, "runner_name": spec.RunnerName, "labels": spec.Labels, "expected_head_sha": b.Receipt.HeadSHA, "expected_runner_group_id": 12, "expected_repository_id": 99}
				requestBytes, _ := json.Marshal(body)
				invoke := func(handler http.Handler) int {
					req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/orgs/owner/runners/jitconfig", strings.NewReader(string(requestBytes)))
					req.Header.Set("Authorization", "Bearer synthetic-provider")
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, req)
					return w.Code
				}
				if invoke(h) < 400 || recorder.calls != 0 {
					t.Fatal("absent downstream admitted")
				}
				reader.evidence.Jobs[0].Status = "completed"
				reader.evidence.Jobs[0].Conclusion = "success"
				selected := pilotOIDCJob{GitHubWorkflowJob: client.jobs[0], Name: b.DownstreamName}
				reader.evidence.Jobs = append(reader.evidence.Jobs, selected)
				switch name {
				case "selector-terminal-run":
					reader.evidence.Run.Status = "completed"
					client.run.Status = "completed"
				case "selector-terminal-job":
					reader.evidence.Jobs[1].Status = "completed"
				case "selector-waiting-job":
					reader.evidence.Jobs[1].Status = "waiting"
				case "selector-duplicate":
					other := selected
					other.ID++
					reader.evidence.Jobs = append(reader.evidence.Jobs, other)
				case "selector-wrong-name":
					reader.evidence.Jobs[1].Name = "other"
				case "selector-preflight":
					reader.evidence.Jobs = reader.evidence.Jobs[:1]
					reader.evidence.Jobs[0].Name = b.DownstreamName
				case "selector-assigned":
					reader.evidence.Jobs[1].RunnerID = 77
				case "selector-retry":
					reader.evidence.Run.RunAttempt = 2
				}
				status := invoke(h)
				if name != "selector-later" && name != "selector-progress" {
					if status < 400 || recorder.calls != 0 {
						t.Fatal("invalid selection registered")
					}
					if _, err := m.stateRoot.Lstat("oidc-job-bound-" + b.Instance + "-" + b.Nonce); !os.IsNotExist(err) {
						t.Fatal("invalid eligibility burned binding")
					}
					if name == "selector-waiting-job" {
						reader.evidence.Jobs[1].Status = "queued"
						if invoke(h) != 201 || recorder.calls != 1 {
							t.Fatal("transient refusal burned eligibility")
						}
					}
					return
				}
				if status != 201 || recorder.calls != 1 {
					t.Fatalf("later status=%d calls=%d", status, recorder.calls)
				}
				if invoke(h) < 400 || recorder.calls != 1 {
					t.Fatal("replay")
				}
				if err := m.Stop(context.Background()); err != nil {
					t.Fatal(err)
				}
				reopened, err := newGitHubRunnerProviderModule("synthetic", cfg, client)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Stop(context.Background())
				fresh := &receiptRegistrationRecorder{receiptClient: client}
				reopened.client = fresh
				rh, err := installCapturedOIDCSelector(reopened, intent, reader, func() time.Time { return now })
				if err != nil {
					t.Fatal(err)
				}
				if invoke(rh) < 400 || fresh.calls != 0 {
					t.Fatal("reopen replay")
				}
				return
			}
			if strings.HasPrefix(name, "capture-") {
				reader.evidence.Jobs = reader.evidence.Jobs[:1]
				if err := v.Capture(ctx, raw, intent, reader, m.stateRoot); err != nil {
					t.Fatal("capture", err)
				}
				stored, err := m.stateRoot.ReadFile(oidcCaptureName(b))
				if err != nil || strings.Contains(string(stored), raw) {
					t.Fatal("capture persistence")
				}
				if err := v.Capture(ctx, raw, intent, reader, m.stateRoot); err == nil {
					t.Fatal("capture replay")
				}
				if err := m.Stop(context.Background()); err != nil {
					t.Fatal(err)
				}
				reopened, err := newGitHubRunnerProviderModule("synthetic", cfg, client)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Stop(context.Background())
				clock := func() time.Time { return now }
				if name == "capture-expired" {
					clock = func() time.Time { return now.Add(time.Hour) }
				}
				if name == "capture-drift" {
					intent.PreflightRunnerID++
				}
				h, err := installCapturedOIDCReceipt(reopened, intent, clock)
				if name != "capture-downstream-later" {
					if err == nil {
						t.Fatal("capture invalid accepted")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				recorder := &receiptRegistrationRecorder{receiptClient: client}
				reopened.client = recorder
				_, spec := receiptFixture()
				body := map[string]any{"repository": b.Receipt.Repository, "workflow": b.Receipt.Workflow, "ref": b.Receipt.CanonicalRef, "runner_group": b.Receipt.RunnerGroup, "runner_name": spec.RunnerName, "labels": spec.Labels, "expected_head_sha": b.Receipt.HeadSHA, "expected_runner_group_id": 12, "expected_repository_id": 99}
				requestBytes, _ := json.Marshal(body)
				invoke := func() int {
					req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/orgs/owner/runners/jitconfig", strings.NewReader(string(requestBytes)))
					req.Header.Set("Authorization", "Bearer synthetic-provider")
					w := httptest.NewRecorder()
					h.ServeHTTP(w, req)
					return w.Code
				}
				jobs := client.jobs
				client.jobs = nil
				if invoke() < 400 || recorder.calls != 0 {
					t.Fatal("missing downstream registered")
				}
				client.jobs = jobs
				if invoke() != 201 || recorder.calls != 1 {
					t.Fatal("later downstream not admitted")
				}
				if invoke() < 400 || recorder.calls != 1 {
					t.Fatal("second JIT admitted")
				}
				return
			}
			proof, err := v.Accept(ctx, raw, intent, reader, m.stateRoot)
			if name != "positive-replay-reopen" {
				if err == nil {
					t.Fatal("accepted")
				}
				return
			}
			if err != nil || proof.VerifyCanonical(ctx, b.Receipt) != nil {
				t.Fatal("positive", err)
			}
			if _, err := v.Accept(ctx, raw, intent, reader, m.stateRoot); err == nil {
				t.Fatal("replay")
			}
			if err := m.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			reopened, err := newGitHubRunnerProviderModule("synthetic", cfg, &fakeRunnerClient{})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Stop(context.Background())
			if _, err := v.Accept(ctx, raw, intent, reader, reopened.stateRoot); err == nil {
				t.Fatal("reopen replay")
			}
		})
	}
	if _, err := newPilotOIDCVerifier("https://wrong.invalid", jwks, func() time.Time { return now }); err == nil {
		t.Fatal("JWKS origin")
	}
}

type oidcReadTransport func(*http.Request) (*http.Response, error)

func (f oidcReadTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestPilotOIDCAPIReadback(t *testing.T) {
	for _, name := range []string{"valid", "pagination", "redirect", "count", "origin"} {
		t.Run(name, func(t *testing.T) {
			r, _ := receiptFixture()
			calls := 0
			hc := &http.Client{Transport: oidcReadTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.URL.Host != "api.github.com" || req.URL.Scheme != "https" || req.Method != "GET" {
					t.Fatal("unexpected request")
				}
				h := make(http.Header)
				body := `{"id":11}`
				status := 200
				if calls == 1 {
					if req.URL.Path != "/repos/owner/repo/actions/runs/11" {
						t.Fatal("run route")
					}
				} else {
					if req.URL.Path != "/repos/owner/repo/actions/runs/11/attempts/1/jobs" {
						t.Fatal("attempt route")
					}
					body = `{"total_count":2,"jobs":[{"id":33,"run_id":11,"check_run_url":"https://api.github.com/repos/owner/repo/check-runs/44"},{"id":22,"run_id":11}]}`
					if name == "pagination" {
						h.Set("Link", `<https://api.github.com/next>; rel="next"`)
					}
					if name == "count" {
						body = `{"total_count":3,"jobs":[]}`
					}
				}
				if name == "redirect" {
					status = 302
					h.Set("Location", "https://unapproved.invalid/")
				}
				return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
			})}
			c := &httpGitHubRunnerClient{baseURL: "https://api.github.com", httpClient: hc}
			if name == "origin" {
				c.baseURL = "https://other.invalid"
			}
			out, err := (pilotOIDCAPIReader{c, "synthetic"}).ReadOIDCAttempt(t.Context(), r)
			if name == "valid" {
				if err != nil || len(out.Jobs) != 2 || out.Jobs[0].CheckRunURL != "https://api.github.com/repos/owner/repo/check-runs/44" {
					t.Fatal("projection", err)
				}
			} else if err == nil {
				t.Fatal("accepted")
			}
			if name == "redirect" && calls != 1 {
				t.Fatal("redirect followed")
			}
			if name == "origin" && calls != 0 {
				t.Fatal("origin called")
			}
			if hc.CheckRedirect != nil {
				t.Fatal("shared client mutated")
			}
		})
	}
}
