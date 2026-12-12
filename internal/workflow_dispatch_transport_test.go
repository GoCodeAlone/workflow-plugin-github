package internal

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Use the real HTTP transport over in-memory connections: no listener, DNS,
// runner process, credential, or GitHub request is involved.
type dispatchPipeRequest struct {
	connection                          int
	method, path, authorization, cookie string
	body                                []byte
}

type dispatchPipeResponse struct {
	status int
	header http.Header
	body   string
	drop   bool
}

type dispatchPipeFixture struct {
	mu       sync.Mutex
	closed   bool
	conns    []net.Conn
	requests []dispatchPipeRequest
	errors   []error
	wg       sync.WaitGroup
	client   *http.Client
}

func newDispatchPipeFixture(t *testing.T, handle func(dispatchPipeRequest) dispatchPipeResponse) *dispatchPipeFixture {
	t.Helper()
	f := &dispatchPipeFixture{}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != "dispatch.invalid:80" {
				return nil, errors.New("unexpected fixture destination")
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.closed || len(f.conns) >= 16 {
				return nil, errors.New("fixture closed or connection limit reached")
			}
			client, server := net.Pipe()
			deadline := time.Now().Add(8 * time.Second)
			_ = client.SetDeadline(deadline)
			_ = server.SetDeadline(deadline)
			connection := len(f.conns)/2 + 1
			f.conns = append(f.conns, client, server)
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				defer server.Close()
				reader := bufio.NewReader(server)
				for {
					req, err := http.ReadRequest(reader)
					if err != nil {
						if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
							f.mu.Lock()
							if !f.closed {
								f.errors = append(f.errors, err)
							}
							f.mu.Unlock()
						}
						return
					}
					body, err := io.ReadAll(io.LimitReader(req.Body, 4097))
					_ = req.Body.Close()
					if err != nil || len(body) > 4096 {
						f.mu.Lock()
						f.errors = append(f.errors, errors.New("fixture request body refused"))
						f.mu.Unlock()
						return
					}
					observed := dispatchPipeRequest{connection, req.Method, req.URL.Path, req.Header.Get("Authorization"), req.Header.Get("Cookie"), body}
					f.mu.Lock()
					f.requests = append(f.requests, observed)
					f.mu.Unlock()
					result := handle(observed)
					// Drop only after the entire request was received, modelling
					// lost acknowledgment rather than a pre-send connection failure.
					if result.drop {
						return
					}
					response := &http.Response{
						StatusCode: result.status, ProtoMajor: 1, ProtoMinor: 1,
						Header: result.header, Body: io.NopCloser(strings.NewReader(result.body)),
						ContentLength: int64(len(result.body)), Request: req,
					}
					if err := response.Write(server); err != nil {
						f.mu.Lock()
						if !f.closed {
							f.errors = append(f.errors, err)
						}
						f.mu.Unlock()
						return
					}
				}
			}()
			return client, nil
		},
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	f.client = &http.Client{Transport: transport, Jar: jar, Timeout: 3 * time.Second}
	t.Cleanup(func() {
		f.mu.Lock()
		f.closed = true
		for _, conn := range f.conns {
			_ = conn.Close()
		}
		f.mu.Unlock()
		transport.CloseIdleConnections()
		done := make(chan struct{})
		go func() { f.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("fixture goroutines did not terminate")
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, err := range f.errors {
			t.Errorf("fixture connection: %v", err)
		}
	})
	return f
}

func TestWorkflowDispatchTransport(t *testing.T) {
	const sha = "0123456789abcdef0123456789abcdef01234567"
	const dispatchPath = "/repos/fixture/repository/actions/workflows/test.yml/dispatches"
	for _, tc := range []struct {
		name                string
		redirect            int
		drop                bool
		verificationFailure bool
	}{
		{name: "success"},
		{name: "redirect_307", redirect: http.StatusTemporaryRedirect},
		{name: "redirect_308", redirect: http.StatusPermanentRedirect},
		{name: "lost_acknowledgment", drop: true},
		{name: "verification_uncertain", verificationFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDispatchPipeFixture(t, func(req dispatchPipeRequest) dispatchPipeResponse {
				switch req.path {
				case "/warmup":
					return dispatchPipeResponse{status: 200, header: http.Header{"Set-Cookie": {"fixture=owned; Path=/"}}}
				case dispatchPath:
					if tc.redirect != 0 {
						return dispatchPipeResponse{status: tc.redirect, header: http.Header{"Location": {"/replayed"}}}
					}
					return dispatchPipeResponse{status: 200, drop: tc.drop, body: `{"workflow_run_id":7,"run_url":"https://dispatch.invalid/run/7","html_url":"https://dispatch.invalid/run/7"}`}
				case "/repos/fixture/repository/actions/runs/7":
					if tc.verificationFailure {
						return dispatchPipeResponse{status: 503}
					}
					return dispatchPipeResponse{status: 200, body: fmt.Sprintf(`{"id":7,"path":".github/workflows/test.yml","head_sha":%q}`, sha)}
				case "/policy-check":
					return dispatchPipeResponse{status: 307, header: http.Header{"Location": {"/policy-target"}}}
				case "/policy-target":
					return dispatchPipeResponse{status: 200}
				default:
					return dispatchPipeResponse{status: 500}
				}
			})
			var redirects atomic.Int32
			f.client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
				redirects.Add(1)
				return nil
			}
			clientBefore := *f.client
			c := &httpGitHubRunnerClient{baseURL: "http://dispatch.invalid", httpClient: f.client}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// Reuse an established connection for the POST, including lost-ack.
			if err := c.do(ctx, http.MethodGet, c.baseURL+"/warmup", nil, "fixture-token", 200, nil); err != nil {
				t.Fatal(err)
			}
			out, err := c.DispatchWorkflow(ctx, "fixture", "repository", "test.yml", "refs/heads/main", map[string]string{"fixture": "owned"}, ".github/workflows/test.yml", sha, "fixture-token")
			if tc.redirect != 0 || tc.drop {
				if err == nil || out.WorkflowRunID != 0 {
					t.Fatal("refused dispatch returned success or run identity")
				}
				if tc.redirect != 0 && !strings.Contains(err.Error(), "workflow dispatch redirects are forbidden") {
					t.Fatalf("wrong redirect failure: %v", err)
				}
			} else if tc.verificationFailure {
				if !errors.Is(err, errWorkflowDispatchVerificationUncertain) || out.WorkflowRunID != 7 || out.Verification != "uncertain" {
					t.Fatalf("lost verification did not retain uncertain run identity: %+v, %v", out, err)
				}
			} else if err != nil || out.WorkflowRunID != 7 || out.Verification != "verified" || out.ValidatedHeadSHA != sha {
				t.Fatalf("dispatch result = %+v, error = %v", out, err)
			}
			if f.client.Transport != clientBefore.Transport || f.client.Jar != clientBefore.Jar || f.client.Timeout != clientBefore.Timeout || redirects.Load() != 0 {
				t.Fatal("dispatch changed or invoked shared client redirect policy")
			}
			f.mu.Lock()
			requests := append([]dispatchPipeRequest(nil), f.requests...)
			f.mu.Unlock()
			posts, verificationGETs := 0, 0
			warmupConnection := 0
			for _, req := range requests {
				if req.path == "/warmup" {
					warmupConnection = req.connection
				}
				if req.method == http.MethodPost {
					posts++
					if warmupConnection == 0 || req.connection != warmupConnection {
						t.Fatal("dispatch did not reuse the warmup connection")
					}
					var body githubWorkflowDispatchRequest
					if req.path != dispatchPath || req.authorization != "Bearer fixture-token" || req.cookie != "fixture=owned" || json.Unmarshal(req.body, &body) != nil || body.Ref != "refs/heads/main" || len(body.Inputs) != 1 || body.Inputs["fixture"] != "owned" {
						t.Fatal("dispatch binding or preserved client jar changed")
					}
				} else if req.path != "/warmup" {
					verificationGETs++
				}
			}
			wantGETs := 1
			if tc.redirect != 0 || tc.drop {
				wantGETs = 0
			} else if tc.verificationFailure {
				wantGETs = workflowDispatchVerificationAttempts
			}
			if posts != 1 || verificationGETs != wantGETs {
				t.Fatalf("observed POSTs=%d verification GETs=%d; want 1 and %d", posts, verificationGETs, wantGETs)
			}
			if err := c.do(ctx, http.MethodGet, c.baseURL+"/policy-check", nil, "fixture-token", 200, nil); err != nil || redirects.Load() != 1 {
				t.Fatalf("shared client's original redirect callback changed: %v", err)
			}
		})
	}
}

func TestWorkflowDispatchOtherTrafficRetainsRedirectPolicy(t *testing.T) {
	f := newDispatchPipeFixture(t, func(req dispatchPipeRequest) dispatchPipeResponse {
		if req.path == "/get" || req.path == "/delete" {
			return dispatchPipeResponse{status: 307, header: http.Header{"Location": {req.path + "-target"}}}
		}
		if req.path == "/delete-target" {
			return dispatchPipeResponse{status: 204}
		}
		return dispatchPipeResponse{status: 200}
	})
	var redirects atomic.Int32
	f.client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		redirects.Add(1)
		return nil
	}
	c := &httpGitHubRunnerClient{baseURL: "http://dispatch.invalid", httpClient: f.client}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.do(ctx, http.MethodGet, c.baseURL+"/get", nil, "fixture-token", 200, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.doRunnerDelete(ctx, c.baseURL+"/delete", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	if redirects.Load() != 2 {
		t.Fatal("ordinary GET or cleanup redirect policy changed")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) != 4 || f.requests[0].method != "GET" || f.requests[1].method != "GET" || f.requests[2].method != "DELETE" || f.requests[3].method != "DELETE" {
		t.Fatal("ordinary GET or cleanup request sequence changed")
	}
}
