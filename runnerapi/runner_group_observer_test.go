package runnerapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRunnerGroupObserverMembership(t *testing.T) {
	for _, tt := range []struct {
		name, body string
		code       int
		link       bool
	}{
		{"member", `{"total_count":2,"runners":[{"id":7,"name":"ignored"},{"id":42}]}`, 200, false},
		{"absent", `{"total_count":1,"runners":[{"id":43}]}`, 200, false},
		{"wrong_count", `{"total_count":2,"runners":[{"id":42}]}`, 200, false},
		{"pagination", `{"total_count":1,"runners":[{"id":42}]}`, 200, true},
		{"duplicate_id", `{"total_count":2,"runners":[{"id":42},{"id":42}]}`, 200, false},
		{"duplicate_key", `{"total_count":1,"runners":[{"id":42,"id":43}]}`, 200, false},
		{"null_id", `{"total_count":2,"runners":[{"id":42},{"id":null}]}`, 200, false},
		{"revocation", `{"total_count":1,"runners":[{"id":42}]}`, 403, false},
		{"redirect", `{"total_count":1,"runners":[{"id":42}]}`, 307, false},
		{"not_found", `{"total_count":1,"runners":[{"id":42}]}`, 404, false},
		{"cancel_before_response", `{"total_count":1,"runners":[{"id":42}]}`, 200, false},
		{"wrong_org", `{"total_count":1,"runners":[{"id":42}]}`, 200, false},
		{"wrong_binding", `{"total_count":1,"runners":[{"id":42}]}`, 200, false},
		{"expired", `{"total_count":1,"runners":[{"id":42}]}`, 200, false},
		{"invalid_group", `{"total_count":1,"runners":[{"id":42}]}`, 200, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic-ref"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			group := int64(9)
			if tt.name == "invalid_group" {
				group = 0
			}
			calls := 0
			rt := approvedCreateTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "GET" || r.URL.String() != "https://api.github.com/orgs/Example/actions/runner-groups/9/runners?per_page=100" ||
					r.Body != nil || r.Header.Get("Authorization") != "Bearer synthetic-token" ||
					r.Header.Get("X-GitHub-Api-Version") != "2026-03-10" {
					t.Fatal("unexpected request")
				}
				if _, ok := r.Context().Deadline(); !ok {
					t.Fatal("missing deadline")
				}
				if tt.name == "cancel_before_response" {
					cancel()
				}
				h := make(http.Header)
				if tt.link {
					h.Set("Link", `<https://api.github.com/page2>; rel="next"`)
				}
				h.Set("Location", "https://invalid.example/other")
				return &http.Response{StatusCode: tt.code, Header: h, Body: io.NopCloser(strings.NewReader(tt.body)), Request: r}, nil
			})
			resolve := func(_ context.Context, bind InstallationBinding) (InstallationCredential, error) {
				if bind != b {
					t.Fatal("binding changed")
				}
				org, exp := "Example", time.Now().Add(time.Minute)
				if tt.name == "wrong_org" {
					org = "Foreign"
				}
				if tt.name == "wrong_binding" {
					bind.Generation++
				}
				if tt.name == "expired" {
					exp = time.Now().Add(-time.Minute)
				}
				return NewInstallationCredential(bind, org, "synthetic-token", exp)
			}
			o, err := NewRunnerGroupObserver(b, "Example", group, 42, resolve, rt)
			if tt.name == "invalid_group" {
				if !errors.Is(err, ErrRunnerObservationRefused) {
					t.Fatal("invalid group admitted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			err = o.ConfirmMembership(ctx)
			if tt.name == "member" {
				if err != nil || calls != 1 {
					t.Fatal("membership not confirmed")
				}
				return
			}
			want := 1
			if tt.name == "wrong_org" || tt.name == "wrong_binding" || tt.name == "expired" {
				want = 0
			}
			if !errors.Is(err, ErrRunnerObservationRefused) || calls != want {
				t.Fatalf("expected refusal, calls=%d", calls)
			}
		})
	}
}

func TestRunnerGroupObserverPathAndZeroValue(t *testing.T) {
	b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic-ref"}
	for _, org := range []string{"Example?x", "Example#tail", "Example%2Fother", "..", "-Example", "Example-"} {
		t.Run(org, func(t *testing.T) {
			resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
				t.Fatal("unexpected resolve")
				return InstallationCredential{}, nil
			}
			tx := approvedCreateTestTransport(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected network"); return nil, nil })
			if _, err := NewRunnerGroupObserver(b, org, 9, 42, resolve, tx); !errors.Is(err, ErrRunnerObservationRefused) {
				t.Fatal("invalid segment admitted")
			}
		})
	}
	for _, o := range []*RunnerGroupObserver{nil, {}} {
		if !errors.Is(o.ConfirmMembership(context.Background()), ErrRunnerObservationRefused) {
			t.Fatal("zero observer admitted")
		}
	}
}

type runnerGroupTestBody struct {
	io.Reader
	onRead func()
	closed bool
}

func (b *runnerGroupTestBody) Read(p []byte) (int, error) {
	if b.onRead != nil {
		b.onRead()
		b.onRead = nil
	}
	return b.Reader.Read(p)
}

func (b *runnerGroupTestBody) Close() error { b.closed = true; return nil }

func TestRunnerGroupObserverBodyBoundaries(t *testing.T) {
	for _, mode := range []string{"declared_limit", "stream_limit", "cancel_during_read"} {
		t.Run(mode, func(t *testing.T) {
			b := InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic-ref"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			body := &runnerGroupTestBody{Reader: strings.NewReader(`{"total_count":1,"runners":[{"id":42}]}`)}
			length := int64(-1)
			switch mode {
			case "declared_limit":
				length = maxRunnerObservationBytes + 1
			case "stream_limit":
				body.Reader = strings.NewReader(strings.Repeat(" ", maxRunnerObservationBytes+1))
			case "cancel_during_read":
				body.onRead = cancel
			}
			rt := approvedCreateTestTransport(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body, ContentLength: length, Request: r}, nil
			})
			resolve := func(context.Context, InstallationBinding) (InstallationCredential, error) {
				return NewInstallationCredential(b, "Example", "synthetic-token", time.Now().Add(time.Minute))
			}
			o, err := NewRunnerGroupObserver(b, "Example", 9, 42, resolve, rt)
			if err != nil {
				t.Fatal(err)
			}
			if !errors.Is(o.ConfirmMembership(ctx), ErrRunnerObservationRefused) || !body.closed {
				t.Fatal("expected refusal and closing response body")
			}
		})
	}
}
