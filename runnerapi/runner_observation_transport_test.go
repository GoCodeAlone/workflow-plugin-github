package runnerapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type observationRoundTripper func(*http.Request) (*http.Response, error)

func (f observationRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type observationBody struct {
	*strings.Reader
	closed   bool
	closeErr error
}

func (b *observationBody) Close() error {
	b.closed = true
	return b.closeErr
}

func TestRunnerObservationEvidenceBoundary(t *testing.T) {
	const valid = `{"id":42,"name":"runner","status":"online","busy":false,` +
		`"labels":[{"name":"linux","type":"system"}],"os":"linux",` +
		`"extra":{"future":[true,null,1]}}`

	cases := []struct {
		name, body string
		ok         bool
	}{
		{"ordinary_unknown_fields", valid, true},
		{"busy_true", strings.Replace(valid, `"busy":false`, `"busy":true`, 1), true},
		{"missing_busy", strings.Replace(valid, `"busy":false,`, "", 1), false},
		{"null_busy", strings.Replace(valid, `"busy":false`, `"busy":null`, 1), false},
		{"string_busy", strings.Replace(valid, `"busy":false`, `"busy":"false"`, 1), false},
		{"duplicate_busy", strings.Replace(valid, `"busy":false`,
			`"busy":true,"busy":false`, 1), false},
		{"duplicate_id", strings.Replace(valid, `"id":42`,
			`"id":41,"id":42`, 1), false},
		{"duplicate_name", strings.Replace(valid, `"name":"runner"`,
			`"name":"other","name":"runner"`, 1), false},
		{"duplicate_status", strings.Replace(valid, `"status":"online"`,
			`"status":"offline","status":"online"`, 1), false},
		{"duplicate_labels", strings.Replace(valid, `"labels":`,
			`"labels":[],"labels":`, 1), false},
		{"duplicate_label_name", strings.Replace(valid, `"name":"linux"`,
			`"name":"other","name":"linux"`, 1), false},
		{"case_alias_busy", strings.Replace(valid, `"busy":false`, `"busy":true,"Busy":false`, 1), false},
		{"case_alias_label", strings.Replace(valid, `"name":"linux"`, `"name":"linux","Name":"other"`, 1), false},
		{"null_labels", strings.Replace(valid,
			`[{"name":"linux","type":"system"}]`, `null`, 1), false},
		{"extra_document", valid + `{}`, false},
		{"trailing_garbage", valid + `x`, false},
		{"trailing_whitespace", valid + "\n\t ", true},
		{"oversize", valid + strings.Repeat(" ", maxRunnerObservationBytes), false},
		{"invalid_utf8", valid + string([]byte{0xff}), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := &observationBody{Reader: strings.NewReader(tc.body)}
			calls := 0
			transport := runnerObservationTransport{
				base: observationRoundTripper(func(*http.Request) (*http.Response, error) {
					calls++
					return &http.Response{
						StatusCode:    http.StatusOK,
						Body:          body,
						ContentLength: -1, // Exercise bounded streaming reads.
					}, nil
				}),
			}
			req, err := http.NewRequestWithContext(context.Background(),
				http.MethodGet, "https://api.github.com/orgs/Example/actions/runners/42", nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := transport.RoundTrip(req)
			if calls != 1 || !body.closed {
				t.Fatal("exchange or response closure changed")
			}
			if !tc.ok {
				if !errors.Is(err, ErrRunnerObservationRefused) || resp != nil {
					t.Fatal("invalid evidence escaped")
				}
				return
			}
			if err != nil || resp == nil {
				t.Fatal("ordinary evidence refused")
			}
			got, err := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			if err != nil || closeErr != nil || string(got) != tc.body {
				t.Fatal("validated evidence changed")
			}
		})
	}
}

func TestRunnerObservationCloseFailureRefuses(t *testing.T) {
	body := &observationBody{
		Reader: strings.NewReader(
			`{"id":42,"name":"runner","status":"online","busy":false,"labels":[]}`),
		closeErr: errors.New("synthetic close failure"),
	}
	transport := runnerObservationTransport{
		base: observationRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
		}),
	}
	req, _ := http.NewRequest(http.MethodGet,
		"https://api.github.com/orgs/Example/actions/runners/42", nil)
	resp, err := transport.RoundTrip(req)
	if !body.closed || resp != nil || !errors.Is(err, ErrRunnerObservationRefused) {
		t.Fatal("uncertain close accepted")
	}
}
