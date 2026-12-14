package runnerapi

import (
	"bytes"
	"io"
	"net/http"
	"unicode/utf8"
)

// Only the bound dispatcher uses this cap. The underlying approved workflow
// preflight, dispatch, and verification methods accept HTTP 200 JSON objects.
const maxApprovedDispatchResponseBytes = 1 << 20

type approvedDispatchEvidenceTransport struct {
	base http.RoundTripper
}

func (t approvedDispatchEvidenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.base == nil || req == nil || req.Context().Err() != nil {
		return nil, ErrApprovedDispatchRefused
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, ErrApprovedDispatchRefused
	}
	if resp.StatusCode != http.StatusOK || resp.ContentLength > maxApprovedDispatchResponseBytes {
		_ = resp.Body.Close()
		return nil, ErrApprovedDispatchRefused
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxApprovedDispatchResponseBytes+1))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil || req.Context().Err() != nil ||
		len(body) > maxApprovedDispatchResponseBytes || !utf8.Valid(body) {
		return nil, ErrApprovedDispatchRefused
	}
	if _, err := approvedInputObject(body); err != nil {
		return nil, ErrApprovedDispatchRefused
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp, nil
}
