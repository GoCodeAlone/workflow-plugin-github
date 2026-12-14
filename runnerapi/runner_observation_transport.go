package runnerapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"
)

const maxRunnerObservationBytes = 64 << 10

// Used only by RunnerObserver, whose client refuses redirects.
// Credential resolution uses its separately configured transport.
type runnerObservationTransport struct {
	base http.RoundTripper
}

func (t runnerObservationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.base == nil || req == nil || req.Context().Err() != nil {
		return nil, ErrRunnerObservationRefused
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, ErrRunnerObservationRefused
	}
	if resp == nil || resp.Body == nil {
		return nil, ErrRunnerObservationRefused
	}
	if resp.StatusCode != http.StatusOK ||
		resp.ContentLength > maxRunnerObservationBytes {
		_ = resp.Body.Close()
		return nil, ErrRunnerObservationRefused
	}

	body, readErr := io.ReadAll(io.LimitReader(
		resp.Body, maxRunnerObservationBytes+1,
	))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil ||
		req.Context().Err() != nil ||
		len(body) > maxRunnerObservationBytes ||
		validateRunnerObservationJSON(body) != nil {
		return nil, ErrRunnerObservationRefused
	}

	// The existing typed reader receives only a complete, bounded document.
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp, nil
}

func validateRunnerObservationJSON(body []byte) error {
	if !utf8.Valid(body) {
		return ErrRunnerObservationRefused
	}
	fields, err := runnerObservationObject(body,
		"id", "name", "status", "busy", "labels")
	if err != nil {
		return ErrRunnerObservationRefused
	}

	// A missing or null Busy value is not evidence that the runner is idle.
	var busy *bool
	if json.Unmarshal(fields["busy"], &busy) != nil || busy == nil {
		return ErrRunnerObservationRefused
	}

	var labels []json.RawMessage
	if json.Unmarshal(fields["labels"], &labels) != nil || labels == nil {
		return ErrRunnerObservationRefused
	}
	for _, label := range labels {
		values, err := runnerObservationObject(label, "name")
		if err != nil {
			return ErrRunnerObservationRefused
		}
		var name *string
		if json.Unmarshal(values["name"], &name) != nil || name == nil {
			return ErrRunnerObservationRefused
		}
	}
	return nil
}

// Unknown GitHub fields remain permitted. Required control fields must each
// occur exactly once. Each value is parsed before the next key is consumed.
func runnerObservationObject(
	body []byte, required ...string,
) (map[string]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil, ErrRunnerObservationRefused
	}
	wanted := make(map[string]bool, len(required))
	for _, key := range required {
		wanted[key] = true
	}
	values := make(map[string]json.RawMessage, len(required))
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, ErrRunnerObservationRefused
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return nil, ErrRunnerObservationRefused
		}
		for canonical := range wanted {
			if key != canonical && strings.EqualFold(key, canonical) {
				return nil, ErrRunnerObservationRefused
			}
		}
		if wanted[key] {
			if _, duplicate := values[key]; duplicate {
				return nil, ErrRunnerObservationRefused
			}
			values[key] = value
		}
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim('}') {
		return nil, ErrRunnerObservationRefused
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, ErrRunnerObservationRefused
	}
	if len(values) != len(wanted) {
		return nil, ErrRunnerObservationRefused
	}
	return values, nil
}
