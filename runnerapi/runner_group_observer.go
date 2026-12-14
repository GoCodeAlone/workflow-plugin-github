package runnerapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

// RunnerGroupObserver checks current membership only. It is not evidence of
// runner ownership, job eligibility, readiness, or permission to dispatch.
type RunnerGroupObserver struct {
	binding           InstallationBinding
	organization      string
	groupID, runnerID int64
	resolve           InstallationCredentialResolver
	client            *http.Client
}

// NewRunnerGroupObserver requires the caller's verified installation binding
// and approved numeric group and runner IDs. It does not take a custom origin.
func NewRunnerGroupObserver(binding InstallationBinding, organization string, groupID, runnerID int64, resolve InstallationCredentialResolver, transport http.RoundTripper) (*RunnerGroupObserver, error) {
	org, err := parseOrganization(organization)
	if err != nil || org != organization || !approvedOrganization.MatchString(org) || !binding.valid() || groupID <= 0 || runnerID <= 0 || resolve == nil || transport == nil {
		return nil, ErrRunnerObservationRefused
	}
	client := &http.Client{
		Transport: transport, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &RunnerGroupObserver{binding: binding, organization: org, groupID: groupID, runnerID: runnerID, resolve: resolve, client: client}, nil
}

// ConfirmMembership confirms one numeric runner ID from a single complete
// group page. A hidden, incomplete, or oversize page cannot certify membership.
func (o *RunnerGroupObserver) ConfirmMembership(ctx context.Context) error {
	if o == nil || o.client == nil || o.resolve == nil || ctx == nil || ctx.Err() != nil {
		return ErrRunnerObservationRefused
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c, err := o.resolve(work, o.binding)
	if err != nil || c.binding != o.binding || !strings.EqualFold(c.organization, o.organization) ||
		strings.TrimSpace(c.token) == "" || !time.Now().Before(c.expires) || work.Err() != nil {
		return ErrRunnerObservationRefused
	}
	endpoint := fmt.Sprintf("%s/orgs/%s/actions/runner-groups/%d/runners?per_page=100", defaultGitHubAPIBaseURL, url.PathEscape(o.organization), o.groupID)
	req, err := http.NewRequestWithContext(work, http.MethodGet, endpoint, nil)
	if err != nil {
		return ErrRunnerObservationRefused
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	resp, err := o.client.Do(req)
	if err != nil || resp == nil || resp.Body == nil {
		return ErrRunnerObservationRefused
	}
	if resp.StatusCode != http.StatusOK || len(resp.Header.Values("Link")) != 0 || resp.ContentLength > maxRunnerObservationBytes {
		_ = resp.Body.Close()
		return ErrRunnerObservationRefused
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRunnerObservationBytes+1))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil || work.Err() != nil || !time.Now().Before(c.expires) ||
		len(body) > maxRunnerObservationBytes || !utf8.Valid(body) || !runnerGroupContains(body, o.runnerID) {
		return ErrRunnerObservationRefused
	}
	return nil
}

func runnerGroupContains(body []byte, runnerID int64) bool {
	fields, err := runnerObservationObject(body, "total_count", "runners")
	if err != nil {
		return false
	}
	var total *int
	var runners []json.RawMessage
	if json.Unmarshal(fields["total_count"], &total) != nil || total == nil || *total < 0 || *total > 100 ||
		json.Unmarshal(fields["runners"], &runners) != nil || runners == nil || len(runners) != *total {
		return false
	}
	seen := make(map[int64]bool, len(runners))
	for _, r := range runners {
		f, err := runnerObservationObject(r, "id")
		if err != nil {
			return false
		}
		var id *int64
		if json.Unmarshal(f["id"], &id) != nil || id == nil || *id <= 0 || seen[*id] {
			return false
		}
		seen[*id] = true
	}
	return seen[runnerID]
}
