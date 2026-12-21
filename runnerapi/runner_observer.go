package runnerapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
)

var ErrRunnerObservationRefused = errors.New("runner observation refused")

// Inputs must come from the caller's durable operation and approved target.
// A matching observation is not independent proof of ownership.
type RunnerObservationTarget struct {
	Organization string
	RunnerID     int64
	RunnerName   string
	Labels       []string
}

type RunnerObserver struct {
	binding InstallationBinding
	target  RunnerObservationTarget
	resolve InstallationCredentialResolver
	client  GitHubRunnerClient
}

func NewRunnerObserver(
	binding InstallationBinding,
	target RunnerObservationTarget,
	resolve InstallationCredentialResolver,
	transport http.RoundTripper,
) (*RunnerObserver, error) {
	org, err := parseOrganization(target.Organization)
	if err != nil || org != target.Organization || !binding.valid() ||
		target.RunnerID <= 0 || strings.TrimSpace(target.RunnerName) == "" ||
		target.RunnerName != strings.TrimSpace(target.RunnerName) ||
		resolve == nil || transport == nil ||
		!exactRunnerObservationLabels(target.Labels, target.Labels) {
		return nil, ErrRunnerObservationRefused
	}
	target.Labels = append([]string(nil), target.Labels...)
	return &RunnerObserver{
		binding: binding,
		target:  target,
		resolve: resolve,
		client: &httpGitHubRunnerClient{
			baseURL: defaultGitHubAPIBaseURL,
			httpClient: &http.Client{
				Transport: runnerObservationTransport{base: transport},
				Timeout:   30 * time.Second,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				},
			},
		},
	}, nil
}

// Observe performs one exact numeric-ID GET, with no application retry.
// It never creates, acknowledges, dispatches or removes a runner.
func (o *RunnerObserver) Observe(ctx context.Context) (GitHubOrgRunner, error) {
	if o == nil || o.client == nil || o.resolve == nil ||
		ctx == nil || ctx.Err() != nil {
		return GitHubOrgRunner{}, ErrRunnerObservationRefused
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	credential, err := o.resolve(work, o.binding)
	if err != nil || credential.binding != o.binding ||
		!strings.EqualFold(credential.organization, o.target.Organization) ||
		strings.TrimSpace(credential.token) == "" ||
		!time.Now().Before(credential.expires) || work.Err() != nil {
		return GitHubOrgRunner{}, ErrRunnerObservationRefused
	}
	got, err := o.client.GetOrgRunner(
		work, o.target.Organization, o.target.RunnerID, credential.token,
	)
	if err != nil || work.Err() != nil ||
		!time.Now().Before(credential.expires) ||
		got.ID != o.target.RunnerID || got.Name != o.target.RunnerName ||
		!exactRunnerObservationLabels(o.target.Labels, got.Labels) ||
		(got.Status != "online" && got.Status != "offline") {
		return GitHubOrgRunner{}, ErrRunnerObservationRefused
	}
	got.Labels = append([]string(nil), got.Labels...)
	return got, nil
}

func exactRunnerObservationLabels(want, got []string) bool {
	if len(want) == 0 || len(want) > maxPreflightExistingLabels ||
		len(want) != len(got) {
		return false
	}
	expected := make(map[string]struct{}, len(want))
	for _, label := range want {
		if label == "" || label != strings.TrimSpace(label) {
			return false
		}
		key := runnerObservationLabelKey(label)
		if _, exists := expected[key]; exists {
			return false
		}
		expected[key] = struct{}{}
	}
	seen := make(map[string]struct{}, len(got))
	for _, label := range got {
		key := runnerObservationLabelKey(label)
		if _, exists := expected[key]; !exists {
			return false
		}
		if _, exists := seen[key]; exists {
			return false
		}
		seen[key] = struct{}{}
	}
	return true
}

// GitHub runner and scheduling labels are case-insensitive, including the
// platform-supplied "Linux" spelling. Approved labels use ASCII; fold only
// ASCII case so a non-ASCII lookalike cannot alias an approved ASCII label.
// Preserve every other byte and reject duplicate keys on both sides.
func runnerObservationLabelKey(label string) string {
	b := []byte(label)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}
