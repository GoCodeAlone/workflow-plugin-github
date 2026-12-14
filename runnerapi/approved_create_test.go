package runnerapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

type approvedCreateTestTransport func(*http.Request) (*http.Response, error)

func (f approvedCreateTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// Embedded nil methods deliberately fail if the facade calls an unexpected API.
type approvedCreateTestClient struct {
	cancel context.CancelFunc
	GitHubRunnerClient
	target              GitHubRunnerProviderPreflightRequest
	preflights, creates int
	drift, lost         bool
}

func (f *approvedCreateTestClient) PreflightOrg(
	_ context.Context, req GitHubRunnerProviderPreflightRequest, _ string,
) (GitHubRunnerProviderPreflight, error) {
	f.preflights++
	f.target = req
	sha := req.ApprovedDispatchHeadSHA
	if f.drift {
		sha = strings.Repeat("b", 40)
	}
	return GitHubRunnerProviderPreflight{
		ActionsEnabled: true, SelfHostedAllowed: true,
		RunnerGroupID: 7, Ref: req.Ref,
		ResolvedWorkflowPath: ".github/workflows/test.yml",
		ResolvedRefSHA:       sha,
	}, nil
}

func (f *approvedCreateTestClient) GenerateOrgJITConfig(
	_ context.Context, req GitHubRunnerJITConfigRequest, _ string,
) (GitHubRunnerJITConfig, error) {
	f.creates++
	if req.Organization != f.target.Organization ||
		req.RunnerName != f.target.RunnerName || req.RunnerGroupID != 7 {
		return GitHubRunnerJITConfig{}, errors.New("synthetic target mismatch")
	}
	if f.cancel != nil {
		f.cancel()
	}
	if f.lost {
		return GitHubRunnerJITConfig{}, errors.New("synthetic lost reply")
	}
	return GitHubRunnerJITConfig{
		RunnerID: 42, RunnerName: req.RunnerName,
		EncodedJITConfig: "synthetic-jit",
	}, nil
}

func TestApprovedCreateFacade(t *testing.T) {
	for _, mode := range []string{"success", "binding", "drift", "lost", "cancel_after_post"} {
		t.Run(mode, func(t *testing.T) {
			binding := InstallationBinding{AppID: 1, AccountID: 2,
				InstallationID: 3, Generation: 1, CredentialRef: "synthetic"}
			name := "wfc-test-ghp-linux-one"
			target := GitHubRunnerProviderPreflightRequest{
				DispatchContract:        ApprovedDispatchContractV1,
				ApprovedDispatchHeadSHA: strings.Repeat("a", 40),
				Organization:            "Example", Repository: "Example/Private",
				Workflow: "test.yml", Ref: "refs/heads/main",
				RunnerName: name, RunnerGroup: "synthetic",
				Labels: []string{"self-hosted", "linux", name,
					"wfc-ghp-test", "wfc-ghp-ephemeral"},
			}
			resolver := func(context.Context, InstallationBinding) (InstallationCredential, error) {
				resolved := binding
				if mode == "binding" {
					resolved.AccountID++
				}
				return NewInstallationCredential(
					resolved, "Example", "synthetic-only", time.Now().Add(time.Minute),
				)
			}
			facade, err := NewApprovedCreate(binding, target, resolver,
				approvedCreateTestTransport(func(*http.Request) (*http.Response, error) {
					t.Fatal("unexpected HTTP")
					return nil, errors.New("unreachable")
				}))
			if err != nil {
				t.Fatal(err)
			}
			fake := &approvedCreateTestClient{drift: mode == "drift", lost: mode == "lost"}
			facade.client = fake
			target.Labels[0] = "caller-mutated"
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "cancel_after_post" {
				fake.cancel = cancel
			}
			result, err := facade.Create(ctx)
			switch mode {
			case "success":
				if err != nil || fake.creates != 1 ||
					result.RunnerID != 42 || result.EncodedJITConfig != "synthetic-jit" {
					t.Fatal("approved creation failed")
				}
			case "lost", "cancel_after_post":
				if !errors.Is(err, ErrApprovedCreateUnknown) ||
					fake.creates != 1 || result.EncodedJITConfig != "" {
					t.Fatal("lost creation reply did not remain unknown")
				}
			default:
				if !errors.Is(err, ErrApprovedCreateRefused) || fake.creates != 0 {
					t.Fatal("refused target reached mutation")
				}
			}
			if fake.preflights > 0 && fake.target.Labels[0] != "self-hosted" {
				t.Fatal("caller changed pinned labels")
			}
			before := fake.creates
			if _, err := facade.Create(context.Background()); err == nil ||
				fake.creates != before {
				t.Fatal("single-use facade retried")
			}
		})
	}
}

func TestApprovedCreateZeroValueRefuses(t *testing.T) {
	var facade ApprovedCreate
	if _, err := facade.Create(context.Background()); !errors.Is(err, ErrApprovedCreateRefused) {
		t.Fatalf("zero-value create must refuse: %v", err)
	}
}
