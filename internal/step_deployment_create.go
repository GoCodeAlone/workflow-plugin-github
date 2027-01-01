package internal

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/google/go-github/v69/github"

	sdk "github.com/GoCodeAlone/workflow/plugin/external/sdk"
)

// deploymentCreateStep implements sdk.StepInstance.
// It creates a GitHub deployment.
//
// Config:
//
//	owner:       "GoCodeAlone"
//	repo:        "workflow"
//	ref:         "main"
//	environment: "production"
//	description: "Deploy v1.2.0"
//	auto_merge:  false
//	token:       "${GITHUB_TOKEN}"
type deploymentCreateStep struct {
	name      string
	config    deploymentCreateConfig
	newClient func(string) *SDKClient
}

type deploymentCreateConfig struct {
	Owner       string `yaml:"owner"`
	Repo        string `yaml:"repo"`
	Ref         string `yaml:"ref"`
	Environment string `yaml:"environment"`
	Description string `yaml:"description"`
	AutoMerge   bool   `yaml:"auto_merge"`
	Token       string `yaml:"token"`
}

func newDeploymentCreateStep(name string, raw map[string]any) (*deploymentCreateStep, error) {
	var cfg deploymentCreateConfig
	cfg.Owner, _ = raw["owner"].(string)
	if cfg.Owner == "" {
		return nil, fmt.Errorf("step.gh_deployment_create %q: config.owner is required", name)
	}
	cfg.Repo, _ = raw["repo"].(string)
	if cfg.Repo == "" {
		return nil, fmt.Errorf("step.gh_deployment_create %q: config.repo is required", name)
	}
	cfg.Ref, _ = raw["ref"].(string)
	if cfg.Ref == "" {
		cfg.Ref = "main"
	}
	cfg.Environment, _ = raw["environment"].(string)
	if strings.TrimSpace(cfg.Environment) == "" {
		return nil, fmt.Errorf("step.gh_deployment_create %q: config.environment is required", name)
	}
	cfg.Description, _ = raw["description"].(string)
	if value, exists := raw["auto_merge"]; exists {
		autoMerge, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("step.gh_deployment_create %q: config.auto_merge must be a boolean", name)
		}
		cfg.AutoMerge = autoMerge
	}
	// The current typed contract does not permit overriding required contexts.
	// Never translate an absent or unsupported setting into an empty bypass.
	if _, exists := raw["required_contexts"]; exists {
		return nil, fmt.Errorf("step.gh_deployment_create %q: config.required_contexts is unsupported; GitHub default status checks apply", name)
	}
	cfg.Token, _ = raw["token"].(string)
	cfg.Token = os.ExpandEnv(cfg.Token)
	return &deploymentCreateStep{name: name, config: cfg, newClient: NewSDKClient}, nil
}

func (s *deploymentCreateStep) Execute(
	ctx context.Context,
	triggerData map[string]any,
	stepOutputs map[string]map[string]any,
	current map[string]any,
	_ map[string]any,
	_ map[string]any,
) (*sdk.StepResult, error) {
	token := s.config.Token
	if token == "" {
		return errorResult("GITHUB_TOKEN is not configured"), nil
	}
	owner, ownerOK := resolveDeploymentTargetField(s.config.Owner, triggerData, stepOutputs, current)
	repo, repoOK := resolveDeploymentTargetField(s.config.Repo, triggerData, stepOutputs, current)
	if !ownerOK || !repoOK || !validDeploymentPathSegment(owner) || !validDeploymentPathSegment(repo) {
		return errorResult("deployment owner and repository must resolve to explicit path segments"), nil
	}
	ref := resolveField(s.config.Ref, triggerData, stepOutputs, current)
	env, ok := resolveDeploymentTargetField(s.config.Environment, triggerData, stepOutputs, current)
	if !ok {
		return errorResult("deployment environment must resolve to an explicit nonempty string"), nil
	}
	desc := resolveField(s.config.Description, triggerData, stepOutputs, current)

	client := s.newClient(token)
	dep, response, err := client.GH.Repositories.CreateDeployment(ctx, owner, repo, &github.DeploymentRequest{
		Ref:         github.Ptr(ref),
		Environment: github.Ptr(env),
		Description: github.Ptr(desc),
		AutoMerge:   github.Ptr(s.config.AutoMerge),
	})
	// GitHub returns 202 for an automatic branch merge, not a deployment.
	// The pinned SDK surfaces this as AcceptedError, but still returns the
	// HTTP response. Do not mistake that mutation for a deployment or retry.
	if response != nil && response.StatusCode == http.StatusAccepted {
		if s.config.AutoMerge {
			return errorResult("branch merge response received; deployment not created"), nil
		}
		return errorResult("deployment outcome unknown: unexpected branch merge response"), nil
	}
	if response != nil && (response.StatusCode == http.StatusConflict || response.StatusCode == http.StatusUnprocessableEntity) {
		return errorResult("create deployment refused: status checks, merge conflict or validation"), nil
	}
	if err != nil || response == nil || response.StatusCode != http.StatusCreated {
		return errorResult("deployment outcome unknown: creation not confirmed"), nil
	}
	if dep == nil || dep.GetID() <= 0 || dep.GetEnvironment() != env || dep.GetRef() != ref || !validDeploymentSHA(dep.GetSHA()) || !validDeploymentReceiptURL(client.GH.BaseURL, owner, repo, dep.GetID(), dep.GetURL()) {
		return errorResult("deployment outcome unknown: invalid creation receipt"), nil
	}
	// A request using a full commit identity must not accept a different
	// resolved commit. Named branches/tags retain the returned commit SHA.
	if validDeploymentSHA(ref) && !strings.EqualFold(dep.GetSHA(), ref) {
		return errorResult("deployment outcome unknown: commit identity mismatch"), nil
	}

	return &sdk.StepResult{
		Output: map[string]any{
			"deployment_id": dep.GetID(),
			"environment":   dep.GetEnvironment(),
			"ref":           dep.GetRef(),
			"sha":           dep.GetSHA(),
			"url":           dep.GetURL(),
		},
	}, nil
}

// validDeploymentPathSegment admits repository identity without allowing a
// configured name to become a different SDK request path.
func validDeploymentPathSegment(value string) bool {
	if value == "" || value == "." || value == ".." {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

// validDeploymentReceiptURL binds the emitted resource URL to the already
// configured SDK API origin and base path. No response URL is followed. A
// successful status with a foreign or malformed resource identity is unknown.
func validDeploymentReceiptURL(base *url.URL, owner, repo string, id int64, value string) bool {
	if base == nil || base.Scheme != "https" || base.Host == "" || base.User != nil ||
		base.Opaque != "" || base.RawPath != "" || base.RawQuery != "" || base.ForceQuery ||
		base.Fragment != "" || base.RawFragment != "" || !strings.HasSuffix(base.Path, "/") ||
		id <= 0 || !validDeploymentPathSegment(owner) || !validDeploymentPathSegment(repo) ||
		strings.Contains(value, "#") {
		return false
	}
	received, err := url.Parse(value)
	if err != nil || received.Scheme != "https" || received.Host == "" || received.User != nil ||
		received.Opaque != "" || received.RawPath != "" || received.RawQuery != "" || received.ForceQuery ||
		received.Fragment != "" || received.RawFragment != "" {
		return false
	}
	// DNS/port case folding is ASCII only; no Unicode confusable host alias.
	for _, host := range []string{base.Host, received.Host} {
		for i := 0; i < len(host); i++ {
			if host[i] >= 128 {
				return false
			}
		}
	}
	if !strings.EqualFold(received.Host, base.Host) {
		return false
	}
	prefix := base.Path + "repos/"
	if !strings.HasPrefix(received.Path, prefix) {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(received.Path, prefix), "/")
	return len(parts) == 4 && validDeploymentPathSegment(parts[0]) && validDeploymentPathSegment(parts[1]) &&
		strings.EqualFold(parts[0], owner) && strings.EqualFold(parts[1], repo) &&
		parts[2] == "deployments" && parts[3] == strconv.FormatInt(id, 10)
}

// validDeploymentSHA checks the GitHub commit object's full SHA-1 shape.
// The deployment receipt is not evidence of completed deployment execution.
func validDeploymentSHA(value string) bool {
	if len(value) != 40 || value == strings.Repeat("0", 40) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// resolveDeploymentTargetField resolves existing field references once from
// their source expression. A missing, non-string, empty or still-templated value
// cannot identify an explicit deployment target. Never recursively interpret data as templates
// or fall back to a provider's implicit target.
func resolveDeploymentTargetField(value string, triggerData map[string]any, stepOutputs map[string]map[string]any, current map[string]any) (string, bool) {
	var out strings.Builder
	for {
		start := strings.Index(value, "{{")
		if start < 0 {
			out.WriteString(value)
			break
		}
		out.WriteString(value[:start])
		value = value[start+2:]
		end := strings.Index(value, "}}")
		if end < 0 {
			return "", false
		}
		raw, found := lookupRef(strings.TrimSpace(value[:end]), triggerData, stepOutputs, current)
		resolved, ok := raw.(string)
		if !found || !ok || strings.TrimSpace(resolved) == "" {
			return "", false
		}
		out.WriteString(resolved)
		value = value[end+2:]
	}
	env := out.String()
	if strings.TrimSpace(env) == "" || strings.Contains(env, "{{") || strings.Contains(env, "}}") {
		return "", false
	}
	return env, true
}
