package internal

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/google/go-github/v69/github"
	"golang.org/x/crypto/nacl/box"

	sdk "github.com/GoCodeAlone/workflow/plugin/external/sdk"
)

// secretSetStep implements sdk.StepInstance.
// It sets a repository or organization secret, encrypting the value with
// the repo's public key before upload (as required by GitHub's API).
//
// Config:
//
//	owner:  "GoCodeAlone"
//	repo:   "workflow"          # omit for org-level secrets
//	name:   "DATABASE_URL"
//	value:  "${DATABASE_URL}"   # env var reference or literal
//	token:  "${GITHUB_TOKEN}"
type secretSetStep struct {
	name   string
	config secretSetConfig
}

type secretSetConfig struct {
	Owner string `yaml:"owner"`
	Repo  string `yaml:"repo"`
	Name  string `yaml:"name"`
	Value string `yaml:"value"`
	Token string `yaml:"token"`
}

func newSecretSetStep(name string, raw map[string]any) (*secretSetStep, error) {
	var cfg secretSetConfig
	cfg.Owner, _ = raw["owner"].(string)
	if cfg.Owner == "" {
		return nil, fmt.Errorf("step.gh_secret_set %q: config.owner is required", name)
	}
	cfg.Repo, _ = raw["repo"].(string)
	cfg.Name, _ = raw["name"].(string)
	if cfg.Name == "" {
		return nil, fmt.Errorf("step.gh_secret_set %q: config.name is required", name)
	}
	cfg.Value, _ = raw["value"].(string)
	cfg.Token, _ = raw["token"].(string)
	cfg.Token = os.ExpandEnv(cfg.Token)
	return &secretSetStep{name: name, config: cfg}, nil
}

func (s *secretSetStep) Execute(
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
	owner := resolveField(s.config.Owner, triggerData, stepOutputs, current)
	repo := resolveField(s.config.Repo, triggerData, stepOutputs, current)
	secretName := resolveField(s.config.Name, triggerData, stepOutputs, current)
	secretValue := os.ExpandEnv(resolveField(s.config.Value, triggerData, stepOutputs, current))

	return setRepositorySecret(ctx, NewSDKClient(token).GH, owner, repo, secretName, secretValue), nil
}

// setRepositorySecret uses the pinned official client. The explicit client
// parameter is the existing SDK boundary, not a configurable test endpoint.
func setRepositorySecret(ctx context.Context, client *github.Client, owner, repo, secretName, secretValue string) *sdk.StepResult {
	// Fetch the exact repository's public key before encryption.
	pubKey, response, err := client.Actions.GetRepoPublicKey(ctx, owner, repo)
	if err != nil || response == nil || response.StatusCode != http.StatusOK || pubKey == nil {
		return errorResult("get repo public key: request failed")
	}
	if strings.TrimSpace(pubKey.GetKeyID()) == "" {
		return errorResult("get repo public key: missing key identity")
	}

	// Decode the base64-encoded public key.
	keyBytes, err := base64.StdEncoding.Strict().DecodeString(pubKey.GetKey())
	if err != nil || len(keyBytes) != 32 || base64.StdEncoding.EncodeToString(keyBytes) != pubKey.GetKey() {
		return errorResult("decode public key: invalid repository key")
	}

	// Encrypt the secret value using libsodium-compatible NaCl box sealing.
	var recipientKey [32]byte
	copy(recipientKey[:], keyBytes)
	encrypted, err := sealWithPublicKey(recipientKey, []byte(secretValue))
	if err != nil {
		return errorResult("encrypt secret: invalid repository key")
	}

	encryptedBase64 := base64.StdEncoding.EncodeToString(encrypted)
	response, err = client.Actions.CreateOrUpdateRepoSecret(ctx, owner, repo, &github.EncryptedSecret{
		Name:           secretName,
		KeyID:          pubKey.GetKeyID(),
		EncryptedValue: encryptedBase64,
	})
	if err != nil || response == nil || (response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusNoContent) {
		return errorResult("set secret outcome unknown: request not confirmed")
	}

	return &sdk.StepResult{
		Output: map[string]any{
			"name":  secretName,
			"owner": owner,
			"repo":  repo,
			"set":   true,
		},
	}
}

// sealWithPublicKey encrypts plaintext using NaCl box anonymous sealing.
func sealWithPublicKey(recipientPubKey [32]byte, plaintext []byte) ([]byte, error) {
	return box.SealAnonymous(nil, plaintext, &recipientPubKey, rand.Reader)
}
