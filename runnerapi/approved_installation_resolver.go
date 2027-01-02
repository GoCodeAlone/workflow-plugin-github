package runnerapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
)

// NewApprovedInstallationResolver requires control-plane configuration. The
// signer is bound to the named App by the caller; no worker supplies these pins.
func NewApprovedInstallationResolver(binding InstallationBinding, organization string, repositoryIDs []int64, permissions map[string]string, sign func(context.Context) (string, error), transport http.RoundTripper) (InstallationCredentialResolver, error) {
	org, err := parseOrganization(organization)
	if err != nil || !binding.valid() || len(repositoryIDs) == 0 || len(repositoryIDs) > 500 || len(permissions) == 0 || sign == nil || transport == nil {
		return nil, ErrApprovedCreateRefused
	}
	ids := slices.Clone(repositoryIDs)
	slices.Sort(ids)
	for i, id := range ids {
		if id <= 0 || (i > 0 && id == ids[i-1]) {
			return nil, ErrApprovedCreateRefused
		}
	}
	perms := maps.Clone(permissions)
	for name, level := range perms {
		if name == "" || (level != "read" && level != "write") {
			return nil, ErrApprovedCreateRefused
		}
	}
	client := &http.Client{Transport: transport, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	endpoint := fmt.Sprintf("%s/app/installations/%d", defaultGitHubAPIBaseURL, binding.InstallationID)
	payload, err := json.Marshal(struct {
		RepositoryIDs []int64           `json:"repository_ids"`
		Permissions   map[string]string `json:"permissions"`
	}{ids, perms})
	if err != nil {
		return nil, ErrApprovedCreateRefused
	}
	return func(ctx context.Context, expected InstallationBinding) (InstallationCredential, error) {
		refuse := func() (InstallationCredential, error) { return InstallationCredential{}, ErrApprovedCreateRefused }
		if ctx == nil || ctx.Err() != nil || expected != binding {
			return refuse()
		}
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		jwt, err := sign(ctx)
		if err != nil || strings.TrimSpace(jwt) == "" {
			return refuse()
		}
		var meta struct {
			ID         int64           `json:"id"`
			AppID      int64           `json:"app_id"`
			TargetID   int64           `json:"target_id"`
			TargetType string          `json:"target_type"`
			Suspended  json.RawMessage `json:"suspended_at"`
			Account    struct {
				ID    int64  `json:"id"`
				Login string `json:"login"`
				Type  string `json:"type"`
			} `json:"account"`
		}
		if !approvedInstallationRequest(ctx, client, http.MethodGet, endpoint, jwt, nil, http.StatusOK, &meta) ||
			meta.ID != binding.InstallationID || meta.AppID != binding.AppID || meta.TargetID != binding.AccountID ||
			meta.Account.ID != binding.AccountID || meta.Account.Type != "Organization" || meta.TargetType != "Organization" ||
			!bytes.Equal(bytes.TrimSpace(meta.Suspended), []byte("null")) || !strings.EqualFold(meta.Account.Login, org) || ctx.Err() != nil {
			return refuse()
		}
		var result struct {
			Token        string    `json:"token"`
			ExpiresAt    time.Time `json:"expires_at"`
			Selection    string    `json:"repository_selection"`
			Repositories []struct {
				ID int64 `json:"id"`
			} `json:"repositories"`
			Permissions map[string]string `json:"permissions"`
		}
		if !approvedInstallationRequest(ctx, client, http.MethodPost, endpoint+"/access_tokens", jwt, payload, http.StatusCreated, &result) ||
			ctx.Err() != nil || !time.Now().Before(result.ExpiresAt) {
			return refuse()
		}
		if result.Selection != "selected" || len(result.Repositories) != len(ids) {
			return refuse()
		}
		returned := make([]int64, 0, len(ids))
		for _, repo := range result.Repositories {
			returned = append(returned, repo.ID)
		}
		slices.Sort(returned)
		if !slices.Equal(returned, ids) {
			return refuse()
		}
		// GitHub Apps always have read-only repository metadata. This is
		// the only implicit permission allowed beyond the pinned grants.
		if _, requested := perms["metadata"]; !requested && result.Permissions["metadata"] == "read" {
			delete(result.Permissions, "metadata")
		}
		if !maps.Equal(result.Permissions, perms) {
			return refuse()
		}
		credential, err := NewInstallationCredential(binding, org, result.Token, result.ExpiresAt)
		if err != nil {
			return refuse()
		}
		allGrantsRead := true
		for _, level := range result.Permissions {
			if level != "read" {
				allGrantsRead = false
			}
		}
		credential.scope = &installationCredentialScope{allGrantsRead: allGrantsRead, repositoryIDs: slices.Clone(returned), actionsRead: perms["actions"] == "read" || perms["actions"] == "write", contentsRead: result.Permissions["contents"] == "read" || result.Permissions["contents"] == "write", runnersRead: result.Permissions["organization_self_hosted_runners"] == "read" || result.Permissions["organization_self_hosted_runners"] == "write", runnersWrite: result.Permissions["organization_self_hosted_runners"] == "write"}
		return credential, nil
	}, nil
}

func approvedInstallationRequest(ctx context.Context, client *http.Client, method, endpoint, jwt string, payload []byte, status int, out any) bool {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(payload))
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+jwt)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	if len(payload) != 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(req)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode != status {
		return false
	}
	const max = 1 << 20
	body, err := io.ReadAll(io.LimitReader(response.Body, max+1))
	return err == nil && len(body) <= max && approvedUniqueJSON(body) && json.Unmarshal(body, out) == nil
}

// Refuse duplicate members, including case variants that encoding/json would
// map to the same struct field. Bounded recursion complements the body limit.
func approvedUniqueJSON(data []byte) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 64 {
			return false
		}
		token, err := d.Token()
		if err != nil {
			return false
		}
		switch token {
		case json.Delim('{'):
			seen := make(map[string]bool)
			for d.More() {
				key, err := d.Token()
				name, ok := key.(string)
				if err != nil || !ok {
					return false
				}
				// GitHub response member names for this contract are ASCII.
				// Refuse Unicode before folding to avoid encoding/json aliases.
				for i := 0; i < len(name); i++ {
					if name[i] >= 0x80 {
						return false
					}
				}
				name = strings.ToLower(name)
				if seen[name] {
					return false
				}
				seen[name] = true
				if !value(depth + 1) {
					return false
				}
			}
			end, err := d.Token()
			return err == nil && end == json.Delim('}')
		case json.Delim('['):
			for d.More() {
				if !value(depth + 1) {
					return false
				}
			}
			end, err := d.Token()
			return err == nil && end == json.Delim(']')
		default:
			_, delimiter := token.(json.Delim)
			return !delimiter
		}
	}
	if !value(0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}
