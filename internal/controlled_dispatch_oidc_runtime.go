package internal

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const pilotIntentFile = "pilot-oidc-intent.json"

var errPilotIntentPending = errors.New("pilot intent pending")

// NewPilotOIDCProviderHTTPService is explicitly selected by the dedicated CLI
// mode only. Digest is an independent operator input; no HTTP/config key loader.
func NewPilotOIDCProviderHTTPService(name string, raw map[string]any, digest string) (*GitHubRunnerProviderHTTPService, error) {
	if !validPilotDigest(digest) {
		return nil, errPilotOIDC
	}
	s, err := NewGitHubRunnerProviderHTTPService(name, raw)
	if err != nil {
		return nil, err
	}
	client, ok := s.module.client.(*httpGitHubRunnerClient)
	if !ok || client.baseURL != "https://api.github.com" {
		_ = s.Stop(context.Background())
		return nil, errPilotOIDC
	}
	s.handler = newPilotRuntimeHandler(s.module, digest, acquirePilotOIDCVerifier, pilotOIDCAPIReader{client, s.module.config.Token}, time.Now)
	return s, nil
}
func validPilotDigest(s string) bool {
	if !strings.HasPrefix(s, "sha256:") || len(s) != 71 {
		return false
	}
	_, e := hex.DecodeString(s[7:])
	return e == nil && s == strings.ToLower(s)
}
func loadPilotRuntimeIntent(m *githubRunnerProviderModule, digest string) (pilotOIDCIntent, error) {
	var intent pilotOIDCIntent
	if m.stateRoot == nil || !validPilotDigest(digest) {
		return intent, errPilotOIDC
	}
	before, e := m.stateRoot.Lstat(pilotIntentFile)
	if os.IsNotExist(e) {
		return intent, errPilotIntentPending
	}
	if e != nil || !before.Mode().IsRegular() || before.Mode().Perm() != 0400 || before.Size() > 16384 {
		return intent, errPilotOIDC
	}
	f, e := m.stateRoot.Open(pilotIntentFile)
	if e != nil {
		return intent, errPilotOIDC
	}
	fi, se := f.Stat()
	b, re := io.ReadAll(io.LimitReader(f, 16385))
	ce := f.Close()
	if se != nil || !os.SameFile(before, fi) || re != nil || ce != nil || len(b) > 16384 || receiptHash(b) != digest {
		return intent, errPilotOIDC
	}
	if json.Unmarshal(b, &intent) != nil {
		return intent, errPilotOIDC
	}
	canonical, _ := json.Marshal(intent)
	r := intent.Binding.Receipt
	if string(canonical) != string(b) || r.RunID <= 0 || r.Attempt != 1 || r.JobID != 0 || intent.Binding.DownstreamName == "" || r.CanonicalRef != "refs/heads/main" || !isFullGitSHA(r.HeadSHA) || len(m.config.Repositories) != 1 || len(m.config.Organizations) != 1 || len(m.config.RunnerGroups) != 1 || m.requireAllowedRepository(r.Repository) != nil || m.requireAllowedOrganization(r.Organization) != nil || m.requireAllowedRunnerGroup(r.RunnerGroup) != nil {
		return intent, errPilotOIDC
	}
	return intent, nil
}

func newPilotRuntimeHandler(m *githubRunnerProviderModule, digest string, acquire func(context.Context) (*pilotOIDCVerifier, error), reader pilotOIDCReader, now func() time.Time) http.Handler {
	var mu sync.Mutex
	var admitted http.Handler
	started := now()
	waiting, attempts := 0, 0
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Cache-Control", "no-store")
		if r.Method == "POST" && r.URL.Path == "/v1/actions/controlled-dispatch/oidc" {
			if admitted != nil || attempts >= 3 {
				http.Error(w, "pilot refused", 409)
				return
			}
			intent, err := loadPilotRuntimeIntent(m, digest)
			if errors.Is(err, errPilotIntentPending) && waiting < 12 && now().Sub(started) < 2*time.Minute {
				waiting++
				w.Header().Set("Retry-After", "5")
				http.Error(w, "pilot intent pending", 503)
				return
			}
			if err != nil {
				http.Error(w, "pilot refused", 403)
				return
			}
			attempts++
			// JWT is only transient memory. It is never written to state or echoed.
			token := bearerToken(r)
			if len(token) == 0 || len(token) > 16384 {
				http.Error(w, "pilot refused", 403)
				return
			}
			verifier, err := acquire(r.Context())
			if err != nil {
				http.Error(w, "pilot refused", 403)
				return
			}
			if verifier.Capture(r.Context(), token, intent, reader, m.stateRoot) != nil {
				http.Error(w, "pilot refused", 403)
				return
			}
			admitted, err = installCapturedOIDCSelector(m, intent, reader, now)
			if err != nil {
				http.Error(w, "pilot refused", 403)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "captured-not-registered", "intent_digest": digest})
			return
		}
		if r.URL.Path == CapturedAuthorityPath && admitted != nil {
			serveCapturedAuthority(w, r, m, digest, now)
			return
		}
		if admitted == nil {
			http.Error(w, "pilot not admitted", 403)
			return
		}
		admitted.ServeHTTP(w, r)
	})
}
