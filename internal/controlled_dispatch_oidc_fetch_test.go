package internal

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestPilotOIDCFixedJWKSFetch(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	valid, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{"kty": "RSA", "kid": "synthetic", "use": "sig", "alg": "RS256", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes())}}})
	for _, name := range []string{"valid", "redirect", "status", "oversize", "bad-json", "canceled"} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if name == "canceled" {
				cancel()
			}
			tr := oidcReadTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.String() != pilotOIDCJWKS || r.Method != "GET" || r.Header.Get("Authorization") != "" {
					t.Fatal("request scope")
				}
				deadline, ok := r.Context().Deadline()
				if !ok || time.Until(deadline) > 10*time.Second {
					t.Fatal("no bound")
				}
				if r.Context().Err() != nil {
					return nil, r.Context().Err()
				}
				body := string(valid)
				status := 200
				h := make(http.Header)
				switch name {
				case "redirect":
					status = 302
					h.Set("Location", "https://wrong.invalid")
				case "status":
					status = 503
				case "oversize":
					body = strings.Repeat("x", 65537)
				case "bad-json":
					body = "{"
				}
				return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), ContentLength: -1, Request: r}, nil
			})
			_, err := fetchPilotOIDCVerifier(ctx, tr, time.Now)
			if (err == nil) != (name == "valid") {
				t.Fatal("result", err)
			}
			if calls > 1 {
				t.Fatal("redirect/retry")
			}
		})
	}
}
