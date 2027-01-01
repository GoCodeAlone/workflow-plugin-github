package internal

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v69/github"
	"golang.org/x/crypto/nacl/box"
)

func TestRepositorySecretActualSDKSealedBoxCustody(t *testing.T) {
	publicKey, privateKey, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	validKey := base64.StdEncoding.EncodeToString(publicKey[:])
	const clear = "synthetic-secret-only-local-recipient"
	const token = "synthetic-local-sdk-token"
	const keyID = "fixture-repository-public-key-id"
	for _, tc := range []struct {
		name        string
		key         string
		keyID       string
		getStatus   int
		putStatus   int
		wantPUT     bool
		wantSuccess bool
	}{
		{name: "created", key: validKey, keyID: keyID, getStatus: 200, putStatus: 201, wantPUT: true, wantSuccess: true},
		{name: "updated", key: validKey, keyID: keyID, getStatus: 200, putStatus: 204, wantPUT: true, wantSuccess: true},
		{name: "malformed_base64", key: "!invalid", keyID: keyID, getStatus: 200},
		{name: "short_key", key: base64.StdEncoding.EncodeToString(publicKey[:31]), keyID: keyID, getStatus: 200},
		{name: "long_key", key: base64.StdEncoding.EncodeToString(append(append([]byte(nil), publicKey[:]...), 0)), keyID: keyID, getStatus: 200},
		{name: "noncanonical_base64", key: validKey + "\n", keyID: keyID, getStatus: 200},
		{name: "low_order_key", key: base64.StdEncoding.EncodeToString(make([]byte, 32)), keyID: keyID, getStatus: 200},
		{name: "missing_key_id", key: validKey, keyID: "", getStatus: 200},
		{name: "whitespace_key_id", key: validKey, keyID: " ", getStatus: 200},
		{name: "failed_key_request", key: validKey, keyID: keyID, getStatus: 403},
		{name: "unexpected_key_status", key: validKey, keyID: keyID, getStatus: 202},
		{name: "unexpected_put_status", key: validKey, keyID: keyID, getStatus: 200, putStatus: 202, wantPUT: true},
		{name: "failed_put", key: validKey, keyID: keyID, getStatus: 200, putStatus: 500, wantPUT: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets, puts, decrypted atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("actual SDK credential not scoped to expected local request")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch {
				case r.Method == "GET" && r.URL.Path == "/repos/fixture-owner/fixture-repo/actions/secrets/public-key":
					gets.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.getStatus)
					if tc.getStatus != 200 && tc.getStatus != 202 {
						_, _ = io.WriteString(w, `{"message":"synthetic fixture failure"}`)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]string{"key_id": tc.keyID, "key": tc.key})
				case r.Method == "PUT" && r.URL.Path == "/repos/fixture-owner/fixture-repo/actions/secrets/FIXTURE_SECRET":
					puts.Add(1)
					if !tc.wantPUT {
						t.Error("invalid key reached PUT")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					raw, err := io.ReadAll(io.LimitReader(r.Body, 4097))
					if err != nil || len(raw) > 4096 || bytes.Contains(raw, []byte(clear)) || bytes.Contains(raw, []byte(token)) {
						t.Error("secret request was not bounded synthetic ciphertext only")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					var request map[string]any
					if err := json.Unmarshal(raw, &request); err != nil || len(request) != 2 || request["key_id"] != keyID {
						t.Error("actual secret PUT JSON/key identity mismatch")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					encoded, ok := request["encrypted_value"].(string)
					if !ok {
						t.Error("missing ciphertext")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					ciphertext, err := base64.StdEncoding.Strict().DecodeString(encoded)
					if err != nil {
						t.Error("invalid ciphertext encoding")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					plaintext, ok := box.OpenAnonymous(nil, ciphertext, publicKey, privateKey)
					if !ok || !bytes.Equal(plaintext, []byte(clear)) {
						t.Error("actual recipient could not decrypt the exact SDK PUT ciphertext")
						w.WriteHeader(http.StatusUnprocessableEntity)
						return
					}
					decrypted.Add(1)
					w.WriteHeader(tc.putStatus)
					if tc.putStatus >= 400 {
						_, _ = io.WriteString(w, `{"message":"synthetic fixture failure"}`)
					}
				default:
					t.Error("unexpected actual SDK request")
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			client := github.NewClient(server.Client()).WithAuthToken(token)
			client.BaseURL, err = url.Parse(server.URL + "/")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result := setRepositorySecret(ctx, client, "fixture-owner", "fixture-repo", "FIXTURE_SECRET", clear)
			if result == nil {
				t.Fatal("missing step result")
			}
			if gets.Load() != 1 {
				t.Errorf("GET count=%d, want 1", gets.Load())
			}
			want := int32(0)
			if tc.wantPUT {
				want = 1
			}
			if puts.Load() != want || decrypted.Load() != want {
				t.Errorf("PUT/decrypt count=%d/%d want %d", puts.Load(), decrypted.Load(), want)
			}
			raw, err := json.Marshal(result.Output)
			if err != nil || strings.Contains(string(raw), clear) || strings.Contains(string(raw), token) || strings.Contains(string(raw), validKey) {
				t.Error("synthetic credential/key escaped ordinary output")
			}
			if tc.wantSuccess {
				if result.StopPipeline || result.Output["set"] != true || result.Output["owner"] != "fixture-owner" || result.Output["repo"] != "fixture-repo" || result.Output["name"] != "FIXTURE_SECRET" {
					t.Error("confirmed GitHub receipt did not produce exact positive output")
				}
			} else {
				if !result.StopPipeline || result.Output["set"] != nil || result.Output["error"] == nil {
					t.Error("unconfirmed/refused secret operation claimed success")
				}
				if tc.wantPUT && !strings.Contains(result.Output["error"].(string), "outcome unknown") {
					t.Error("failed PUT lost unknown-outcome classification")
				}
			}
		})
	}
}
