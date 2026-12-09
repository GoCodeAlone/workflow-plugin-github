package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"
)

// Pilot-only transport: the independently pinned operator bundle is the entire
// trust set. Never load system roots or mutate a shared/default transport.
func pilotExclusiveCAClient(u *url.URL) (*http.Client, error) {
	bad := errors.New("pilot provider requires exact pinned CA and HTTPS")
	if u == nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, bad
	}
	encoded := os.Getenv("COMPUTE_GITHUB_RUNNER_PROVIDER_CA_CERT_B64")
	if len(encoded) == 0 || len(encoded) > 88*1024 {
		return nil, bad
	}
	bundle, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(bundle) == 0 || len(bundle) > 64*1024 {
		return nil, bad
	}
	sum := sha256.Sum256(bundle)
	if os.Getenv("COMPUTE_GITHUB_RUNNER_PROVIDER_PILOT_CA_SHA256") != "sha256:"+hex.EncodeToString(sum[:]) {
		return nil, bad
	}
	roots := x509.NewCertPool()
	remaining := bundle
	count := 0
	for len(bytes.TrimSpace(remaining)) != 0 {
		remaining = bytes.TrimSpace(remaining)
		if !bytes.HasPrefix(remaining, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, bad
		}
		block, rest := pem.Decode(remaining)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, bad
		}
		cert, e := x509.ParseCertificate(block.Bytes)
		if e != nil || !cert.IsCA || !cert.BasicConstraintsValid || cert.KeyUsage&x509.KeyUsageCertSign == 0 {
			return nil, bad
		}
		roots.AddCert(cert)
		count++
		remaining = rest
	}
	if count == 0 {
		return nil, bad
	}
	transport := &http.Transport{DialContext: (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext, ForceAttemptHTTP2: true, TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 10 * time.Second, IdleConnTimeout: 30 * time.Second, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}}
	return &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("pilot provider redirects forbidden") }}, nil
}
