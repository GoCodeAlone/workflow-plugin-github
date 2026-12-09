package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func pilotSyntheticCertificate(t *testing.T) ([]byte, tls.Certificate) {
	t.Helper()
	key, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now()
	root := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, e := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	if e != nil {
		t.Fatal(e)
	}
	root, e = x509.ParseCertificate(der)
	if e != nil {
		t.Fatal(e)
	}
	leafKey, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), DNSNames: []string{"provider-fixture.invalid"}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	leafDER, e := x509.CreateCertificate(rand.Reader, leaf, root, &leafKey.PublicKey, key)
	if e != nil {
		t.Fatal(e)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}
}
func TestPilotExclusiveCA(t *testing.T) {
	root, leaf := pilotSyntheticCertificate(t)
	unrelated, _ := pilotSyntheticCertificate(t)
	for _, kind := range []string{"accepted", "unrelated-root", "wrong-name", "no-ca", "wrong-pin", "malformed", "http", "redirect", "legacy-unset"} {
		t.Run(kind, func(t *testing.T) {
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", "sha256:"+strings.Repeat("a", 64))
			t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME", "approved-job")
			bundle := root
			if kind == "unrelated-root" {
				bundle = unrelated
			}
			if kind == "no-ca" {
				bundle = nil
			}
			if kind == "malformed" {
				bundle = []byte("not PEM")
			}
			sum := sha256.Sum256(bundle)
			pin := "sha256:" + hex.EncodeToString(sum[:])
			if kind == "wrong-pin" {
				pin = "sha256:" + strings.Repeat("0", 64)
			}
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_CA_CERT_B64", base64.StdEncoding.EncodeToString(bundle))
			t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_PILOT_CA_SHA256", pin)
			u, _ := url.Parse("https://provider-fixture.invalid")
			if kind == "http" {
				u.Scheme = "http"
			}
			if kind == "wrong-name" {
				u.Host = "other-fixture.invalid"
			}
			if kind == "legacy-unset" {
				t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", "")
				t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME", "")
				t.Setenv("COMPUTE_GITHUB_RUNNER_PROVIDER_CA_CERT_B64", "")
				c, e := providerSidecarHTTPClient(u)
				if e != nil || c.Transport != nil {
					t.Fatal("legacy changed")
				}
				return
			}
			c, err := providerSidecarHTTPClient(u)
			if kind == "no-ca" || kind == "wrong-pin" || kind == "malformed" || kind == "http" {
				if err == nil {
					t.Fatal("invalid setup accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			tr := c.Transport.(*http.Transport)
			defer tr.CloseIdleConnections()
			if tr.TLSClientConfig.InsecureSkipVerify || tr.Proxy != nil || len(tr.TLSClientConfig.RootCAs.Subjects()) != 1 {
				t.Fatal("nonexclusive transport")
			}
			calls := 0
			done := make(chan struct{}, 1)
			tr.DialContext = func(context.Context, string, string) (net.Conn, error) {
				calls++
				a, b := net.Pipe()
				_ = a.SetDeadline(time.Now().Add(2 * time.Second))
				_ = b.SetDeadline(time.Now().Add(2 * time.Second))
				go func() {
					defer func() { _ = b.Close(); done <- struct{}{} }()
					s := tls.Server(b, &tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12})
					if s.Handshake() != nil {
						return
					}
					req, e := http.ReadRequest(bufio.NewReader(s))
					if e != nil {
						return
					}
					_ = req.Body.Close()
					response := "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"
					if kind == "redirect" {
						response = "HTTP/1.1 302 Found\r\nLocation: https://other-fixture.invalid/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
					}
					_, _ = io.WriteString(s, response)
				}()
				return a, nil
			}
			response, err := c.Get(u.String())
			if response != nil {
				_ = response.Body.Close()
			}
			<-done
			if kind == "accepted" {
				if err != nil || response.StatusCode != 204 {
					t.Fatal("TLS failed", err)
				}
			} else if err == nil {
				t.Fatal("TLS/redirect accepted", kind)
			}
			if calls != 1 {
				t.Fatal("redirect dialed")
			}
		})
	}
}

func TestPilotExclusiveCARejectsInsecureReadback(t *testing.T) {
	t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256", "sha256:"+strings.Repeat("a", 64))
	t.Setenv("GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME", "approved-job")
	d := runnerDriver{sidecar: &providerSidecarClient{baseURL: "https://provider-fixture.invalid", http: &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}}}
	if ok, err := d.capturedAuthorityBeforeAttach(context.Background()); ok || err == nil {
		t.Fatal("insecure transport accepted")
	}
}
