package internal

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"time"
)

// acquirePilotOIDCVerifier is the only runtime acquisition path: no caller URL,
// key material, client, proxy or TLS override. It remains unwired.
func acquirePilotOIDCVerifier(ctx context.Context) (*pilotOIDCVerifier, error) {
	tr := &http.Transport{DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 5 * time.Second, DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	return fetchPilotOIDCVerifier(ctx, tr, time.Now)
}

// Transport injection is package-local for inert tests only, not an ingress field.
func fetchPilotOIDCVerifier(ctx context.Context, tr http.RoundTripper, now func() time.Time) (*pilotOIDCVerifier, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pilotOIDCJWKS, nil)
	if err != nil {
		return nil, errPilotOIDC
	}
	req.Header.Set("Accept", "application/json")
	c := &http.Client{Transport: tr, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := c.Do(req)
	if err != nil {
		return nil, errPilotOIDC
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength > 65536 {
		return nil, errPilotOIDC
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil || len(raw) > 65536 || ctx.Err() != nil {
		return nil, errPilotOIDC
	}
	return newPilotOIDCVerifier(pilotOIDCJWKS, raw, now)
}

type pilotOIDCCapture struct {
	Intent     pilotOIDCIntent `json:"intent"`
	CapturedAt time.Time       `json:"captured_at"`
	ExpiresAt  time.Time       `json:"expires_at"`
}

func oidcCaptureName(b operatorReceiptBinding) string {
	return "oidc-capture-" + b.Instance + "-" + b.Nonce + ".json"
}
func writeOIDCRecord(ctx context.Context, root *os.Root, name string, b []byte) error {
	if ctx.Err() != nil {
		return errPilotOIDC
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errPilotOIDC
	}
	n, we := f.Write(b)
	se := f.Sync()
	ce := f.Close()
	de := syncJITOwnershipJournalDirectoryPlatform(root, root.Name())
	if we != nil || n != len(b) || se != nil || ce != nil || de != nil || ctx.Err() != nil {
		return errPilotOIDC
	}
	return nil
}

// Capture records preflight authority only. Downstream job existence is not
// asserted or synthesized; the operator's exact expected job remains unchanged.
func (v *pilotOIDCVerifier) Capture(ctx context.Context, raw string, intent pilotOIDCIntent, reader pilotOIDCReader, root *os.Root) error {
	_, err := v.acceptPhase(ctx, raw, intent, reader, root, false)
	return err
}

// installCapturedOIDCReceipt composes durable evidence with the existing real
// pre-JIT run/attempt/job checks and one-job consumption gate. No active caller.
func capturedOIDCVerifier(m *githubRunnerProviderModule, intent pilotOIDCIntent, now func() time.Time) (CanonicalDispatchVerifier, error) {
	if m == nil || m.stateRoot == nil || now == nil || !receiptNonce(intent.Binding.Instance) || !receiptNonce(intent.Binding.Nonce) {
		return nil, errPilotOIDC
	}
	verify := func(ctx context.Context, r ControlledDispatchReceipt) error {
		if ctx.Err() != nil || r != intent.Binding.Receipt {
			return errPilotOIDC
		}
		root := m.stateRoot
		name := oidcCaptureName(intent.Binding)
		before, err := root.Lstat(name)
		if err != nil || !before.Mode().IsRegular() || before.Mode().Perm() != 0600 || before.Size() > 16384 {
			return errPilotOIDC
		}
		f, err := root.Open(name)
		if err != nil {
			return errPilotOIDC
		}
		info, se := f.Stat()
		raw, re := io.ReadAll(io.LimitReader(f, 16385))
		ce := f.Close()
		if se != nil || !os.SameFile(before, info) || re != nil || ce != nil || len(raw) > 16384 {
			return errPilotOIDC
		}
		var record pilotOIDCCapture
		if json.Unmarshal(raw, &record) != nil {
			return errPilotOIDC
		}
		canonical, _ := json.Marshal(record)
		if string(raw) != string(canonical) || record.Intent != intent || record.CapturedAt.After(now()) || !record.ExpiresAt.After(now()) || record.ExpiresAt.Sub(record.CapturedAt) > 10*time.Minute {
			return errPilotOIDC
		}
		return nil
	}
	if err := verify(context.Background(), intent.Binding.Receipt); err != nil {
		return nil, err
	}
	return verify, nil
}
func installCapturedOIDCReceipt(m *githubRunnerProviderModule, intent pilotOIDCIntent, now func() time.Time) (http.Handler, error) {
	verify, err := capturedOIDCVerifier(m, intent, now)
	if err != nil {
		return nil, err
	}
	h, err := installOperatorReceipt(m, intent.ApprovedDigest, intent.Binding.Instance, intent.Binding.Nonce, verify)
	if err == nil {
		m.controlledDispatch.signedInProgress = true
	}
	return h, err
}
