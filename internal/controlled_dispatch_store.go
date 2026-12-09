package internal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
)

const operatorReceiptFile = "controlled-dispatch.json"

var errOperatorReceipt = errors.New("operator receipt unavailable or refused")

// CanonicalDispatchVerifier is injected by trusted operator code, never by HTTP.
// Success must establish independent canonical branch provenance. No production
// verifier or runtime wiring is supplied by this dormant primitive.
type CanonicalDispatchVerifier func(context.Context, ControlledDispatchReceipt) error

type operatorReceiptBinding struct {
	DownstreamName string                    `json:"downstream_name,omitempty"`
	Instance       string                    `json:"instance"`
	Nonce          string                    `json:"nonce"`
	Receipt        ControlledDispatchReceipt `json:"receipt"`
}

type operatorReceiptStore struct {
	module        *githubRunnerProviderModule
	binding       operatorReceiptBinding
	digest        string
	receiptDigest string
	verify        CanonicalDispatchVerifier
	// Fault hooks are package-local and only replaced by tests before use.
	write    func(*os.File, []byte) error
	syncFile func(*os.File) error
	syncDir  func() error
}

func receiptHash(b []byte) string { s := sha256.Sum256(b); return "sha256:" + hex.EncodeToString(s[:]) }
func receiptNonce(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && s == strings.ToLower(s)
}

// loadOperatorReceipt uses the module's already established private state root.
// The operator must exclusively own provisioning and retain this state across
// restarts. Never share it with a workload or reuse it for another instance.
func loadOperatorReceipt(m *githubRunnerProviderModule, approvedDigest, instance, nonce string, verify CanonicalDispatchVerifier) (*operatorReceiptStore, error) {
	if m == nil || m.stateRoot == nil || verify == nil || !receiptNonce(instance) || !receiptNonce(nonce) {
		return nil, errOperatorReceipt
	}
	root := m.stateRoot
	ri, err := root.Stat(".")
	if err != nil || !ri.IsDir() || ri.Mode().Perm() != 0700 {
		return nil, errOperatorReceipt
	}
	before, err := root.Lstat(operatorReceiptFile)
	if err != nil || !before.Mode().IsRegular() || before.Mode().Perm() != 0400 || before.Size() <= 0 || before.Size() > 8192 {
		return nil, errOperatorReceipt
	}
	f, err := root.Open(operatorReceiptFile)
	if err != nil {
		return nil, errOperatorReceipt
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(before, opened) {
		return nil, errOperatorReceipt
	}
	raw, err := io.ReadAll(io.LimitReader(f, 8193))
	if err != nil || len(raw) > 8192 || receiptHash(raw) != approvedDigest {
		return nil, errOperatorReceipt
	}
	var b operatorReceiptBinding
	if json.Unmarshal(raw, &b) != nil {
		return nil, errOperatorReceipt
	}
	canonical, _ := json.Marshal(b)
	if string(raw) != string(canonical) || b.Instance != instance || b.Nonce != nonce {
		return nil, errOperatorReceipt
	}
	s := &operatorReceiptStore{module: m, binding: b, digest: approvedDigest, verify: verify}
	rb, _ := json.Marshal(b.Receipt)
	s.receiptDigest = receiptHash(rb)
	if _, err := newControlledDispatchGate(rb, s.receiptDigest, s); err != nil {
		return nil, errOperatorReceipt
	}
	if m.requireAllowedRepository(b.Receipt.Repository) != nil || m.requireAllowedOrganization(b.Receipt.Organization) != nil || m.requireAllowedRunnerGroup(b.Receipt.RunnerGroup) != nil {
		return nil, errOperatorReceipt
	}
	s.write = func(f *os.File, b []byte) error {
		n, e := f.Write(b)
		if e == nil && n != len(b) {
			return io.ErrShortWrite
		}
		return e
	}
	s.syncFile = func(f *os.File) error { return f.Sync() }
	s.syncDir = m.syncJITOwnershipJournalDirectory
	return s, nil
}

// VerifyAndClaim consumes before JIT. Exclusive creation provides a single
// winner on this local shared root; no distributed-filesystem safety is claimed.
// Any existing marker, even empty/corrupt, refuses. Never delete on uncertainty.
func (s *operatorReceiptStore) VerifyAndClaim(ctx context.Context, digest string, r ControlledDispatchReceipt) error {
	if ctx.Err() != nil || digest != s.receiptDigest || r != s.binding.Receipt || s.verify == nil {
		return errOperatorReceipt
	}
	if s.verify(ctx, r) != nil || ctx.Err() != nil {
		return errOperatorReceipt
	}
	name := "dispatch-consumed-" + strings.TrimPrefix(s.receiptDigest, "sha256:") + ".json"
	f, err := s.module.stateRoot.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errOperatorReceipt
	}
	// A failed attempt must not be retried automatically, even if sync outcome is
	// uncertain. Operators must preserve state and hold after any storage error.
	b, _ := json.Marshal(s.binding)
	writeErr := s.write(f, b)
	syncErr := s.syncFile(f)
	closeErr := f.Close()
	dirErr := s.syncDir()
	if writeErr != nil || syncErr != nil || closeErr != nil || dirErr != nil || ctx.Err() != nil {
		return errOperatorReceipt
	}
	return nil
}

// installOperatorReceipt is deliberately package-local and is not called by any
// CLI/config constructor. Its returned handler must be exposed only on the
// existing CA-validated provider channel; no receipt ingestion endpoint exists.
func installOperatorReceipt(m *githubRunnerProviderModule, digest, instance, nonce string, verify CanonicalDispatchVerifier) (http.Handler, error) {
	s, err := loadOperatorReceipt(m, digest, instance, nonce, verify)
	if err != nil {
		return nil, err
	}
	rb, _ := json.Marshal(s.binding.Receipt)
	gate, err := newControlledDispatchGate(rb, s.receiptDigest, s)
	if err != nil {
		return nil, err
	}
	m.controlledDispatch = gate
	mux := http.NewServeMux()
	mux.Handle("/", m.HTTPHandler())
	mux.HandleFunc("POST /v1/actions/controlled-dispatch/readback", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		refuse := func() { http.Error(w, "receipt refused", http.StatusForbidden) }
		if m.authorizeProvider(map[string]any{"provider_token": bearerToken(r)}) != nil {
			refuse()
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, 8193))
		if err != nil || len(raw) > 8192 {
			refuse()
			return
		}
		var requested operatorReceiptBinding
		if json.Unmarshal(raw, &requested) != nil {
			refuse()
			return
		}
		canonical, _ := json.Marshal(requested)
		if string(raw) != string(canonical) || requested != s.binding || r.Context().Err() != nil || s.verify(r.Context(), requested.Receipt) != nil {
			refuse()
			return
		}
		// Echo only operator-owned nonsecret identity, never GitHub/JIT credentials.
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Digest  string                 `json:"digest"`
			Binding operatorReceiptBinding `json:"binding"`
			Status  string                 `json:"status"`
		}{s.digest, s.binding, "canonical-evidence-verified-not-jit"})
	})
	return mux, nil
}
