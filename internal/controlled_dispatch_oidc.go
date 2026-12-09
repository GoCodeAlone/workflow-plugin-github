package internal

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const pilotOIDCIssuer = "https://token.actions.githubusercontent.com"
const pilotOIDCJWKS = pilotOIDCIssuer + "/.well-known/jwks"
const pilotOIDCAudience = "urn:workflow-compute:staging:controlled-dispatch-preflight:v1"

var errPilotOIDC = errors.New("OIDC preflight refused")

type pilotOIDCClaims struct {
	jwt.RegisteredClaims
	Repository        string `json:"repository"`
	RepositoryID      string `json:"repository_id"`
	Visibility        string `json:"repository_visibility"`
	WorkflowRef       string `json:"workflow_ref"`
	WorkflowSHA       string `json:"workflow_sha"`
	SHA               string `json:"sha"`
	Ref               string `json:"ref"`
	RefType           string `json:"ref_type"`
	RunID             string `json:"run_id"`
	Attempt           string `json:"run_attempt"`
	Event             string `json:"event_name"`
	ActorID           string `json:"actor_id"`
	CheckRunID        string `json:"check_run_id"`
	RunnerEnvironment string `json:"runner_environment"`
}

// pilotOIDCIntent is operator-owned, never populated from the token/request.
// Its binding must be the already-open dedicated receipt intent.
type pilotOIDCIntent struct {
	Binding                                                                  operatorReceiptBinding
	ApprovedDigest                                                           string
	Subject                                                                  string
	PreflightJobID, PreflightCheckRunID, PreflightRunnerID, PreflightGroupID int64
	PreflightName                                                            string
}
type pilotOIDCJob struct {
	GitHubWorkflowJob
	Name        string `json:"name"`
	CheckRunURL string `json:"check_run_url"`
}
type pilotOIDCReadback struct {
	Run  GitHubWorkflowRun
	Jobs []pilotOIDCJob
}
type pilotOIDCReader interface {
	ReadOIDCAttempt(context.Context, ControlledDispatchReceipt) (pilotOIDCReadback, error)
}

// This reader is a separate projection: ordinary job wire responses stay intact.
type pilotOIDCAPIReader struct {
	client *httpGitHubRunnerClient
	token  string
}

func (r pilotOIDCAPIReader) ReadOIDCAttempt(ctx context.Context, w ControlledDispatchReceipt) (pilotOIDCReadback, error) {
	var out pilotOIDCReadback
	if r.client == nil || r.client.baseURL != "https://api.github.com" {
		return out, errPilotOIDC
	}
	// Isolate redirect policy; never mutate a shared client's configuration.
	clientCopy := *r.client
	transportClient := http.DefaultClient
	if r.client.httpClient != nil {
		transportClient = r.client.httpClient
	}
	httpCopy := *transportClient
	httpCopy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	httpCopy.Timeout = 10 * time.Second
	clientCopy.httpClient = &httpCopy
	r.client = &clientCopy
	parts := strings.Split(w.Repository, "/")
	if len(parts) != 2 {
		return out, errPilotOIDC
	}
	run, err := r.client.GetWorkflowRun(ctx, parts[0], parts[1], w.RunID, r.token)
	if err != nil {
		return out, errPilotOIDC
	}
	endpoint := fmt.Sprintf("https://api.github.com/repos/%s/%s/actions/runs/%d/attempts/%d/jobs?per_page=100", url.PathEscape(parts[0]), url.PathEscape(parts[1]), w.RunID, w.Attempt)
	var response struct {
		Total int            `json:"total_count"`
		Jobs  []pilotOIDCJob `json:"jobs"`
	}
	headers, err := r.client.doRaw(ctx, http.MethodGet, endpoint, nil, r.token, http.StatusOK, &response)
	if err != nil || headers.Get("Link") != "" || response.Total != len(response.Jobs) || response.Total < 1 || response.Total > 100 {
		return out, errPilotOIDC
	}
	return pilotOIDCReadback{run, response.Jobs}, nil
}

type pilotOIDCVerifier struct {
	keys map[string]*rsa.PublicKey
	now  func() time.Time
}

// JWKS bytes must arrive from an independently authenticated, fresh fixed GitHub
// JWKS acquisition. This offline constructor does NOT authenticate byte custody.
// There is intentionally no runtime fetch, discovery override or token key URL.
func newPilotOIDCVerifier(jwksOrigin string, raw []byte, now func() time.Time) (*pilotOIDCVerifier, error) {
	if jwksOrigin != pilotOIDCJWKS || len(raw) == 0 || len(raw) > 65536 || now == nil {
		return nil, errPilotOIDC
	}
	var set struct {
		Keys []struct {
			Kty, Kid, Use, Alg, N, E string
			D                        json.RawMessage
		}
	}
	if json.Unmarshal(raw, &set) != nil || len(set.Keys) == 0 || len(set.Keys) > 16 {
		return nil, errPilotOIDC
	}
	keys := map[string]*rsa.PublicKey{}
	for _, k := range set.Keys {
		if k.Kty != "RSA" || k.Kid == "" || len(k.Kid) > 128 || k.Use != "sig" || k.Alg != "RS256" || len(k.D) != 0 || keys[k.Kid] != nil {
			return nil, errPilotOIDC
		}
		n, e1 := base64.RawURLEncoding.DecodeString(k.N)
		e, e2 := base64.RawURLEncoding.DecodeString(k.E)
		if e1 != nil || e2 != nil || len(e) == 0 || len(e) > 4 {
			return nil, errPilotOIDC
		}
		exponent := new(big.Int).SetBytes(e).Int64()
		modulus := new(big.Int).SetBytes(n)
		if exponent < 3 || exponent > 2147483647 || exponent%2 == 0 || modulus.BitLen() < 2048 || modulus.BitLen() > 4096 {
			return nil, errPilotOIDC
		}
		keys[k.Kid] = &rsa.PublicKey{N: modulus, E: int(exponent)}
	}
	return &pilotOIDCVerifier{keys, now}, nil
}

type pilotOIDCProof struct{ binding operatorReceiptBinding }

func (p pilotOIDCProof) VerifyCanonical(_ context.Context, r ControlledDispatchReceipt) error {
	if r != p.binding.Receipt {
		return errPilotOIDC
	}
	return nil
}

// Accept is a dormant Go-only ingress. No JWT is logged, returned or persisted.
// The intent marker burns once before returning proof; uncertainty is a hold.
func (v *pilotOIDCVerifier) Accept(ctx context.Context, raw string, intent pilotOIDCIntent, reader pilotOIDCReader, root *os.Root) (pilotOIDCProof, error) {
	return v.acceptPhase(ctx, raw, intent, reader, root, true)
}

func (v *pilotOIDCVerifier) acceptPhase(ctx context.Context, raw string, intent pilotOIDCIntent, reader pilotOIDCReader, root *os.Root, requireCompute bool) (pilotOIDCProof, error) {
	bad := func() (pilotOIDCProof, error) { return pilotOIDCProof{}, errPilotOIDC }
	if v == nil || reader == nil || root == nil || ctx.Err() != nil || len(raw) == 0 || len(raw) > 16384 {
		return bad()
	}
	b := intent.Binding
	r := b.Receipt
	if !receiptNonce(b.Instance) || !receiptNonce(b.Nonce) || intent.Subject == "" || intent.PreflightJobID <= 0 || intent.PreflightCheckRunID <= 0 || intent.PreflightRunnerID <= 0 || intent.PreflightGroupID <= 0 || intent.PreflightName == "" || intent.PreflightJobID == r.JobID {
		return bad()
	}
	if b.DownstreamName != "" && (requireCompute || r.JobID != 0 || strings.TrimSpace(b.DownstreamName) != b.DownstreamName || len(b.DownstreamName) > 128 || b.DownstreamName == intent.PreflightName) {
		return bad()
	}
	rb, _ := json.Marshal(r)
	if _, err := newControlledDispatchShape(rb, receiptHash(rb), &receiptProofShapeOnly{}, !requireCompute && b.DownstreamName != ""); err != nil {
		return bad()
	}
	ri, err := root.Stat(".")
	if err != nil || !ri.IsDir() || ri.Mode().Perm() != 0700 {
		return bad()
	}
	// Independently opened operator intent, not a token-created request.
	fi, err := root.Lstat(operatorReceiptFile)
	if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0400 || fi.Size() > 8192 {
		return bad()
	}
	file, err := root.Open(operatorReceiptFile)
	if err != nil {
		return bad()
	}
	opened, statErr := file.Stat()
	intentBytes, readErr := io.ReadAll(io.LimitReader(file, 8193))
	closeErr := file.Close()
	expectedBytes, _ := json.Marshal(b)
	if statErr != nil || !os.SameFile(fi, opened) || readErr != nil || closeErr != nil || len(intentBytes) > 8192 || string(intentBytes) != string(expectedBytes) || receiptHash(intentBytes) != intent.ApprovedDigest {
		return bad()
	}
	c := &pilotOIDCClaims{}
	token, err := jwt.ParseWithClaims(raw, c, func(t *jwt.Token) (any, error) {
		if t.Header["typ"] != "JWT" || t.Header["jku"] != nil || t.Header["jwk"] != nil || t.Header["x5u"] != nil || t.Header["crit"] != nil {
			return nil, errPilotOIDC
		}
		kid, ok := t.Header["kid"].(string)
		if !ok || v.keys[kid] == nil {
			return nil, errPilotOIDC
		}
		return v.keys[kid], nil
	}, jwt.WithValidMethods([]string{"RS256"}), jwt.WithIssuer(pilotOIDCIssuer), jwt.WithAudience(pilotOIDCAudience), jwt.WithSubject(intent.Subject), jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithTimeFunc(v.now))
	if err != nil || !token.Valid || c.ExpiresAt == nil || c.IssuedAt == nil || c.NotBefore == nil || c.ID == "" || len(c.ID) > 128 || len(c.Audience) != 1 || c.ExpiresAt.Time.Sub(c.IssuedAt.Time) > 10*time.Minute || v.now().Sub(c.IssuedAt.Time) > 5*time.Minute {
		return bad()
	}
	id := func(n int64) string { return strconv.FormatInt(n, 10) }
	if c.Repository != r.Repository || c.RepositoryID != id(r.RepositoryID) || c.Visibility != "private" || c.WorkflowRef != r.Repository+"/"+r.Workflow+"@refs/heads/main" || c.WorkflowSHA != r.HeadSHA || c.SHA != r.HeadSHA || c.Ref != "refs/heads/main" || c.RefType != "branch" || c.RunID != id(r.RunID) || c.Attempt != "1" || c.Event != "workflow_dispatch" || c.ActorID != id(r.ActorID) || c.CheckRunID != id(intent.PreflightCheckRunID) || c.RunnerEnvironment != "self-hosted" {
		return bad()
	}
	evidence, err := reader.ReadOIDCAttempt(ctx, r)
	if err != nil || ctx.Err() != nil {
		return bad()
	}
	run := evidence.Run
	if run.ID != r.RunID || run.RunAttempt != 1 || run.Repository.ID != r.RepositoryID || run.HeadRepository.ID != r.HeadRepositoryID || run.WorkflowID != r.WorkflowID || run.HeadSHA != r.HeadSHA || run.HeadBranch != "main" || run.Event != r.Event || run.Actor.ID != r.ActorID || run.TriggeringActor.ID != r.ActorID {
		return bad()
	}
	if run.Path != r.Workflow && run.Path != r.Workflow+"@refs/heads/main" {
		return bad()
	}
	if len(evidence.Jobs) < 1 || len(evidence.Jobs) > 100 {
		return bad()
	}
	seen := map[int64]bool{}
	pre, compute := false, false
	spec, err := BuildEphemeralRunnerJobSpec(EphemeralRunnerJobRequest{Environment: "stg", OS: "linux", TaskID: r.TaskID, WorkerID: r.WorkerID, RunnerGroup: r.RunnerGroup})
	if err != nil {
		return bad()
	}
	for _, j := range evidence.Jobs {
		if j.ID <= 0 || seen[j.ID] || j.RunID != r.RunID {
			return bad()
		}
		seen[j.ID] = true
		if j.ID == intent.PreflightJobID {
			if j.CheckRunURL != "https://api.github.com/repos/"+r.Repository+"/check-runs/"+id(intent.PreflightCheckRunID) || j.Name != intent.PreflightName || j.HeadSHA != r.HeadSHA || j.HeadBranch != "main" || j.Status != "in_progress" || j.RunnerID != intent.PreflightRunnerID || j.RunnerGroupID != intent.PreflightGroupID {
				return bad()
			}
			pre = true
		}
		if j.ID == r.JobID {
			// A dependent job may be queued or waiting, but must have authoritative
			// attempt membership and no assigned runner before this proof is issued.
			if j.HeadSHA != r.HeadSHA || j.HeadBranch != "main" || (j.Status != "queued" && j.Status != "waiting") || j.RunnerID != 0 || j.RunnerName != "" || !oidcSameLabels(j.Labels, spec.Labels) {
				return bad()
			}
			compute = true
		}
	}
	if !pre || (requireCompute && !compute) {
		return bad()
	}
	// Operator intent key is independent of the incoming token's jti.
	marker := "oidc-intent-consumed-" + b.Instance + "-" + b.Nonce
	data, _ := json.Marshal(b)
	// Burn both the intent and issuer/jti. Sequential durable tombstones fail
	// closed if the second write fails; this is not a multi-record transaction.
	for _, name := range []string{marker, "oidc-token-consumed-" + strings.TrimPrefix(receiptHash([]byte(pilotOIDCIssuer+"\x00"+c.ID)), "sha256:")} {
		f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return bad()
		}
		n, we := f.Write(data)
		se := f.Sync()
		ce := f.Close()
		de := syncJITOwnershipJournalDirectoryPlatform(root, root.Name())
		if we != nil || n != len(data) || se != nil || ce != nil || de != nil || ctx.Err() != nil {
			return bad()
		}
	}

	if !requireCompute {
		record := pilotOIDCCapture{Intent: intent, CapturedAt: v.now().UTC(), ExpiresAt: c.ExpiresAt.Time.UTC()}
		bytes, _ := json.Marshal(record)
		if writeOIDCRecord(ctx, root, oidcCaptureName(b), bytes) != nil {
			return bad()
		}
	}

	return pilotOIDCProof{b}, nil
}

// Only validates receipt shape; never serves as an acceptance authority.
type receiptProofShapeOnly struct{}

func (*receiptProofShapeOnly) VerifyAndClaim(context.Context, string, ControlledDispatchReceipt) error {
	return errPilotOIDC
}

func oidcSameLabels(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[string]bool{}
	for _, v := range a {
		if seen[v] {
			return false
		}
		seen[v] = true
	}
	for _, v := range b {
		if !seen[v] {
			return false
		}
	}
	return true
}
