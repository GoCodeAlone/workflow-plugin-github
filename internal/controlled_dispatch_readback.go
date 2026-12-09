package internal

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

const CapturedAuthorityPath = "/v1/actions/controlled-dispatch/captured-authority"

// CapturedAuthorityRequest is a request binding, not evidence or a credential.
// IntentDigest also pins the operator's instance/nonce and independent identities.
type CapturedAuthorityRequest struct {
	IntentDigest string `json:"intent_digest"`
	Repository   string `json:"repository"`
	Workflow     string `json:"workflow"`
	Ref          string `json:"ref"`
	SHA          string `json:"sha"`
	RunID        int64  `json:"run_id"`
	Attempt      int64  `json:"attempt"`
	RepositoryID int64  `json:"repository_id"`
	GroupID      int64  `json:"group_id"`
	TaskID       string `json:"task_id"`
	WorkerID     string `json:"worker_id"`
	Selector     string `json:"selector"`
}
type CapturedAuthorityResponse struct {
	Status      string `json:"status"`
	RequestHash string `json:"request_hash"`
}

func CapturedAuthorityRequestHash(q CapturedAuthorityRequest) string {
	b, _ := json.Marshal(q)
	return receiptHash(b)
}
func CapturedAuthorityForRequest(r EphemeralRunnerJobRequest, digest, selector string) CapturedAuthorityRequest {
	return CapturedAuthorityRequest{digest, r.Repository, ".github/workflows/" + strings.TrimPrefix(r.Workflow, ".github/workflows/"), r.Ref, r.ExpectedHeadSHA, r.WorkflowRunID, r.ExpectedRunAttempt, r.ExpectedRepositoryID, r.ExpectedRunnerGroupID, r.TaskID, r.WorkerID, selector}
}

// This handler is reachable only in the dedicated signed runtime. It never
// resolves/claims a job, calls GitHub, writes state, or grants JIT permission.
func serveCapturedAuthority(w http.ResponseWriter, r *http.Request, m *githubRunnerProviderModule, digest string, now func() time.Time) {
	w.Header().Set("Cache-Control", "no-store")
	refuse := func() { http.Error(w, "captured authority refused", http.StatusForbidden) }
	if r.Method != "POST" || m.authorizeProvider(map[string]any{"provider_token": bearerToken(r)}) != nil {
		refuse()
		return
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, 8193))
	if err != nil || len(b) > 8192 {
		refuse()
		return
	}
	var q CapturedAuthorityRequest
	if json.Unmarshal(b, &q) != nil {
		refuse()
		return
	}
	canonical, _ := json.Marshal(q)
	if string(b) != string(canonical) {
		refuse()
		return
	}
	if m.controlledDispatch == nil {
		refuse()
		return
	}
	m.controlledDispatch.mu.Lock()
	consumed := m.controlledDispatch.consumed
	m.controlledDispatch.mu.Unlock()
	if consumed {
		refuse()
		return
	}
	intent, err := loadPilotRuntimeIntent(m, digest)
	if err != nil {
		refuse()
		return
	}
	a := intent.Binding.Receipt
	expected := CapturedAuthorityRequest{digest, a.Repository, ".github/workflows/" + strings.TrimPrefix(a.Workflow, ".github/workflows/"), a.CanonicalRef, a.HeadSHA, a.RunID, a.Attempt, a.RepositoryID, a.GroupID, a.TaskID, a.WorkerID, intent.Binding.DownstreamName}
	if q != expected || r.Context().Err() != nil {
		refuse()
		return
	}
	proof, err := capturedOIDCVerifier(m, intent, now)
	if err != nil || proof(r.Context(), a) != nil {
		refuse()
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(CapturedAuthorityResponse{"captured-authority-only-not-job-eligibility", CapturedAuthorityRequestHash(q)})
}
