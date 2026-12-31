package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
	"github.com/GoCodeAlone/workflow-plugin-github/v2/providercontract"
)

const agentConfirmedContract = "compute.provider-agent-confirmed.v1"
const maxAgentConfirmedRecord = 1 << 20

var errAgentConfirmedRecord = errors.New("agent-confirmed provider record refused")

type agentConfirmedBinding struct {
	Contract        string          `json:"contract"`
	OperationID     string          `json:"operation_id"`
	TaskID          string          `json:"task_id"`
	LeaseID         string          `json:"lease_id"`
	WorkerID        string          `json:"worker_id"`
	RequestDigest   string          `json:"request_digest"`
	RunnerName      string          `json:"runner_name"`
	CreatedRevision int64           `json:"created_revision"`
	ProviderConfig  json.RawMessage `json:"provider_config"`
	ComponentRef    string          `json:"component_ref"`
	ComponentDigest string          `json:"component_digest"`
}
type agentConfirmedACK struct {
	OperationID  string `json:"operation_id"`
	LeaseID      string `json:"lease_id"`
	AttemptNonce string `json:"attempt_nonce"`
	RunnerID     int64  `json:"runner_id"`
	Revision     int64  `json:"revision"`
	Phase        string `json:"phase"`
}
type agentConfirmedHandoff struct {
	OperationID     string `json:"operation_id"`
	TaskID          string `json:"task_id"`
	LeaseID         string `json:"lease_id"`
	RequestDigest   string `json:"request_digest"`
	RunnerID        int64  `json:"runner_id"`
	RunnerName      string `json:"runner_name"`
	EncodedJIT      string `json:"encoded_jit_config"`
	AttemptNonce    string `json:"attempt_nonce"`
	CreatedRevision int64  `json:"created_revision"`
}
type agentConfirmedRecord struct {
	Contract       string          `json:"contract"`
	Binding        json.RawMessage `json:"binding"`
	LeaseExpiresAt time.Time       `json:"lease_expires_at"`
	ACKDeadline    time.Time       `json:"ack_deadline"`
	ACK            json.RawMessage `json:"ack"`
	Handoff        json.RawMessage `json:"handoff"`
}

// Local trusted-agent receipt on private stdin, NOT cryptographic attestation.
// It proves neither process presence nor workflow completion.
type agentConfirmedLaunch struct {
	componentRef, componentDigest string
	attemptNonce                  string
	ackRevision                   int64
	operationID, leaseID          string
	runnerID                      int64
	encodedJIT                    string
	expires                       time.Time
	ackDeadline                   time.Time
	request                       internal.EphemeralRunnerJobRequest
	spec                          internal.EphemeralRunnerJobSpec
}

func (agentConfirmedLaunch) String() string    { return "[agent-confirmed launch]" }
func (agentConfirmedLaunch) GoString() string  { return "[agent-confirmed launch]" }
func (agentConfirmedHandoff) String() string   { return "[provider handoff]" }
func (agentConfirmedHandoff) GoString() string { return "[provider handoff]" }
func (agentConfirmedRecord) String() string    { return "[agent-confirmed record]" }
func (agentConfirmedRecord) GoString() string  { return "[agent-confirmed record]" }

// Exact keys reject duplicates, case-fold aliases, null, unknown and trailing
// documents before typed decoding. No malformed input is included in errors.
func decodeAgentObject(raw []byte, out any, keys ...string) error {
	if len(raw) == 0 || len(raw) > maxAgentConfirmedRecord || !utf8.Valid(raw) {
		return errAgentConfirmedRecord
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return errAgentConfirmedRecord
	}
	allowed := map[string]bool{}
	for _, k := range keys {
		allowed[k] = true
	}
	seen := map[string]bool{}
	for d.More() {
		tok, err = d.Token()
		k, ok := tok.(string)
		if err != nil || !ok || !allowed[k] || seen[k] {
			return errAgentConfirmedRecord
		}
		seen[k] = true
		var v json.RawMessage
		if d.Decode(&v) != nil || bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			return errAgentConfirmedRecord
		}
	}
	if tok, err = d.Token(); err != nil || tok != json.Delim('}') || len(seen) != len(allowed) {
		return errAgentConfirmedRecord
	}
	if _, err = d.Token(); err != io.EOF {
		return errAgentConfirmedRecord
	}
	if json.Unmarshal(raw, out) != nil {
		return errAgentConfirmedRecord
	}
	return nil
}
func managedHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
func managedNonce(s string) bool {
	if len(s) != 36 {
		return false
	}
	for _, i := range []int{8, 13, 18, 23} {
		if s[i] != '-' {
			return false
		}
	}
	raw := strings.ReplaceAll(s, "-", "")
	return managedHex(raw, 32) && raw != strings.Repeat("0", 32)
}

func parseAgentConfirmed(e dynamicProviderEnvelope, now time.Time) (agentConfirmedLaunch, error) {
	return parseAgentConfirmedForMode(e, now, false)
}

func parseAgentConfirmedForMode(e dynamicProviderEnvelope, now time.Time, ownerTrustedDarwin bool) (agentConfirmedLaunch, error) {
	return parseAgentConfirmedForProfile(e, now, nativeRunnerProfileForDarwin(ownerTrustedDarwin))
}

func parseAgentConfirmedForProfile(e dynamicProviderEnvelope, now time.Time, profile nativeRunnerProfile) (agentConfirmedLaunch, error) {
	refuse := func() (agentConfirmedLaunch, error) { return agentConfirmedLaunch{}, errAgentConfirmedRecord }
	var r agentConfirmedRecord
	var b agentConfirmedBinding
	var a agentConfirmedACK
	var h agentConfirmedHandoff
	if decodeAgentObject(e.ServerManagedHandoff, &r, "contract", "binding", "lease_expires_at", "ack_deadline", "ack", "handoff") != nil || r.Contract != agentConfirmedContract || now.IsZero() || !now.Before(r.LeaseExpiresAt) || !now.Before(r.ACKDeadline) || r.ACKDeadline.After(r.LeaseExpiresAt) {
		return refuse()
	}
	if decodeAgentObject(r.Binding, &b, "contract", "operation_id", "task_id", "lease_id", "worker_id", "request_digest", "runner_name", "created_revision", "provider_config", "component_ref", "component_digest") != nil || decodeAgentObject(r.ACK, &a, "operation_id", "lease_id", "attempt_nonce", "runner_id", "revision", "phase") != nil || decodeAgentObject(r.Handoff, &h, "operation_id", "task_id", "lease_id", "request_digest", "runner_id", "runner_name", "encoded_jit_config", "attempt_nonce", "created_revision") != nil {
		return refuse()
	}
	// Retain existing schema/approved-head/request validation; no legacy sidecar.
	if e.validateForProfile(profile) != nil {
		return refuse()
	}
	var configKeys map[string]json.RawMessage
	if decodeAgentObject(b.ProviderConfig, &configKeys, "plugin_id", "provider_id", "contract_id", "version", "config_ref", "config_digest") != nil {
		return refuse()
	}
	bc, err := decodeProviderConfigForProfile(b.ProviderConfig, profile)
	if err != nil {
		return refuse()
	}
	ec, err := decodeProviderConfigForProfile(e.ProviderConfig, profile)
	if err != nil || bc != ec {
		return refuse()
	}
	var req internal.EphemeralRunnerJobRequest
	var spec internal.EphemeralRunnerJobSpec
	if profile != nativeRunnerLegacy || ec.ContractID == providercontract.GitHubRunnerManagedAttachContractID {
		// New attach never accepts caller-selected sidecar authority. The
		// released compiler binds the job, registration inventory and launch
		// parameters to the same digest independently computed by the server.
		if decodeAgentObject(e.ProviderConfig, &configKeys, "plugin_id", "provider_id", "contract_id", "version", "config_ref", "config_digest") != nil {
			return refuse()
		}
		compile := runnerapi.CompileManagedQueuedWorkflowInput
		targetOS := "linux"
		if profile != nativeRunnerLegacy {
			var arch, contract string
			var ok bool
			compile, targetOS, arch, contract, ok = profile.compiler()
			if !ok || ec.ContractID != contract || runtime.GOOS != targetOS || runtime.GOARCH != arch {
				return refuse()
			}
		}
		compiled, err := compile(e.Input)
		if err != nil || compiled.Architecture != runtime.GOARCH || compiled.RequestDigest != b.RequestDigest {
			return refuse()
		}
		req = internal.EphemeralRunnerJobRequest{
			Mode: internal.EphemeralRunnerJobModeAttachToQueued, OS: targetOS, WorkerID: compiled.Spec.WorkerID, TaskID: compiled.Spec.TaskID,
			Organization: compiled.Spec.Organization, Repository: compiled.Target.Repository, RunnerGroup: compiled.Spec.RunnerGroup,
			RequirePreflight: true, TimeoutSeconds: compiled.Spec.TimeoutSeconds, RequiredRuntimeCaps: compiled.Spec.RequiredRuntimeCaps,
			ArtifactPaths: compiled.Spec.ArtifactPaths,
		}
		if profile != nativeRunnerLegacy {
			req.ExpectedHeadSHA = compiled.Target.HeadSHA
			req.ExpectedRepositoryID = compiled.Target.RepositoryID
			req.ExpectedRunnerGroupID = compiled.RunnerGroupID
			req.ExpectedRunAttempt = compiled.Target.Attempt
			req.Ref = compiled.Target.Ref
			req.WorkflowRunID = compiled.Target.RunID
			req.WorkflowJobID = compiled.Target.JobID
		}
		spec = internal.EphemeralRunnerJobSpec{RunnerName: compiled.Spec.RunnerName, RunnerGroup: compiled.Spec.RunnerGroup, Labels: compiled.Spec.Labels}
	} else {
		req, err = decodeEphemeralRunnerRequest(e.Input)
		if err != nil {
			return refuse()
		}
		spec, err = internal.BuildEphemeralRunnerJobSpec(req)
		if err != nil || req.Mode != internal.EphemeralRunnerJobModeDispatchThenWait || req.DispatchContract != internal.ApprovedDispatchContractV1 {
			return refuse()
		}
	}
	if b.Contract != "compute.provider-jit-handoff.v1" || b.OperationID == "" || b.TaskID != e.TaskID || b.TaskID != req.TaskID || b.LeaseID != e.LeaseID || b.WorkerID != req.WorkerID || b.RunnerName != spec.RunnerName || !managedHex(b.RequestDigest, 64) || b.CreatedRevision <= 0 || b.CreatedRevision == math.MaxInt64 || !strings.HasPrefix(b.ComponentRef, "provider://workflow-plugin-github/") || !strings.HasPrefix(b.ComponentDigest, "sha256:") || !managedHex(strings.TrimPrefix(b.ComponentDigest, "sha256:"), 64) {
		return refuse()
	}
	if h.OperationID != b.OperationID || h.TaskID != b.TaskID || h.LeaseID != b.LeaseID || h.RequestDigest != b.RequestDigest || h.RunnerName != b.RunnerName || h.CreatedRevision != b.CreatedRevision || h.RunnerID <= 0 || !managedNonce(h.AttemptNonce) || strings.TrimSpace(h.EncodedJIT) == "" {
		return refuse()
	}
	if a.OperationID != h.OperationID || a.LeaseID != h.LeaseID || a.AttemptNonce != h.AttemptNonce || a.RunnerID != h.RunnerID || a.Revision != h.CreatedRevision+1 || a.Phase != "acknowledged" {
		return refuse()
	}
	return agentConfirmedLaunch{componentRef: b.ComponentRef, componentDigest: b.ComponentDigest, attemptNonce: a.AttemptNonce, ackRevision: a.Revision, operationID: b.OperationID, leaseID: b.LeaseID, runnerID: h.RunnerID, encodedJIT: h.EncodedJIT, expires: r.LeaseExpiresAt, ackDeadline: r.ACKDeadline, request: req, spec: spec}, nil
}

// Continuation is a private execution dependency, never a URL or task option.
// No production continuation is installed until central lifecycle completion
// and recovery are wired. The accepted record alone grants no dispatch rights.
type agentConfirmedContinuation func(context.Context, agentConfirmedLaunch) error

func continueAgentConfirmed(ctx context.Context, e dynamicProviderEnvelope, now func() time.Time, continuation agentConfirmedContinuation) error {
	if ctx == nil || ctx.Err() != nil || now == nil {
		return errAgentConfirmedRecord
	}
	launch, err := parseAgentConfirmed(e, now())
	if err != nil || continuation == nil {
		return errAgentConfirmedRecord
	}
	work, cancel := context.WithDeadline(ctx, launch.expires)
	defer cancel()
	if work.Err() != nil || !now().Before(launch.ackDeadline) || !now().Before(launch.expires) {
		return errAgentConfirmedRecord
	}
	if continuation(work, launch) != nil || work.Err() != nil {
		return errAgentConfirmedRecord
	}
	return nil
}

// Preserve legacy decoding while making the managed envelope exact, including
// the reserved-field spelling. Presence (even null) never falls back.
func (e *dynamicProviderEnvelope) UnmarshalJSON(raw []byte) error {
	type plain dynamicProviderEnvelope
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return errAgentConfirmedRecord
	}
	managed := false
	for k := range fields {
		if strings.EqualFold(k, "server_managed_handoff") {
			managed = true
		}
	}
	var out plain
	if managed {
		if decodeAgentObject(raw, &out, "protocol_version", "task_id", "lease_id", "provider_config", "operation", "input", "server_managed_handoff") != nil {
			return errAgentConfirmedRecord
		}
	} else {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.DisallowUnknownFields()
		if err := decodeExactlyOneJSON(d, &out); err != nil {
			return err
		}
	}
	*e = dynamicProviderEnvelope(out)
	return nil
}
