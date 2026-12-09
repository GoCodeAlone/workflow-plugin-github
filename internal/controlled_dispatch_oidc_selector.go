package internal

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// installCapturedOIDCSelector is dormant. The selector comes only from the exact
// operator-approved workflow/intent, never the JIT request. A missing numeric ID
// at capture is intentional; it is learned only from authoritative attempt jobs.
func installCapturedOIDCSelector(m *githubRunnerProviderModule, intent pilotOIDCIntent, reader pilotOIDCReader, now func() time.Time) (http.Handler, error) {
	b := intent.Binding
	if b.DownstreamName == "" || strings.TrimSpace(b.DownstreamName) != b.DownstreamName || b.DownstreamName == intent.PreflightName || b.Receipt.JobID != 0 || reader == nil {
		return nil, errPilotOIDC
	}
	proof, err := capturedOIDCVerifier(m, intent, now)
	if err != nil {
		return nil, err
	}
	// Recheck the immutable operator file, independent digest and exact selector.
	f, err := m.stateRoot.Open(operatorReceiptFile)
	if err != nil {
		return nil, errPilotOIDC
	}
	fi, se := f.Stat()
	raw, re := io.ReadAll(io.LimitReader(f, 8193))
	ce := f.Close()
	before, le := m.stateRoot.Lstat(operatorReceiptFile)
	expected, _ := json.Marshal(b)
	if se != nil || le != nil || !before.Mode().IsRegular() || !os.SameFile(fi, before) || fi.Mode().Perm() != 0400 || re != nil || ce != nil || len(raw) > 8192 || string(raw) != string(expected) || receiptHash(raw) != intent.ApprovedDigest {
		return nil, errPilotOIDC
	}
	gate := &controlledDispatchGate{signedInProgress: true}
	gate.prepare = func(ctx context.Context) error {
		if err := proof(ctx, b.Receipt); err != nil {
			return err
		}
		evidence, err := reader.ReadOIDCAttempt(ctx, b.Receipt)
		if err != nil || ctx.Err() != nil {
			return errPilotOIDC
		}
		r := b.Receipt
		run := evidence.Run
		if run.Status != "queued" && run.Status != "waiting" && run.Status != "in_progress" {
			return errPilotOIDC
		}
		if run.ID != r.RunID || run.RunAttempt != 1 || run.Repository.ID != r.RepositoryID || run.HeadRepository.ID != r.HeadRepositoryID || run.WorkflowID != r.WorkflowID || run.HeadSHA != r.HeadSHA || run.HeadBranch != "main" || run.Event != r.Event || run.Actor.ID != r.ActorID || run.TriggeringActor.ID != r.ActorID {
			return errPilotOIDC
		}
		if len(evidence.Jobs) == 0 || len(evidence.Jobs) > 100 {
			return errPilotOIDC
		}
		seen := map[int64]bool{}
		matches := 0
		var selected pilotOIDCJob
		for _, j := range evidence.Jobs {
			if j.ID <= 0 || seen[j.ID] || j.RunID != r.RunID {
				return errPilotOIDC
			}
			seen[j.ID] = true
			if j.Name == b.DownstreamName {
				matches++
				selected = j
			}
		}
		if matches != 1 || selected.ID == intent.PreflightJobID || selected.Status != "queued" || selected.RunnerID != 0 || selected.RunnerName != "" || selected.HeadSHA != r.HeadSHA || selected.HeadBranch != "main" {
			return errPilotOIDC
		}
		spec, err := BuildEphemeralRunnerJobSpec(EphemeralRunnerJobRequest{Environment: "stg", OS: "linux", TaskID: r.TaskID, WorkerID: r.WorkerID, RunnerGroup: r.RunnerGroup})
		if err != nil || !oidcSameLabels(selected.Labels, spec.Labels) {
			return errPilotOIDC
		}
		r.JobID = selected.ID
		resolved := b
		resolved.Receipt = r
		record, _ := json.Marshal(struct {
			Intent   pilotOIDCIntent        `json:"intent"`
			Resolved operatorReceiptBinding `json:"resolved"`
		}{intent, resolved})
		// Exclusive durable binding burns the intent before registration. Conflicts,
		// partial writes, reopen and parallel consumers cannot replace that binding.
		if writeOIDCRecord(ctx, m.stateRoot, "oidc-job-bound-"+b.Instance+"-"+b.Nonce, record) != nil {
			return errPilotOIDC
		}
		rb, _ := json.Marshal(r)
		authority := &operatorReceiptStore{module: m, binding: resolved, receiptDigest: receiptHash(rb), verify: func(ctx context.Context, got ControlledDispatchReceipt) error {
			if got != r {
				return errPilotOIDC
			}
			return proof(ctx, b.Receipt)
		}, write: func(f *os.File, b []byte) error {
			n, e := f.Write(b)
			if e == nil && n != len(b) {
				return io.ErrShortWrite
			}
			return e
		}, syncFile: func(f *os.File) error { return f.Sync() }, syncDir: m.syncJITOwnershipJournalDirectory}
		gate.receipt = r
		gate.digest = receiptHash(rb)
		gate.authority = authority
		return nil
	}
	m.controlledDispatch = gate
	return m.HTTPHandler(), nil
}
