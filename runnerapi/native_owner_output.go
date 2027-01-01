package runnerapi

import (
	"bytes"
	"encoding/json"
	"errors"
)

// NativeOwnerOutputPhase is local provider-process evidence only. Prepared
// means the entry completed its declared local preparation; it is not proof
// of upstream assignment, external completion, or an outer process group.
type NativeOwnerOutputPhase string

const (
	NativeOwnerPrepared               NativeOwnerOutputPhase = "prepared"
	NativeOwnerLocalProcessExited     NativeOwnerOutputPhase = "local_process_exited"
	NativeOwnerLocalRefused           NativeOwnerOutputPhase = "local_refused"
	NativeOwnerLocalCleanupUnknown    NativeOwnerOutputPhase = "local_cleanup_unknown"
	NativeOwnerLocalQuarantineSettled NativeOwnerOutputPhase = "local_quarantine_settled"
)

// NativeOwnerOutputRecord preserves the existing Darwin and Windows native
// package-entry wire contract. It reports local facts, not canonical proof,
// successful exit of the outer owner process, or permission to release a lease.
// A controller must independently own and verify process/pipe custody.
type NativeOwnerOutputRecord struct {
	Contract        string                 `json:"contract"`
	Sequence        int                    `json:"sequence"`
	Phase           NativeOwnerOutputPhase `json:"phase"`
	ComponentRef    string                 `json:"component_ref"`
	ComponentDigest string                 `json:"component_digest"`
	Probe           bool                   `json:"probe"`
	Started         bool                   `json:"started"`
	Exited          bool                   `json:"exited"`
	GroupEmpty      bool                   `json:"group_empty"`
	ExitCode        int64                  `json:"exit_code"`
}

// NativeOwnerOutputFrameMax includes the single terminating newline. Actual
// native entry producers cap the JSON object at 4095 bytes.
const NativeOwnerOutputFrameMax = 4096

var ErrNativeOwnerOutputUnavailable = errors.New("native owner output unavailable")

func validNativeOwnerOutput(record NativeOwnerOutputRecord, expected OwnerTrustedNativePackageDescriptor, componentDigest string, sequence int) bool {
	declared, err := OwnerTrustedNativePackageForPlatform(expected.OS, expected.Arch)
	if err != nil || expected != declared || !validNativeProviderArchiveDigest(componentDigest) ||
		record.Contract != declared.OutputContract || record.ComponentRef != declared.ComponentRef ||
		record.ComponentDigest != componentDigest || record.Sequence != sequence {
		return false
	}
	// Darwin reports the POSIX process exit status or -1. Windows obtains
	// uint32 exit status from the actual process handle before setting Exited.
	// Its -1 value is reserved for an unobserved exit and it never emits a
	// probe record. These are local wire consistency checks only.
	if record.ExitCode < -1 || (!record.Started && (record.Exited || record.GroupEmpty || record.ExitCode != -1)) ||
		(!record.Exited && (record.GroupEmpty || record.ExitCode != -1)) {
		return false
	}
	if declared.OS == "darwin" && record.ExitCode > 255 {
		return false
	}
	if declared.OS == "windows" && (record.Probe || record.ExitCode > 1<<32-1 ||
		(record.Exited && record.ExitCode < 0)) {
		return false
	}
	switch sequence {
	case 1:
		return record.Phase == NativeOwnerPrepared && !record.Probe && !record.Started &&
			!record.Exited && !record.GroupEmpty && record.ExitCode == -1
	case 2:
		switch record.Phase {
		case NativeOwnerLocalProcessExited:
			return !record.Probe && record.Started && record.Exited && record.GroupEmpty
		case NativeOwnerLocalRefused:
			// A settled failed/forced process or failed Darwin probe can
			// report these facts. Refusal is never normal terminal success.
			return !record.Started || (record.Exited && record.GroupEmpty)
		case NativeOwnerLocalCleanupUnknown:
			return record.Started && !record.GroupEmpty && (declared.OS != "darwin" || record.ExitCode == -1)
		}
	case 3:
		// Darwin may reconcile a failed probe, and Windows a pending
		// listener. Neither is normal completion or an external receipt.
		return record.Phase == NativeOwnerLocalQuarantineSettled && record.Started && record.Exited && record.GroupEmpty
	}
	return false
}

// DecodeNativeOwnerOutputRecord accepts one complete canonical newline-
// terminated frame from the exact declared native entry. The caller supplies
// its already authenticated expected component digest and next sequence;
// this function cannot advance a sequence, authorize a JIT, prove physical
// terminal custody or validate a canonical quarantine. Sequence 3 is
// cleanup-only and must not be requested as the normal sequence 2 outcome.
func DecodeNativeOwnerOutputRecord(frame []byte, expected OwnerTrustedNativePackageDescriptor, componentDigest string, expectedSequence int) (NativeOwnerOutputRecord, error) {
	refuse := func() (NativeOwnerOutputRecord, error) {
		return NativeOwnerOutputRecord{}, ErrNativeOwnerOutputUnavailable
	}
	if len(frame) < 3 || len(frame) > NativeOwnerOutputFrameMax || frame[len(frame)-1] != '\n' {
		return refuse()
	}
	body := frame[:len(frame)-1]
	var record NativeOwnerOutputRecord
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&record) != nil {
		return refuse()
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(body, canonical) ||
		!validNativeOwnerOutput(record, expected, componentDigest, expectedSequence) {
		// Re-encoding also refuses duplicate/case-alias or missing keys,
		// trailing data, whitespace/alternate representations, and invalid
		// UTF-8 without exposing any received raw record or error string.
		return refuse()
	}
	return record, nil
}

// EncodeNativeOwnerOutputRecord renders the same existing canonical wire
// record for the provider's native entry. The caller remains responsible for
// exact sequence and truthful process observations; this is not a receipt
// signer or a transport or process owner.
func EncodeNativeOwnerOutputRecord(record NativeOwnerOutputRecord, expected OwnerTrustedNativePackageDescriptor, componentDigest string) ([]byte, error) {
	if !validNativeOwnerOutput(record, expected, componentDigest, record.Sequence) {
		return nil, ErrNativeOwnerOutputUnavailable
	}
	body, err := json.Marshal(record)
	if err != nil || len(body) >= NativeOwnerOutputFrameMax {
		return nil, ErrNativeOwnerOutputUnavailable
	}
	return append(body, '\n'), nil
}
