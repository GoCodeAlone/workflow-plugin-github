package runnerapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func nativeOutputFixture(t *testing.T, osName, arch string) (OwnerTrustedNativePackageDescriptor, string) {
	t.Helper()
	d, err := OwnerTrustedNativePackageForPlatform(osName, arch)
	if err != nil {
		t.Fatal(err)
	}
	return d, "sha256:" + strings.Repeat("a", 64)
}

func nativeOutputRecord(d OwnerTrustedNativePackageDescriptor, digest string, sequence int, phase NativeOwnerOutputPhase, probe, started, exited, empty bool, code int64) NativeOwnerOutputRecord {
	return NativeOwnerOutputRecord{
		Contract: d.OutputContract, Sequence: sequence, Phase: phase, ComponentRef: d.ComponentRef, ComponentDigest: digest,
		Probe: probe, Started: started, Exited: exited, GroupEmpty: empty, ExitCode: code,
	}
}

// Golden field order and shape match the actual native entries' json.Marshal
// plus LF, including false booleans and -1. This is wire compatibility, not
// proof of a process, native workload, or canonical JIT.
func TestNativeOwnerOutputWireCompatibility(t *testing.T) {
	for _, tuple := range [][2]string{{"darwin", "arm64"}, {"windows", "amd64"}} {
		t.Run(tuple[0], func(t *testing.T) {
			d, digest := nativeOutputFixture(t, tuple[0], tuple[1])
			record := nativeOutputRecord(d, digest, 1, NativeOwnerPrepared, false, false, false, false, -1)
			golden := `{"contract":"github.runner-native-owner-output.v1","sequence":1,"phase":"prepared","component_ref":"` + d.ComponentRef + `","component_digest":"` + digest + `","probe":false,"started":false,"exited":false,"group_empty":false,"exit_code":-1}` + "\n"
			frame, err := EncodeNativeOwnerOutputRecord(record, d, digest)
			if err != nil || string(frame) != golden {
				t.Fatal("existing prepared wire changed")
			}
			got, err := DecodeNativeOwnerOutputRecord([]byte(golden), d, digest, 1)
			if err != nil || got != record {
				t.Fatal("existing prepared record refused")
			}
		})
	}
}

func TestNativeOwnerOutputLocalPhases(t *testing.T) {
	darwin, digest := nativeOutputFixture(t, "darwin", "arm64")
	windows, _ := nativeOutputFixture(t, "windows", "amd64")
	for _, tc := range []struct {
		name                          string
		d                             OwnerTrustedNativePackageDescriptor
		seq                           int
		phase                         NativeOwnerOutputPhase
		probe, started, exited, empty bool
		code                          int64
	}{
		{"darwin-normal", darwin, 2, NativeOwnerLocalProcessExited, false, true, true, true, 0},
		{"darwin-nonzero", darwin, 2, NativeOwnerLocalProcessExited, false, true, true, true, 7},
		{"darwin-signaled", darwin, 2, NativeOwnerLocalProcessExited, false, true, true, true, -1},
		{"darwin-probe-refused", darwin, 2, NativeOwnerLocalRefused, true, true, true, true, 7},
		{"darwin-prestart-refused", darwin, 2, NativeOwnerLocalRefused, false, false, false, false, -1},
		{"darwin-probe-prestart-refused", darwin, 2, NativeOwnerLocalRefused, true, false, false, false, -1},
		{"darwin-probe-unknown", darwin, 2, NativeOwnerLocalCleanupUnknown, true, true, false, false, -1},
		{"darwin-probe-quarantine-settled", darwin, 3, NativeOwnerLocalQuarantineSettled, true, true, true, true, -1},
		{"darwin-unknown-reaped-leader", darwin, 2, NativeOwnerLocalCleanupUnknown, false, true, true, false, -1},
		{"darwin-quarantine-settled", darwin, 3, NativeOwnerLocalQuarantineSettled, false, true, true, true, -1},
		{"windows-normal", windows, 2, NativeOwnerLocalProcessExited, false, true, true, true, 0},
		{"windows-nonzero", windows, 2, NativeOwnerLocalProcessExited, false, true, true, true, 1<<32 - 1},
		{"windows-forced-exit-refused", windows, 2, NativeOwnerLocalRefused, false, true, true, true, 0},
		{"windows-prestart-refused", windows, 2, NativeOwnerLocalRefused, false, false, false, false, -1},
		{"windows-unknown-exit", windows, 2, NativeOwnerLocalCleanupUnknown, false, true, true, false, 1},
		{"windows-unknown-before-exit", windows, 2, NativeOwnerLocalCleanupUnknown, false, true, false, false, -1},
		{"windows-quarantine-settled", windows, 3, NativeOwnerLocalQuarantineSettled, false, true, true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := nativeOutputRecord(tc.d, digest, tc.seq, tc.phase, tc.probe, tc.started, tc.exited, tc.empty, tc.code)
			// Independent actual producer-shaped JSON representation. A
			// decoded refused/quarantine phase remains that distinct phase.
			body, err := json.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeNativeOwnerOutputRecord(append(body, '\n'), tc.d, digest, tc.seq)
			if err != nil || got != want {
				t.Fatal("valid local provider observation refused")
			}
			frame, err := EncodeNativeOwnerOutputRecord(want, tc.d, digest)
			if err != nil || !bytes.Equal(frame, append(body, '\n')) {
				t.Fatal("encode changed actual producer wire")
			}
			if tc.seq == 3 {
				if got, err := DecodeNativeOwnerOutputRecord(frame, tc.d, digest, 2); !errors.Is(err, ErrNativeOwnerOutputUnavailable) || got != (NativeOwnerOutputRecord{}) {
					t.Fatal("cleanup-only sequence became normal terminal")
				}
			}
		})
	}
}

func TestNativeOwnerOutputStrictFrame(t *testing.T) {
	d, digest := nativeOutputFixture(t, "darwin", "arm64")
	record := nativeOutputRecord(d, digest, 1, NativeOwnerPrepared, false, false, false, false, -1)
	frame, err := EncodeNativeOwnerOutputRecord(record, d, digest)
	if err != nil {
		t.Fatal(err)
	}
	good := string(frame)
	for _, tc := range []struct {
		name, wire string
	}{
		{"missing-lf", strings.TrimSuffix(good, "\n")},
		{"crlf", strings.TrimSuffix(good, "\n") + "\r\n"},
		{"extra-lf", good + "\n"},
		{"concatenated-record", good + good},
		{"leading-space", " " + good},
		{"trailing-space", strings.TrimSuffix(good, "\n") + " \n"},
		{"over-bound", strings.Repeat(" ", NativeOwnerOutputFrameMax) + "\n"},
		{"unknown-key", strings.Replace(good, `"probe":false`, `"probe":false,"unknown":"inert-private"`, 1)},
		{"duplicate-key", strings.Replace(good, `"probe":false`, `"probe":false,"probe":false`, 1)},
		{"case-alias", strings.Replace(good, `"probe":false`, `"Probe":false`, 1)},
		{"missing-false-key", strings.Replace(good, `"probe":false,`, "", 1)},
		{"null-false-key", strings.Replace(good, `"probe":false`, `"probe":null`, 1)},
		{"noncanonical-number", strings.Replace(good, `"sequence":1`, `"sequence":1.0`, 1)},
		{"malformed-json", good[:10] + "\n"},
		{"wrong-contract", strings.Replace(good, d.OutputContract, "foreign", 1)},
		{"wrong-ref", strings.Replace(good, d.ComponentRef, "provider://foreign/native", 1)},
		{"wrong-digest", strings.Replace(good, digest, "sha256:"+strings.Repeat("b", 64), 1)},
		{"invalid-utf8", strings.Replace(good, d.OutputContract, "\xff", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeNativeOwnerOutputRecord([]byte(tc.wire), d, digest, 1)
			if got != (NativeOwnerOutputRecord{}) || !errors.Is(err, ErrNativeOwnerOutputUnavailable) || strings.Contains(err.Error(), "inert-private") {
				t.Fatal("malformed or foreign frame accepted or disclosed")
			}
		})
	}
	for _, seq := range []int{-1, 0, 2, 3, 4} {
		if got, err := DecodeNativeOwnerOutputRecord(frame, d, digest, seq); got != (NativeOwnerOutputRecord{}) || !errors.Is(err, ErrNativeOwnerOutputUnavailable) {
			t.Fatal("unexpected sequence accepted")
		}
	}
	altered := d
	altered.EntryRole = "foreign"
	if got, err := DecodeNativeOwnerOutputRecord(frame, altered, digest, 1); got != (NativeOwnerOutputRecord{}) || !errors.Is(err, ErrNativeOwnerOutputUnavailable) {
		t.Fatal("unrecognized expected descriptor accepted")
	}
	if got, err := DecodeNativeOwnerOutputRecord(frame, d, "sha256:bad", 1); got != (NativeOwnerOutputRecord{}) || !errors.Is(err, ErrNativeOwnerOutputUnavailable) {
		t.Fatal("invalid expected archive digest accepted")
	}
}

func TestNativeOwnerOutputStateRefusals(t *testing.T) {
	darwin, digest := nativeOutputFixture(t, "darwin", "arm64")
	windows, _ := nativeOutputFixture(t, "windows", "amd64")
	for _, tc := range []struct {
		name   string
		d      OwnerTrustedNativePackageDescriptor
		record NativeOwnerOutputRecord
	}{
		{"ready-started", darwin, nativeOutputRecord(darwin, digest, 1, NativeOwnerPrepared, false, true, false, false, -1)},
		{"ready-code", darwin, nativeOutputRecord(darwin, digest, 1, NativeOwnerPrepared, false, false, false, false, 0)},
		{"ready-wrong-phase", darwin, nativeOutputRecord(darwin, digest, 1, NativeOwnerLocalRefused, false, false, false, false, -1)},
		{"terminal-probe", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalProcessExited, true, true, true, true, 0)},
		{"terminal-no-start", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalProcessExited, false, false, true, true, 0)},
		{"terminal-no-exit", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalProcessExited, false, true, false, false, -1)},
		{"terminal-no-group", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalProcessExited, false, true, true, false, -1)},
		{"darwin-out-of-range", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalProcessExited, false, true, true, true, 256)},
		{"windows-negative-exit", windows, nativeOutputRecord(windows, digest, 2, NativeOwnerLocalProcessExited, false, true, true, true, -1)},
		{"windows-out-of-range", windows, nativeOutputRecord(windows, digest, 2, NativeOwnerLocalProcessExited, false, true, true, true, 1<<32)},
		{"windows-probe", windows, nativeOutputRecord(windows, digest, 2, NativeOwnerLocalRefused, true, true, true, true, 1)},
		{"refused-running", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalRefused, false, true, false, false, -1)},
		{"refused-group-pending", windows, nativeOutputRecord(windows, digest, 2, NativeOwnerLocalRefused, false, true, true, false, 1)},
		{"unknown-settled", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalCleanupUnknown, true, true, true, true, -1)},
		{"unknown-settled-windows", windows, nativeOutputRecord(windows, digest, 2, NativeOwnerLocalCleanupUnknown, false, true, true, true, 1)},
		{"darwin-unknown-observed-code", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalCleanupUnknown, false, true, true, false, 1)},
		{"unknown-no-start", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalCleanupUnknown, false, false, false, false, -1)},
		{"unknown-code-before-exit", windows, nativeOutputRecord(windows, digest, 2, NativeOwnerLocalCleanupUnknown, false, true, false, false, 1)},
		{"quarantine-as-normal", darwin, nativeOutputRecord(darwin, digest, 2, NativeOwnerLocalQuarantineSettled, false, true, true, true, -1)},
		{"quarantine-incomplete", darwin, nativeOutputRecord(darwin, digest, 3, NativeOwnerLocalQuarantineSettled, false, true, true, false, -1)},
		{"terminal-as-quarantine", windows, nativeOutputRecord(windows, digest, 3, NativeOwnerLocalProcessExited, false, true, true, true, 0)},
		{"unknown-phase", darwin, nativeOutputRecord(darwin, digest, 2, "foreign", false, true, true, true, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(tc.record)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeNativeOwnerOutputRecord(append(body, '\n'), tc.d, digest, tc.record.Sequence)
			if got != (NativeOwnerOutputRecord{}) || !errors.Is(err, ErrNativeOwnerOutputUnavailable) {
				t.Fatal("impossible local phase accepted")
			}
			if frame, err := EncodeNativeOwnerOutputRecord(tc.record, tc.d, digest); frame != nil || !errors.Is(err, ErrNativeOwnerOutputUnavailable) {
				t.Fatal("impossible local phase encoded")
			}
		})
	}
}
