package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	// The Darwin native entry tests copy this test binary to the exact
	// private listener path. Intercept only its credential-free probe form.
	if runtime.GOOS == "darwin" && runtime.GOARCH == "arm64" && len(os.Args) == 2 && os.Args[1] == "--version" && filepath.Base(os.Args[0]) == "Runner.Listener" {
		home := os.Getenv("HOME")
		mode, err := os.ReadFile(filepath.Join(home, "native-probe-fixture"))
		_, jitPresent := os.LookupEnv("ACTIONS_RUNNER_INPUT_JITCONFIG")
		_, unrelatedPresent := os.LookupEnv("UNRELATED_PRIVATE_ENV")
		if err != nil || home == "" || jitPresent || unrelatedPresent {
			os.Exit(41)
		}
		if err := os.WriteFile(filepath.Join(home, "native-probe-entered"), []byte("entered"), 0600); err != nil {
			os.Exit(42)
		}
		switch string(mode) {
		case "success":
			os.Exit(0)
		case "fail":
			os.Exit(23)
		case "wait":
			time.Sleep(time.Minute)
			os.Exit(0)
		default:
			os.Exit(43)
		}
	}
	if len(os.Args) == 2 && os.Args[1] == managedCaptureFlag {
		raw, _ := io.ReadAll(io.LimitReader(os.Stdin, maxAgentConfirmedRecord+1))
		var in managedCaptureInput
		_ = json.Unmarshal(raw, &in)
		// Synthetic blocking filesystem operation in the owned collector process.
		if _, err := os.Stat(filepath.Join(in.RunnerDir, "test-block-capture")); err == nil {
			_ = os.WriteFile(filepath.Join(in.RunnerDir, "test-capture-entered"), []byte("entered"), 0600)
			time.Sleep(time.Minute)
		}
		if runManagedCaptureWorker(bytes.NewReader(raw)) != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}
