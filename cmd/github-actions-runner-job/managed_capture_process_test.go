package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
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
