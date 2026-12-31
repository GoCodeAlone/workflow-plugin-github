package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GoCodeAlone/workflow-plugin-github/v2/internal"
)

func TestManagedLocalOutputActualEntry(t *testing.T) {
	raw, err := os.ReadFile("testdata/agent-confirmed-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"capture_deadline", "collected", "local_only", "exit_error", "missing_output", "no_artifact_paths", "unsupported", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			var env map[string]any
			if json.Unmarshal(raw, &env) != nil {
				t.Fatal("fixture")
			}
			input := env["input"].(map[string]any)
			input["task_id"] = "synthetic-pilot-task"
			input["worker_id"] = "synthetic-worker"
			if mode != "no_artifact_paths" {
				input["artifact_paths"] = []string{"result.txt"}
			}
			encoded, _ := json.Marshal(input)
			var req internal.EphemeralRunnerJobRequest
			if json.Unmarshal(encoded, &req) != nil {
				t.Fatal("request")
			}
			spec, err := internal.BuildEphemeralRunnerJobSpec(req)
			if err != nil {
				t.Fatal(err)
			}
			env["task_id"] = req.TaskID
			env["lease_id"] = "lease-" + req.TaskID + "-" + req.WorkerID
			record := env["server_managed_handoff"].(map[string]any)
			record["lease_expires_at"] = time.Now().Add(time.Minute).Format(time.RFC3339Nano)
			record["ack_deadline"] = time.Now().Add(20 * time.Second).Format(time.RFC3339Nano)
			binding := record["binding"].(map[string]any)
			handoff := record["handoff"].(map[string]any)
			ack := record["ack"].(map[string]any)
			for _, obj := range []map[string]any{binding, handoff, ack} {
				obj["operation_id"] = "synthetic-jit-operation"
				obj["lease_id"] = env["lease_id"]
			}
			for _, obj := range []map[string]any{binding, handoff} {
				obj["task_id"] = req.TaskID
				obj["runner_name"] = spec.RunnerName
			}
			binding["worker_id"] = req.WorkerID
			rawEntry, _ := json.Marshal(env)
			dir := t.TempDir()
			dir, _ = filepath.EvalSymlinks(dir)
			script := "#!/bin/sh\nmkdir -p _work/Private/Private\nprintf 'benign runner-local output\\n' > _work/Private/Private/result.txt\nexit 0\n"
			if mode == "exit_error" {
				script += ""
				script = strings.Replace(script, "exit 0", "exit 7", 1)
			}
			if mode == "missing_output" {
				script = "#!/bin/sh\nexit 0\n"
			}
			if err = os.WriteFile(filepath.Join(dir, "run.sh"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256([]byte(script))
			cfg := managedListenerConfig{RunnerDir: dir, ExecutableSHA256: hex.EncodeToString(sum[:]), ComponentRef: binding["component_ref"].(string), ComponentDigest: binding["component_digest"].(string), MaxDuration: 2 * time.Second, ShutdownGrace: 100 * time.Millisecond, Report: func(context.Context, managedListenerStatus) error { return nil }, LocalOutputContract: "github.runner-local-output.v1"}
			if mode == "local_only" {
				cfg.Report = nil
			}
			if mode == "unsupported" {
				cfg.LocalOutputContract = "unknown"
			}
			if mode == "disabled" {
				cfg.LocalOutputContract = ""
			}
			if mode == "capture_deadline" {
				cfg.MaxDuration = 500 * time.Millisecond
				if err = os.WriteFile(filepath.Join(dir, "test-block-capture"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			outDir := t.TempDir()
			t.Chdir(outDir)
			var stdout, stderr bytes.Buffer
			err = runWithIOContextAndManaged(t.Context(), []string{"--agent-confirmed-v1"}, bytes.NewReader(rawEntry), &stdout, &stderr, &cfg)
			if mode == "capture_deadline" {
				if _, e := os.Stat(filepath.Join(dir, "test-capture-entered")); e != nil {
					t.Fatal("collector never entered blocking operation")
				}
				for _, name := range []string{proofArtifactName, workloadArtifactArchiveName} {
					if _, e := os.Stat(name); !os.IsNotExist(e) {
						t.Fatal("canceled collector published artifact")
					}
				}
				matches, _ := filepath.Glob(".managed-capture-*")
				if len(matches) != 0 {
					t.Fatal("collector stage retained")
				}
			}
			if mode != "collected" && mode != "local_only" {
				if err == nil || stdout.Len() != 0 {
					t.Fatal("incomplete collection accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var out dynamicProviderOutput
			if json.Unmarshal(stdout.Bytes(), &out) != nil || len(out.Artifacts) != 2 {
				t.Fatal("missing ordinary artifact output")
			}
			proof, err := os.ReadFile(proofArtifactName)
			if err != nil {
				t.Fatal(err)
			}
			var result internal.EphemeralRunnerJobResult
			if json.Unmarshal(proof, &result) != nil {
				t.Fatal("result")
			}
			if result.TaskID != req.TaskID || result.WorkerID != req.WorkerID || result.RunnerID != 42 || result.WorkflowRunID != 0 || result.WorkflowJobID != 0 || result.WorkflowJobStatus != "" || result.WorkflowVerificationStatus != "server_verification_required" {
				t.Fatal("local result claimed GitHub outcome or lost identity")
			}
			if bytes.Contains(proof, []byte("synthetic-transient-jit")) || stderr.Len() != 0 {
				t.Fatal("credential/output leak")
			}
			if dest := os.Getenv("PROVIDER_LOCAL_CAPTURE_DIR"); dest != "" && mode == "collected" {
				if e := os.WriteFile(filepath.Join(dest, "approved-input.json"), encoded, 0600); e != nil {
					t.Fatal(e)
				}
				for _, name := range out.Artifacts {
					b, e := os.ReadFile(name)
					if e != nil {
						t.Fatal(e)
					}
					if e = os.WriteFile(filepath.Join(dest, name), b, 0600); e != nil {
						t.Fatal(e)
					}
				}
				if e := os.WriteFile(filepath.Join(dest, "stdout.json"), stdout.Bytes(), 0600); e != nil {
					t.Fatal(e)
				}
			}
		})
	}
}
