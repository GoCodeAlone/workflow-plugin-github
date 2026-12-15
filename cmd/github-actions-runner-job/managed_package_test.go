package main

import (
	"bytes"
	"context"
	"testing"
)

func TestManagedPackageLaunchRefusals(t *testing.T) {
	for _, args := range [][]string{{"--managed-package-v1"}, {"--package-output-contract=github.runner-local-output.v1"}, {"--managed-package-v1", "--spec"}, {"--managed-package-v1", "--package-output-contract=unknown"}, {"--managed-package-v1", "--agent-confirmed-v1"}} {
		var out, diag bytes.Buffer
		if runWithIOContext(context.Background(), args, bytes.NewBufferString(`{}`), &out, &diag) == nil || out.Len() != 0 {
			t.Fatal("unqualified package launch accepted")
		}
	}
}
