#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../../runnerapi"
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none GOVCS=*:off GOSUMDB=off GOFLAGS=

expected=github.com/GoCodeAlone/workflow-plugin-github/runnerapi
[[ "$(go list -m)" == "$expected" ]]
[[ "$(go list -m all)" == "$expected" ]]

# Forbid hidden local replacement or dependency requirements.
go mod edit -json | python3 -c '
import json, sys
m = json.load(sys.stdin)
assert m["Module"]["Path"] == "github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
for field in ("Require", "Replace", "Exclude", "Tool"):
    assert not m.get(field), field
'

# Include test dependencies in the stdlib-only boundary check.
go list -deps -test -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./... |
python3 -c '
import sys
prefix = "github.com/GoCodeAlone/workflow-plugin-github/runnerapi"
for line in sys.stdin:
    path = line.strip()
    if not path:
        continue
    assert path == prefix or path.startswith(prefix + "/") or \
        path.startswith(prefix + " ") or path == prefix + ".test", path
'

go test -mod=readonly -race ./... -count=1 -timeout=5m
git diff --exit-code -- go.mod go.sum
