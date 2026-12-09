# Post-JIT captured authority lifetime

Pre-JIT captured-authority readback remains mandatory. Its validated result is
retained only in this driver invocation, for at most 30 seconds, bound to the
complete immutable request, operator digest/selector and exact sidecar client.
The successful authenticated JIT response supplies the registration ID; only a
successful acknowledgment on that same channel marks the retained evidence usable.
The post-JIT check consumes this process-local evidence, verifies that exact
registration ID/name, and performs the existing fresh run/attempt/job/label and
unassigned-state checks. It does not request unconsumed authority again. The
server-side one-job marker is never reopened. Every driver return clears evidence.
Failure/expiry/request drift/session drift/reuse refuses; no fallback is added.

Focused composition test command (normal and -race):

```
go test -mod=readonly -p=1 -tags=pilotcompositiontest ./cmd/github-actions-runner-job -run '^(TestCaptured|TestStrictPilot)'
```

The build tag excludes the synthetic fixture constructor from ordinary binaries.
The fixture injects a synthetic already-captured record and recording GitHub client;
it uses the real readback handler, selector, durable consume gate, JIT handler,
ownership acknowledgment and actual driver RunGitHubJob path. Positive execution
reaches post-JIT workflow verification, then deliberately stops because the owned
empty runner directory has no executable. No runner child, socket, GitHub request,
credential, installed session or TLS transport is exercised. Existing OIDC signature
and capture tests are separate evidence, not re-proved by this composition.

Normal/race both pass 39 events (38 tests/subtests and package). This is focused,
no-overlay qualification, not the full repository suite. The prior readback tree
and handoff remain unchanged. Independent review is required before publication.
