# Server-managed GitHub queued-job attachment

The additive provider contract `github.runner_provider.managed_attach.v1` uses
`ephemeral_runner_job` with a separate managed-attach input schema. Its
release catalog coexists with the original and approved-dispatch contracts;
their schema bytes and execution rules are unchanged.

Compute must select the explicit contract and independently authorize/observe
the queued run, attempt, job, repository, workflow, ref, head, runner group and
labels. The shared `runnerapi.CompileManagedQueuedWorkflowInput` binds that
identity to the deterministic registration inventory and request digest.
A matching queued observation does not reserve a job or prove assignment.
Only after the server creates an owned JIT registration and acknowledges its
exact handoff can the signed worker package launch its local runner. The worker
requires the private agent-confirmed record, recomputes the digest, checks the
actual Linux runtime and package architecture, and requested capabilities, and cannot fall back
to the legacy sidecar. It never receives a GitHub installation/provider token
through this input contract, and never dispatches an existing queued job.

On clean local exit, paths declared in the request must be collected in the
usual archive. With no declared paths, managed attach produces only
`github-runner-proof.json`. The proof is local observation with
`server_verification_required` and `server_owned` cleanup; it deliberately has
zero external run/job identities and no claimed GitHub success. The server
must independently verify actual job assignment, terminal outcome and exact
owned runner cleanup. No new consumer should use this contract until its
control-plane authority and reconciliation support are qualified.

The approved-dispatch package still requires declared artifact paths for its
managed local output. Existing inputs, catalog IDs and managed receipt
format remain supported; the new schema and digest are explicitly versioned.

## Runner-job image workspace environment (after v1.1.0)

The packaged OCI entrypoint uses the existing isolated, writable `/workspace`
mount for a fresh private home and executable temporary directory per invocation.
The `/workspace` defaults for `HOME`, `TMPDIR`, `TMP` and `TEMP` are sentinels,
not reusable directories. Ordinary tools such as Go can use their standard
home-based dependency/build caches and temporary files without a writable
root filesystem, an additional host mount or host credential/cache variables.
The listener still filters its environment; actual GitHub job-defined variables
remain job configuration.

An explicitly configured `HOME`, `TMPDIR`, `TMP`, `TEMP` or runner directory
must be an owned absolute directory inside this same workspace, with no symlink
or traversal component. Default temp aliases use the chosen temporary directory;
valid explicit aliases are preserved. If a previous image configuration pointed
one of these writable paths into `/home/runner`, `/tmp` or a host path, remove
that override or move it under `/workspace`. The existing default runner archive
location and `/workspace/.github-actions-runner` remain unchanged. Native runner
invocation outside the packaged entrypoint is unchanged.

No reusable workspace or shared dependency cache is enabled by this change.
Compute retains responsibility for its existing workspace cleanup and runtime
ownership; the immutable OCI root filesystem and managed attach authority are
unchanged. Qualify the new signed image and a normal dependency-bearing GitHub
job before replacing an existing runner.
