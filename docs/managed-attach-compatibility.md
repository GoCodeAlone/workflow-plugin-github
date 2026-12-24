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

## Read-only queued demand discovery (runnerapi follow-up)

`runnerapi.NewQueuedDemandDiscovery` accepts the existing verified GitHub App
installation resolver and a reviewed `QueuedDemandScope` (one private,
same-account repository, workflow ID/path/ref, and exact self-hosted label
profile). It discovers the current run/attempt and eligible job without
dispatching, registering, assigning, or canceling anything. The two authorized
events remain push and workflow_dispatch. Labels are ASCII case-normalized
and sorted; the caller's scope is copied.

A scan uses bounded branch/event/active-status inventories, at most twenty
distinct runs, and one complete page (up to 100) of exact-attempt jobs per
run. It refuses pagination, truncated counts, duplicate identities,
unexpected identity/state or partial assignment for a matching queued job.
It rechecks the exact current run before and after reading its attempt jobs.
An absent, ambiguous, incomplete, uncertain, unavailable, or rate-limited
observation returns a typed error and no candidate. Context cancellation
or deadline expiry also returns no candidate. No unsafe partial result is
returned if a later read fails. Rate-limit errors describe Actions reads;
credential resolver refusals remain unavailable.

This is a single-scope snapshot, not an atomic GitHub reservation or an
assertion that no competing eligible jobs exist across the runner group.
The host must combine reviewed scopes, independently verify current group
policy and the exact candidate before admission and again before JIT, retain
durable deduplication and resolve actual assignment/terminal state. No new
credential or webhook configuration is required by this API. Existing
exact-target observers and managed attachment contracts remain compatible.

### Historical attempt observation (runnerapi follow-up)

`NewHistoricalAttemptJobObserver` accepts the same trusted binding and
durably identified `QueuedJobTarget` without requiring a runner ID. It reads
the exact historical attempt, one complete page of up to 100 jobs, and the
same attempt again. It refuses missing, changed, malformed, contradictory
or partial data. The target job's entire runner/group tuple must be
zero/empty (unassigned) or coherently present; an unassigned successful or
running job is refused. A completed unassigned job and a completed assigned
job remain distinguishable, including when the enclosing workflow failed.

The resulting state and assignment are observations only. A nonnil
assignment does not prove the caller owns a runner. A nil assignment or
terminal status does not by itself prove that Compute never executed work,
authorize cleanup, or settle a bill. The host must compare actual assignment
against durable operation/lease custody, verify its own absence-of-execution
conditions and atomically reconcile the exact admission. Existing managed
attempt observation continues to require its own exact acknowledged runner.

### runnerapi v0.12.0: optional compatible-job census

Existing `Discover` callers retain their exact-label behavior and require no
migration. For a dedicated, independently verified repository/workflow runner
group, an unattended admission host may additionally call
`VerifySingleCompatible(ctx, rawManagedInput)` with the exact managed input
compiled for the previously selected job. It scans the bounded active
inventory of that workflow without filtering to the selected branch/event,
checks job labels against the actual compiled registration labels (including
the registration-only name), and requires exactly the selected compatible job.
Unknown or non-ASCII/control labels on nonterminal jobs, competing compatible
jobs, unsupported active states, unexpected scope, and partial reads fail
closed. The previous exact discovery API is unchanged.

This optional check is not a GitHub reservation or proof of exclusive runner
group policy. The caller must separately verify the actual approved group and
workflow scope, retain atomic durable admission/lease deduplication, and
reconcile actual assignment and terminal outcomes. Do not enable unattended
admission merely by upgrading the Go module; keep the existing explicit
managed attachment path available. No new credential or webhook is required.
