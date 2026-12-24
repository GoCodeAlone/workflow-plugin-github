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
