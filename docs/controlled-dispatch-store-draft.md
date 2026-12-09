# Dormant operator receipt storage and readback

This slice adds package-local primitives only; no CLI, startup, schema or deployed
configuration calls them. Frozen R4 semantics and strict driver checks remain.

The dedicated sidecar operator provisions canonical JSON `controlled-dispatch.json`
(mode 0400) in its established private 0700 state root. Its shape is
`{instance,nonce,receipt}`; instance and nonce are independently supplied 64-digit
lowercase hexadecimal values. The independently approved SHA-256 binds the entire
file; the nested receipt retains R4's exact tuple. Hashes and spelling do not prove
provenance. Provisioning must be exclusive, outside the guest, and state must be
retained across restart. This is not protection from the owning operator changing
or deleting state, nor an OS-enforced immutable file owned by a different user.

An injected canonical verifier must independently establish branch provenance;
nil/error/inconclusive refuses. There is no real verifier in this slice. The
operator-file authority does not infer branch identity from queued state, short
path, tag absence, or receipt text. It rechecks proof before consumption/readback.

Consumption uses a separate non-expiring per-receipt marker under the same os.Root,
O_EXCL, file sync, close and directory sync before success/JIT. Existing markers,
including partial or empty ones, refuse. Errors retain the marker and never grant
success. Any storage uncertainty requires an operator hold; do not remove markers
or reset state to retry. Concurrent local calls/instances sharing this owned local
root have one create winner; no distributed/network-filesystem guarantee is made.
The original post-JIT ownership journal and cleanup are unchanged.

The optional returned HTTP handler uses existing provider bearer authentication
and existing module allowlists. POST readback accepts only an exact canonical
instance/nonce/receipt binding and returns that nonsecret binding, file digest and
`canonical-evidence-verified-not-jit`. It is a proof readback, not a JIT success or
permission for another tuple. It does not ingest receipts. It must run on the
existing CA-validated channel, never replace TLS or operator provisioning. The
existing driver does not consume this response; no strict driver check is relaxed.

Synthetic tests use real files, module reopen, parallel exclusive create, injected
write/file-sync/directory-sync errors and actual in-process HTTP handlers with
fake upstream JIT. Reopen is not a process/power-loss test. TLS, real authority,
operator delivery, process crash and deployed compatibility remain unqualified.
A narrow reviewed startup/driver integration and independent canonical evidence
are required before any real pilot; this code cannot activate itself.
