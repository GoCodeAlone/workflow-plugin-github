# Dormant downstream selector successor

The canonical operator receipt now optionally includes downstream_name. Only the
OIDC capture selector path accepts JobID=0, and requires a nonempty exact name,
run/attempt=1 and all existing immutable workflow/source/task fields. Fixed-ID
Accept and ordinary gates retain positive JobID requirements. The selector must
be approved from the exact reviewed workflow as a unique downstream job name;
no workflow parser, live configuration or caller-supplied selector is added.

The original file digest covers the selector. Signed capture validates the
independent preflight only; the downstream ID is genuinely absent. Before JIT,
the new dormant installer uses trusted attempt readback and requires exactly one
matching name, positive unique ID, correct run/head/branch, queued/unassigned
state, exact task labels, and an ID distinct from the preflight. Existing API
reader refuses pagination/incomplete counts. The resolved receipt and original
intent are durably bound by exclusive create + file/directory sync. Conflict,
partial marker or replay refuses; no automatic deletion/rebinding. Existing
real pre-JIT run/job checks then execute, followed by one-job consumption. Thus
late membership changes still encounter existing checks before registration.
These are sequential checks, not an atomic GitHub scheduling transaction.

Tests exercise actual JIT handlers with synthetic signed capture at JobID=0,
missing downstream, later ID appearance, ambiguity, wrong name, preflight-job
confusion, assignment, retry and replay after module reopen. No API calls or
registration occur outside the fake client. Failure burns may require explicit
operator resolution; they never trigger redispatch or implicit retry.

Run ID remains independently prebound by the parent-controlled dispatch response.
Use the reviewed API version/return-details contract. Unknown/204/missing run ID
leaves admission unbound: never infer from token/caller or retry dispatch. If the
preflight starts first, it may make bounded delivery attempts after the trusted
operator persists the intent; that delivery loop is not implemented here. A zero
run ID test refuses. No alternative run-discovery inference is added.

Default-off/package-local only; no endpoint/CLI/workflow/runtime activation.
Remaining: independent review, trusted runner/intent provisioning and ingress,
parent dispatch receipt custody, real GitHub sequencing and full CLI/package
qualification. Previous snapshots and the historical fixed-ID path remain frozen.
