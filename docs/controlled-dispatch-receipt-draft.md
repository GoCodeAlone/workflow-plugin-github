# Dormant controlled-dispatch receipt draft

This adds a Go-only constructor for an operator-owned, dedicated single-job
sidecar. No CLI, HTTP receipt upload, file loader, environment variable, signing
key, token store, or production authority implementation is added. Ordinary
constructors remain legacy; they must not be used for the strict pilot.

The constructor requires exact canonical receipt bytes, an independently delivered
SHA-256, and a trusted ControlledDispatchAuthority. The hash binds custody bytes;
it is not a signature or proof of GitHub provenance. The authority MUST verify the
controlled dispatch's request/returned run identity and independent canonical
branch evidence, then atomically claim the receipt once across processes and
restarts. Missing/unproven/uncertain/replayed evidence must refuse. No authority
that merely checks a receipt boolean, branch spelling or task input is adequate.
The supplied tests use an explicitly synthetic authority, not real evidence.

Before JIT, the real sidecar handler compares authoritative run repository/head
repository IDs, workflow/event/actors, SHA/branch/run/attempt and exact attempt-job
membership, head, queued/unassigned state and task-derived labels. Canonical ref
and strict singleton group/repository checks remain enforced by the existing
preflight. Receipt consumption precedes the existing preflight/JIT path; any
subsequent failure requires operator resolution, not an automatic retry. Local
consumption also closes uncertain-authority retries within that sidecar instance.
Alternate registration-token, dispatch and embedded-execution operations are
unavailable on this constructor; existing owned JIT cleanup/ACK remains intact.

The existing opt-in run readback now retains documented identity fields. A short
or absent ref suffix is never branch proof: workflow path is only path identity,
and the separate authority must establish branch binding. Empty paths and tag
suffixes refuse. No live GitHub canonical-ref acceptance was observed here.

The R2 driver still requires its canonical path suffix. This draft deliberately
does not weaken that check or claim an end-to-end usable pilot. Next wiring needs
an independently reviewed operator authority/custody implementation and a narrow
sidecar-to-driver verified-receipt readback design before replacing that driver
check. The parent-controlled Compute admission policy must bind the same receipt
and task tuple. Exact installed driver/sidecar pins remain required; a health
response is not a capability handshake.

Official evidence: GitHub REST workflow dispatch returns workflow_run_id; run
readback exposes repository/head_repository, workflow_id, event, actors and
run_attempt. The attempt jobs endpoint binds job membership. Neither a bare run
path nor head_branch alone proves branch-vs-tag. Workflow github.ref context is
canonical but availability before registration remains an activation question.
https://docs.github.com/en/rest/actions/workflows#create-a-workflow-dispatch-event
https://docs.github.com/en/rest/actions/workflow-runs#get-a-workflow-run
https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run-attempt
https://docs.github.com/en/actions/reference/workflows-and-actions/contexts
