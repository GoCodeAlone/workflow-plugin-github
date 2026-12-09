# Opt-in strict queued pilot

The existing `ref` field remains unchanged for legacy callers. The new optional
`expected_head_sha` enables a strict path: `ref` must be `refs/heads/main`, and
`expected_head_sha` must be an independently approved lowercase full commit SHA.
A SHA is never substituted for branch authorization. The exact branch API
response must identify that branch, a commit object, and the approved SHA;
selected workflow authorization must match the exact branch and workflow in a
unique restricted runner group. Existing configured repository/group allowlists
still apply. No branch or wildcard fallback is introduced.

The workload input schema additionally requires `attach_to_queued`, positive
`expected_run_attempt`, and explicit run/job IDs. The driver reads preflight and
queued run/job evidence before JIT registration, repeats the run/job validation
following JIT, and starts a child only after validation. It requires the exact
head SHA, main branch, workflow, run ID, attempt, unassigned job and labels.
The optional `include_attempt=true` readback query carries attempt evidence;
legacy readback and list response shapes remain unchanged.

For the read-only CLI, retain `--ref <approved-sha>` and add
`--authorization-ref refs/heads/main`. Unset retains the old CLI contract.
A strict caller against an older server fails closed on unknown inputs or missing
attempt evidence. This requires deploying a qualified compatible sidecar and
client; this source change performs no deployment or credential operation.

These reads are not atomic GitHub reservations. A branch, attempt, or job can
change after a read. The repeated checks reduce the window; they do not freeze
GitHub state or replace GitHub's protected workflow/group enforcement. A JIT
created before subsequent drift is still governed by the existing ownership
journal/cleanup contract. No change to that recovery mechanism is included.

Synthetic tests do not prove live eligibility, actor custody, TLS provisioning,
installed runner adoption, or the selected staging product's schema acceptance.
The provider contract input digest changes and must be reviewed before adoption.

## R2 exact identity and attempt custody

Strict inputs additionally require positive `expected_runner_group_id` and
`expected_repository_id`. The sidecar reads that exact group's policy and its
selected repository list: the group must have selected visibility, explicitly
forbid public repositories, and contain exactly the approved workflow/ref and
exactly the approved private repository ID/name. A recreated same-name group,
extra selected workflow/repository, missing booleans, pagination or ambiguous
selection fails closed. The CLI requires the corresponding two ID flags.

Strict attachment requests attempt-scoped upstream jobs via
`GET /repos/{owner}/{repo}/actions/runs/{run_id}/attempts/{attempt_number}/jobs`.
The bounded response must be complete, unique, and carry exact run membership;
missing run IDs are not synthesized. Legacy run-level listing is unchanged.

The strict run path now requires the explicit canonical
`.github/workflows/<workflow>@refs/heads/main` plus exact `head_branch`, SHA and
attempt. A bare path or short `@main` is refused. IMPORTANT: GitHub's public
workflow-run documentation does not promise a canonical ref suffix for every
run response. Therefore this stricter check is fail-closed local policy, NOT
proof that the live pilot will satisfy it. Do not substitute a synthetic test
response for live compatibility. A supported authenticated binding of canonical
ref to the exact run must be reviewed before claiming launch readiness.

## Input propagation and remaining downgrade boundary

At deployed Compute cb4745095bb609faf1af067271c99244198b04f9,
`internal/executor/provider.go:238-259` copies the provider workload's raw JSON
Input into the runtime envelope. The runner job decodes it using
DisallowUnknownFields and validates the embedded input schema. R2 also fixes
the module argument adapter to retain strict identity and run/job/attempt fields.
Tests reject every partially omitted strict tuple.

An input with ALL strict fields removed intentionally remains a legacy input.
No optional backwards-compatible field can identify that input as the pilot.
Consequently a trusted Compute submission/admission policy must require the
complete approved tuple for this pilot and pin the updated input schema digest.
No such live policy is created or claimed here. This is a publication/adoption
HOLD until the parent chooses and reviews that binding; caller convenience alone
is not authorization. Existing schemas/routes/configuration in Compute are not
modified by this patch.

Reference contracts (read-only documentation, no authenticated API execution):
- https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run-attempt
- https://docs.github.com/en/rest/actions/self-hosted-runner-groups
- https://docs.github.com/en/rest/actions/workflow-runs#get-a-workflow-run
