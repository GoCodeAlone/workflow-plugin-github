# Approved dispatch: a separate provider contract

The released `github.runner_provider.v1` entry retains its exact contract and
`ephemeral_runner_job/input/v1` schema bytes. Its input SHA-256 remains
`82e9c1c2d953c7aa8842201a65ff026502550768921c12c3b12003cf16cd451e`.
Ordinary dispatch and strict attachment continue to select that contract.

Protected auto-dispatch instead requires the independently named catalog entry
`github.runner_provider.approved_dispatch.v1`, contract asset
`contracts/github-runner-approved-dispatch.json`, and schema asset
`schemas/github-runner-approved-dispatch-input.schema.json`. Its input ref is
`schema://providers/workflow-plugin-github/github-runner/operations/approved_dispatch/input/v1`.
It requires both `dispatch_contract=github.runner_dispatch.approved-head.v1` and
`approved_dispatch_head_sha`, `dispatch_then_wait`, and `refs/heads/main`.
It rejects attachment fields and omitted approval. The old schema rejects these
new fields. The runtime driver binds input to the explicit provider ContractID
before sidecar setup, probing, JIT or dispatch, without fallback. The non-executing
`--spec` and module spec-generation methods may validate either input format;
their success does not grant runtime authority.

Both contracts are version-rendered and packaged with their schema assets.
Existing v1 registrations need no schema replacement. The protected pilot needs
an explicit registration/selection of the new contract plus matching provider,
driver and image bytes; selecting an old pin with new input fails closed.
An old driver rejects the new ContractID/fields. A new driver paired with an old
sidecar is unsupported and must remain held, even if a catalog parser succeeds.

Catalog fixtures, schema tests, and owned contract-render hooks prove source
compatibility only. Before activation, independently qualify the real archive's
complete assets and release versions, installed catalog discovery/selection,
exact provider/schema/config and image/driver pins, and trusted Compute admission
binding the complete task/target/input. Read back that installed tuple and prove
incomplete or mixed rollout refuses before JIT. Do not infer installed pin
compatibility or authority from parser round-trips or a version string.

This change grants no lease and adds no dispatch idempotency. A separate one-shot
lease/authority and no-retry-on-uncertainty rule remain required. GitHub's ref can
change between the last read and POST; returned-run verification is subsequent,
not atomic compare-and-dispatch. Rejection after POST is not evidence that no run
exists. Existing path/SHA rejection discards the returned ID; uncertainty after a
known ID retains it. Neither behavior authorizes an automatic retry. Bounded
read-only reconciliation and all live activation remain separate operator gates.
