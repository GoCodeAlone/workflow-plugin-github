# Approved dispatch input: coordinated repin required

The optional `github.runner_dispatch.approved-head.v1` tuple introduces input
schema `ephemeral_runner_job/input/v2`. This is a coordinated compatibility
change under `github.runner_provider.v1`, not an in-place interpretation of an
old schema digest. Ordinary and strict-attachment bodies remain valid, but that
does not make old installed pins equivalent to this new contract/catalog.

The old input schema has SHA-256
`82e9c1c2d953c7aa8842201a65ff026502550768921c12c3b12003cf16cd451e`.
The new input schema has SHA-256
`1e361fb2cfebf8dab7a06accdf5e7c20da22e3feb7fba225da2d90ed637d1e6e`.
The old tuple remains retained byte-for-byte in migration test fixtures.
`TestApprovedDispatchCatalogCoordinatedRepin` checks both catalog round trips
and refuses any mixture of old/new catalog, contract or schema before runtime.

Activation must remain held until trusted admission is independently shown to
bind the complete task, target and input to the approved provider version,
contract/catalog and image/driver bytes. Read back the installed tuple, prove
old pins are still distinguishable, and verify mismatched or incomplete pins
refuse before JIT/dispatch. Source catalog tests do not establish those deployed
admission properties. Do not fall back to an older tuple or omit approval fields
to make a protected request run. Old driver and sidecar HTTP decoders reject the
new fields; the version string itself is negotiation, not authentication.

The tuple does not add dispatch idempotency or an immutable GitHub transaction.
A separate one-shot lease/authority and no-retry-on-uncertainty rule are required.
The ref can change between the last read and POST; exact returned-run validation
can detect that only after dispatch. No live readiness is implied by this source.
