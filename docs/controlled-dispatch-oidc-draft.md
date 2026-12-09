# Dormant OIDC preflight ingress

This is a separate package-local Go ingress and exact API read adapter. No HTTP
route, workflow, CLI, startup or deployed configuration is wired. Earlier gates
remain unchanged. Existing pinned golang-jwt/jwt/v5 v5.3.1 verifies RS256 and
issuer/audience/subject/time; stdlib parses bounded public RSA JWKS parameters.

Fixed issuer is https://token.actions.githubusercontent.com, fixed JWKS URL is
https://token.actions.githubusercontent.com/.well-known/jwks, and dedicated audience
is urn:workflow-compute:staging:controlled-dispatch-preflight:v1. Runtime acquisition
is absent: a future trusted loader must authenticate HTTPS, reject redirects and
supply a fresh bounded keyset from that exact URL. The URL parameter alone does
not authenticate offline JWKS bytes. Unknown kid fails; no token jku/jwk/x5u use.
Synthetic keys are used solely by tests. No raw JWT is persisted or returned.

The operator intent must already exist as the read-only canonical file from the
storage slice. Independent digest, instance, nonce, exact subject, preflight
job/check-run/name/runner/group identities are trusted constructor inputs, never
learned from token claims. Self-hosted claim alone proves no custody: exact API
assigned runner/group must match independently approved trusted preflight custody.
Do not assume the private GitHub-hosted lane is permitted.

JWT checks include exact private repository ID/name, workflow ref and workflow
SHA, commit SHA, canonical branch/ref_type, run/attempt=1, event, actor and
preflight check_run_id. Attempt-scoped API readback independently checks repo and
head-repo IDs, workflow ID, run/head/actors and distinct preflight/Compute jobs.
The preflight check-run URL must match its exact check_run_id; it is never treated
as the queued Compute job ID. Compute must be unassigned with exact task labels.
The adapter refuses pagination rather than accepting incomplete job membership.

The preflight job must be running on the separately trusted runner. The Compute
job must already be present in authoritative attempt readback as queued/waiting.
Whether GitHub exposes that dependent job before preflight completes is an UNRUN
integration condition: missing membership holds, never invent a job ID or remove
the gate. The currently pinned pilot has no such independent preflight job; adding
one changes workflow SHA and needs separate owner review. No workflow edit here.

After verification, exclusive durable intent and issuer/jti-hash tombstones are
written under the owned private root before returning sanitized canonical proof.
Sequential marker writes are conservative burns, not an atomic two-record commit.
Failure/uncertainty holds; markers are never deleted or expired. Local shared-root
only, not distributed or power-loss qualification. Reopen refuses consumed input.
Returned in-memory proof can serve the injected canonical verifier for the exact
receipt only. Restart does not reconstruct proof from unverified local assertions.

The remaining wiring is trusted JWKS acquisition, protected operator intent opening,
trusted preflight runner and TLS delivery, ingress invocation, then passing proof
into existing controlled receipt readback. Raw token must not enter logs, argv,
artifacts or state. Existing CA+bearer driver channel and consumption gate remain.
No real trust approval, registration or release is implied by synthetic success.
