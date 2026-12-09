# Default-off dedicated provider runtime draft

The existing github-runner-provider service entry point selects the ordinary
constructor unchanged when both new variables are absent. Explicit opt-in:

```
GITHUB_RUNNER_PROVIDER_PILOT_OIDC_MODE=controlled-single-job
GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256=sha256:<independently-approved-file-hash>
```

Partial/unknown settings refuse before listening. Pilot mode additionally requires
configured TLS certificate/key even on loopback. Existing provider/GitHub token
custody and private state settings are unchanged; this creates no credentials.
Use a fresh dedicated state directory, never a retained sidecar's directory.
The only runtime GitHub API reader is fixed to api.github.com.

The operator provisions canonical `pilot-oidc-intent.json` mode0400 under the
existing state root; its entire bytes must match the independently supplied hash.
The intent refers to the existing separately digest-bound controlled-dispatch.json,
with exact repo/workflow/main/SHA/run/attempt, downstream selector and independently
approved preflight job/check-run/runner/group identities. All configured org/repo/
runner-group allowlists must be singleton and match. No sample real values or new
runner entitlement are supplied. No real workflow is changed.

POST /v1/actions/controlled-dispatch/oidc uses the GitHub OIDC assertion as Bearer
(no provider bearer is given to the preflight). It performs fixed JWKS acquisition,
Capture, then installs the existing scoped selector handler. Responses are generic,
never echo a token. Capture success returns only captured-not-registered and the
intent digest. Before capture every other path is denied; after capture the existing
scoped provider bearer channel serves driver operations. Global legacy routes are
unchanged outside pilot mode. No request logger/token persistence is introduced.

Missing intent alone permits 503 Retry-After:5, at most12 responses within2minutes;
no JWKS/API call or token read occurs while unbound. A caller may retry only that
503 within those bounds, never redispatch, never retry403/409. At most3 bound capture
attempts are accepted per process; accepted capture cannot be replaced. The service
must be started after the parent knows the independent intent digest; file
materialization may finish later. Unknown/204 dispatch response leaves no valid
bound intent. A restart cannot erase durable OIDC/receipt tombstones.

No trusted private preflight runner identity or reachable CA-verified route from
that runner to this dedicated sidecar has been established in this candidate.
Therefore no workflow caller YAML is supplied. The existing loopback/fixed guest
forward is not automatically reachable from an independent Actions runner. Parent
must select and verify custody and an authorized ingress topology; this patch does
not expose a port or modify Compute routes. If Compute fronts ingress later, its
handler must relay transient assertion bytes only to this pinned dedicated TLS
service and cannot create intent or treat caller tuple fields as operator authority.

The driver's existing strict canonical path check is unchanged. Runtime capture
is runnable through the provider entry point after qualification, but end-to-end
pilot acceptance still needs reviewed captured-proof readback/driver integration.

Qualification uses synthetic in-process transports/handlers and the actual CLI
entrypoint's pre-listener refusal path. Go1.27.4 with the original module pins
and offline module cache compiled both internal and provider CLI packages without
an overlay and passed the focused normal tests. The earlier /tmp linker-space
failure is retained in the handoff; the successful check used an owned workspace
build-temp directory. Focused internal handler race tests also passed with the explicit legacy
integration_test.go overlay. The no-overlay combined race attempt was stopped
by the owned 100 MiB /tmp headroom guard before test results, not passed.
Detailed normal/race scope and exits are in the handoff receipt. No actual TLS listener, upstream request, or workflow caller was run.

The combined candidate includes the signed-path-only in_progress parent-run fix.
Terminal parent state and nonqueued/assigned downstream jobs refuse before the
exclusive selector binding; ordinary legacy run-state behavior is unchanged.
Remote state may change between reads; a later refusal can conservatively burn
an already-written binding. No distributed GitHub/local atomicity is claimed.

The selector currently returns the existing provider handler, not the operator
receipt readback mux. That mux expects a resolved numeric job binding while this
intent deliberately captures before the downstream ID exists. A next reviewed
interface must bind a provider-authenticated request to this exact intent/nonce,
return only verified captured authority and authoritative resolved attempt/job
identity, and let the strict driver consume that proof without synthesizing a
canonical workflow path. Merely exposing the old mux or bypassing the driver's
canonical-ref check would not establish that contract, so neither is done here.
