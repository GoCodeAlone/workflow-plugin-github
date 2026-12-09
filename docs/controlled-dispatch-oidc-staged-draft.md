# Two-phase dormant OIDC successor

The fixed runtime acquisition function creates its own HTTPS transport with system
CA/hostname verification, TLS >=1.2, no caller URL/keys/client or proxy override,
5-second dial/TLS/header limits, 10-second whole request, no redirects and 64 KiB
body cap. It fetches only GitHub's fixed official JWKS. It is not called by active
startup. Synthetic RoundTripper tests are not a real TLS/network qualification.

Capture verifies the signed preflight while that job runs and durably records its
exact operator intent, capture time and token expiry (no JWT) after burning existing
intent/JTI tombstones. Only preflight attempt membership is required at capture;
missing downstream membership is not fabricated. Existing Accept retains its
stricter immediate membership behavior. The new install function reopens the
private capture record, rejects expiry or tuple drift, and composes the canonical
proof with the existing real run/attempt/job checks and separate one-job marker
before JIT. Tests reopen modules and demonstrate missing downstream refusal, later
exact membership success, then replay refusal with a recording registration client.

Important unresolved input: the existing immutable operator receipt still includes
an exact downstream numeric JobID. This slice removes early API visibility as a
verification dependency but does not invent an ID before GitHub assigns/exposes it.
If the operator cannot obtain that ID before preflight completion, an independently
reviewed intent schema separating the expected workflow job selector from the later
attempt-job binding is still required. Neither this code nor its tests solve that
acquisition question. The synthetic fixture supplies a known ID explicitly.

Capture validity ends at the original JWT expiry; no renewal or replay exception.
All state must remain exclusively operator-owned, local and preserved. An error
or uncertain write must stop the workflow; no automatic recovery by deleting state.
Module reopen tests are not process/power-loss tests. No distributed guarantee.

No runtime route/CLI/config/workflow is enabled. Remaining gates: review this diff,
trusted preflight runner and operator provisioning/HTTPS delivery, actual GitHub
claim/job sequencing and exact downstream ID availability, driver/readback wiring,
and full package/CLI qualification. Frozen prior candidates remain untouched.
