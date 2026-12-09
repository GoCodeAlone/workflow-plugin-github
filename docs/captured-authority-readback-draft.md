# Captured authority readback (dormant successor)

Only the dedicated signed-pilot runtime exposes POST
/v1/actions/controlled-dispatch/captured-authority after successful capture.
It requires the existing provider bearer channel and exact canonical bounded JSON.
The request binds the independently approved entire intent digest (including its
instance/nonce), repo, workflow/ref, SHA, run/attempt, repo/group IDs, task/worker
identity and expected downstream selector. The stored capture must remain valid.
The response contains only a status and the hash of that request; it is not a
portable proof, token, numeric job eligibility claim or replay authorization.
Readback neither calls GitHub nor writes/binds/consumes state nor registers.

The driver opts in only through two operator process settings:
GITHUB_RUNNER_PROVIDER_PILOT_INTENT_SHA256 and
GITHUB_RUNNER_PROVIDER_PILOT_DOWNSTREAM_NAME. Both absent retains old behavior;
partial settings or missing strict tuple refuse. These settings must be supplied
by the trusted operator/provider environment allowlist, never task input. This
patch does not change Compute's environment forwarding or active configuration.
The existing CA-verified provider HTTPS client is reused, with redirects declined;
HTTP and insecure TLS are refused even for loopback. The provider token remains
on that channel and never enters readback response fields.

Signed captured authority can replace inference from the run's workflow-path ref
suffix only. Conflicting workflow/ref/head/attempt still refuse through existing
checks. The driver still reads exact attempt jobs and requires the selected job
queued and unassigned. The sidecar's later authoritative unique-selector lookup,
durable numeric binding, eligibility recheck and consume-before-JIT are unchanged.
No readback response can itself register a runner or waive those later checks.

Independent review and final qualification remain required. Complementary tests
exercise the real runtime handler after synthetic signed capture and real driver
pre-JIT methods with synthetic transport. They do not start a TLS listener, execute
a runner or make GitHub calls. A single cross-process driver/provider integration
is not claimed. Final corrected tests were stopped before output by the shared
/tmp headroom guard; see receipts. No fresh race pass is claimed.

Live readiness remains separate: independently verified preflight runner custody,
TLS provisioning/ingress, protected operator intent and environment delivery,
exact reviewed workflow caller, and activated dedicated Compute policy. This
candidate does not authorize or perform any of them.
