# Exclusive trust for the opt-in signed pilot

When the existing captured-authority pilot operator settings select pilot mode,
the provider HTTP client requires HTTPS and the existing public CA bundle in
COMPUTE_GITHUB_RUNNER_PROVIDER_CA_CERT_B64. It additionally requires the independent
operator pin COMPUTE_GITHUB_RUNNER_PROVIDER_PILOT_CA_SHA256, exactly sha256:<lowercase
hex of the decoded PEM bundle bytes>. These are trusted operator process inputs,
not workload task JSON. Deployment/environment forwarding is not wired here.

The decoded bundle is capped at 64 KiB and parsed strictly as CA certificates.
Missing/mismatched pins, missing/malformed/non-CA material and non-HTTPS URLs fail
before constructing a usable client. Only these certificates enter a fresh trust
pool. The pilot transport does not load system roots, inherit a proxy, share or
modify DefaultTransport, disable verification, or follow redirects. Hostname
verification is performed by Go TLS against the requested URL. No trust is installed.
Both existing pilot settings absent preserves the legacy client behavior, including
its existing supplied-CA-plus-system-roots behavior. The new CA pin alone is ignored
when pilot mode is off.

The synthetic tests use actual HTTP client/TLS over net.Pipe, not TCP listeners,
DNS, a proxy or external endpoints. Accepted pinned root, unrelated root refusal,
wrong hostname refusal, missing/malformed CA, wrong pin, HTTP and redirect refusal,
legacy unset behavior and insecure-readback refusal are covered. Synthetic keys
exist only in test memory. Normal and race each pass 50 events (49 tests/subtests
plus package) with the prior tagged provider/driver composition included, no overlay.

No AM5 route, WSL namespace, real ephemeral CA custody or live runner eligibility
is established. Parent must provision the independently approved public CA/pin and
verify the actual namespace route separately; this patch grants no activation.
