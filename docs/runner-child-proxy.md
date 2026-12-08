# Operator-owned runner HTTPS proxy

`COMPUTE_GITHUB_RUNNER_HTTPS_PROXY` optionally supplies one credential-free HTTP
CONNECT proxy to the Actions Runner child as lowercase `https_proxy`. It is an
operator process setting, not a provider workload input. Unset preserves the
existing environment filter; an explicitly empty value fails. Only canonical
`http://host:port` (including bracketed IPv6), at most 2048 bytes, is accepted.
Userinfo, paths, queries, fragments, whitespace and invalid ports are refused.
Nonempty inherited standard proxy/bypass settings conflict and fail closed.
Opt-in also requires an absolute, lexically canonical runner directory, so the
checked directory and child working directory have identical spelling.
When opted in, any runner-directory `.env` (including a dangling symlink or an
inspection error) is refused because Runner.Listener can load it after startup.
Use a fresh exclusively owned runner directory; this is not protection against
concurrent modification by another principal.

For the existing Compute dynamic executor named `github-actions-runner`, an
operator can list only this knob in
`WORKFLOW_COMPUTE_DYNAMIC_PROVIDER_GITHUB_ACTIONS_RUNNER_ENV_KEYS` and provide its
value in the agent process environment. Compute's dynamic-provider constructor
reads that operator map and copies it into the invocation; task JSON does not
select this setting. Preserve any separately required operator keys. Do not use
the global env-key list or add task-controlled overrides. These names follow
Compute e6927c2f5910e77a5f95e6927485d2bba9208d66's
`dynamicProviderExtraEnvironment` / `dynamicProviderEnvNamePart` and default
`DynamicProvider` constructor. No Compute configuration is changed here.

Only the runner child launch gains this proxy. Runtime version probes and the
provider-side HTTP client remain unchanged. Provider/GitHub tokens, the original
knob, and bypass variables are not forwarded by the child environment filter.
The proxy and enclosing network isolation must independently enforce approved
HTTPS destinations and block direct traffic; proxy selection grants no network
authority. End-to-end CA/hostname verification must remain enabled.

The inert shell-child tests exercise `runnerDriver.startRunner` and
`startCommand`; they do not qualify Runner.Listener's CONNECT framing, live TLS,
assignment/log/status transport or automatic-update behavior. Those remain
separate acceptance gates for the pinned upstream runner. No registration,
JIT call, credentials, listener or network is needed by these tests.
