FROM mcr.microsoft.com/dotnet/runtime-deps:8.0-jammy

ARG TARGETARCH
ARG ACTIONS_RUNNER_VERSION=2.338.2
ARG RUNNER_JOB_BINARY=dist/github-actions-runner-job-linux-${TARGETARCH}

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates curl git tar gzip bash \
  && rm -rf /var/lib/apt/lists/*

# Official Go release archives: https://go.dev/dl/?mode=json
RUN set -eux; \
  case "$TARGETARCH" in \
    amd64) go_sha256="7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840" ;; \
    arm64) go_sha256="3392582988a273a87ab5043ee1b2c9c17a2c3c00580bf9326c47a2e0aaaeac92" ;; \
    *) echo "unsupported Go SDK arch: $TARGETARCH" >&2; exit 1 ;; \
  esac; \
  test ! -e /usr/local/go; \
  curl --fail --show-error --location --retry 5 --retry-all-errors --retry-delay 2 --connect-timeout 15 \
    "https://go.dev/dl/go1.27.4.linux-${TARGETARCH}.tar.gz" -o /tmp/go-sdk.tar.gz; \
  echo "${go_sha256}  /tmp/go-sdk.tar.gz" | sha256sum -c -; \
  tar -xzf /tmp/go-sdk.tar.gz -C /usr/local; \
  rm /tmp/go-sdk.tar.gz

RUN set -eux; \
  runner_arch="${TARGETARCH}"; \
  if [ "$runner_arch" = "amd64" ]; then runner_arch="x64"; fi; \
  case "$runner_arch" in \
    x64) runner_sha256="baebf204307bac6193480852732f0aba2ae97b6c5597c244f4d5558390147c40" ;; \
    arm64) runner_sha256="670adb2f268fe21dcbb58b3db0e0aa9d5b3bddfe2c651481336e561ff86de945" ;; \
    *) echo "unsupported actions runner arch: $runner_arch" >&2; exit 1 ;; \
  esac; \
  mkdir -p /opt/actions-runner; \
  curl --fail --show-error --location --retry 5 --retry-all-errors --retry-delay 2 --connect-timeout 15 \
    "https://github.com/actions/runner/releases/download/v${ACTIONS_RUNNER_VERSION}/actions-runner-linux-${runner_arch}-${ACTIONS_RUNNER_VERSION}.tar.gz" \
    -o /opt/actions-runner/actions-runner.tar.gz; \
  echo "${runner_sha256}  /opt/actions-runner/actions-runner.tar.gz" | sha256sum -c -; \
  tar -tzf /opt/actions-runner/actions-runner.tar.gz ./config.sh ./run.sh >/dev/null; \
  chmod 0644 /opt/actions-runner/actions-runner.tar.gz; \
  useradd -m -s /bin/bash runner; \
  mkdir -p /workspace; \
  chown runner:runner /workspace

COPY --chmod=0755 ${RUNNER_JOB_BINARY} /usr/local/bin/github-actions-runner-job
COPY --chmod=0755 cmd/github-actions-runner-job/entrypoint.sh /usr/local/bin/github-actions-runner-job-entrypoint

ENV PATH="/usr/local/go/bin:${PATH}"

USER runner
WORKDIR /workspace
# The entrypoint replaces these sentinels with a fresh private task home and
# executable temp directory. Explicit operator paths must stay in the mount.
ENV HOME=/workspace TMPDIR=/workspace TMP=/workspace TEMP=/workspace
ENV GITHUB_ACTIONS_RUNNER_ARCHIVE=/opt/actions-runner/actions-runner.tar.gz
ENV GITHUB_ACTIONS_RUNNER_DIR=/workspace/.github-actions-runner
ENTRYPOINT ["/usr/local/bin/github-actions-runner-job-entrypoint"]
