#!/usr/bin/env bash
# CI-only image qualification. No registration, publication, or runtime network.
set -euo pipefail
case "$(uname -sm)" in
  "Linux x86_64") arch=amd64 ;;
  "Linux aarch64") arch=arm64 ;;
  *) echo "unsupported qualification host" >&2; exit 1 ;;
esac
[[ "$#" -le 1 && "${1-$arch}" == "$arch" ]] || { echo "requested architecture does not match native host" >&2; exit 1; }
platform="linux/$arch"
readonly arch platform
[[ -z "${DOCKER_HOST:-}" && -z "${DOCKER_CONTEXT:-}" ]] || { echo "Local hosted Docker required" >&2; exit 1; }
for tool in git go docker timeout python3 sha256sum tar; do command -v "$tool" >/dev/null; done
: "${RUNNER_TEMP:?RUNNER_TEMP required}"
runtime_uid=$(id -u)
runtime_gid=$(id -g)
[[ "$runtime_uid" =~ ^[1-9][0-9]*$ && "$runtime_gid" =~ ^[0-9]+$ ]] || { echo "non-root native qualification user required" >&2; exit 1; }
owned=$(mktemp -d "$RUNNER_TEMP/runner-image-ci.XXXXXXXX")
owned=$(cd -- "$owned" && pwd -P)
nonce=$(basename "$owned")
image="workflow-github-runner-ci:$nonce"
label="workflow.github.image-ci=$nonce"
deadline=$((SECONDS + 1200))
cleanup_deadline=$((deadline + 180))
cleaning=0
docker_started=0
build_complete=0
create_pending=0

bounded() {
  local limit=$1 remaining
  shift
  if ((cleaning)); then remaining=$((cleanup_deadline - SECONDS - 5))
  else remaining=$((deadline - SECONDS - 5)); fi
  ((remaining > 0)) || { echo "qualification deadline exhausted" >&2; return 124; }
  ((limit <= remaining)) || limit=$remaining
  timeout --signal=TERM --kill-after=5s "$limit" "$@"
}

# Actual Go dependency downloads create read-only module directories. Restore
# only the invocation-owned bind directories after all containers are gone.
restore_workspace_permissions() {
  local workspace
  for workspace in "$owned/spec-workspace" "$owned/go-workspace"; do
    [[ -e "$workspace" ]] || continue
    [[ -d "$workspace" && ! -L "$workspace" && -O "$workspace" ]] || return 1
    find "$workspace" -xdev -type d -uid "$runtime_uid" -exec chmod u+rwx {} + || return 1
  done
}

cleanup() {
  local status=$? failed=0 ids id owner remaining
  trap - EXIT
  trap '' INT TERM
  set +e
  cleaning=1
  if ((docker_started)); then
    if ! ids=$(bounded 15 docker container ls --all --no-trunc --filter "label=$label" --format '{{.ID}}'); then failed=1
    else
      for id in $ids; do
        [[ "$id" =~ ^[0-9a-f]{64}$ ]] || { failed=1; continue; }
        owner=$(bounded 15 docker container inspect --format '{{ index .Config.Labels "workflow.github.image-ci" }}' "$id")
        [[ $? == 0 && "$owner" == "$nonce" ]] || { failed=1; continue; }
        bounded 15 docker container rm --force "$id" >/dev/null || failed=1
      done
    fi
    remaining=$(bounded 15 docker container ls --all --no-trunc --filter "label=$label" --format '{{.ID}}')
    [[ $? == 0 && -z "$remaining" ]] || failed=1
    if ! ids=$(bounded 15 docker image ls --all --no-trunc --filter "reference=$image" --format '{{.ID}}'); then failed=1
    elif [[ -n "$ids" ]]; then
      owner=$(bounded 15 docker image inspect --format '{{ index .Config.Labels "workflow.github.image-ci" }}' "$image")
      if [[ $? == 0 && "$owner" == "$nonce" ]]; then
        bounded 15 docker image rm "$image" >/dev/null || failed=1
      else failed=1; fi
    fi
    remaining=$(bounded 15 docker image ls --all --no-trunc --filter "label=$label" --format '{{.ID}}')
    [[ $? == 0 && -z "$remaining" ]] || failed=1
    if ((!build_complete)); then
      echo "Docker build completion unverified; daemon/cache state is not proven clean" >&2
      failed=1
    fi
    if ((create_pending)); then
      echo "Docker create completion unverified; an empty listing does not prove the request finished" >&2
      failed=1
    fi
  fi
  if ((failed)); then
    echo "owned cleanup uncertain; retained $owned and label $label" >&2
    ((status != 0)) || status=1
  else
    if restore_workspace_permissions && rm -rf -- "$owned" && [[ ! -e "$owned" ]]; then
      echo "owned containers, tagged image and temporary files removed; builder cache/base layers are not pruned"
    else
      echo "owned file cleanup failed: $owned" >&2
      ((status != 0)) || status=1
    fi
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$owned/docker-config" "$owned/context/dist" "$owned/context/cmd/github-actions-runner-job" "$owned/build-source"
export DOCKER_CONFIG="$owned/docker-config"
# Existing CI already populated the module cache; this step cannot fetch modules
# or consult the existing credential-bearing global Git rewrite.
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_COUNT=0
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOFLAGS=
export CGO_ENABLED=0 GOMAXPROCS=2 GOMEMLIMIT=768MiB
unset GH_TOKEN GITHUB_TOKEN RELEASES_TOKEN
daemon_platform=$(bounded 15 docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
[[ "$daemon_platform" == "$platform" ]] || { echo "local Docker daemon does not match native platform" >&2; exit 1; }
printf 'native_platform=%s daemon_platform=%s\n' "$platform" "$daemon_platform"
git diff --quiet
git diff --cached --quiet
source_commit=$(git rev-parse HEAD)
source_tree=$(git rev-parse 'HEAD^{tree}')
# Compile only tracked HEAD bytes, never untracked/ignored files from prior tests.
bounded 15 git archive --format=tar --output="$owned/source.tar" "$source_commit"
bounded 15 tar -xf "$owned/source.tar" -C "$owned/build-source"
dockerfile="$owned/build-source/cmd/github-actions-runner-job/Dockerfile"
[[ "$(sha256sum "$dockerfile" | cut -d' ' -f1)" == 9875792a73bb0b742c40f38f2cd67c2ea0f3c0858cb661d08590e43ac58c6a38 ]]
compiler=$(bounded 10 go env GOVERSION)
# Match setup-go's preferred toolchain; the go directive remains the consumer minimum.
expected_compiler=$(awk '
  $1 == "go" { minimum = "go" $2 }
  $1 == "toolchain" && $2 != "default" { preferred = $2 }
  END { print (preferred != "" ? preferred : minimum) }
' "$owned/build-source/go.mod")
[[ "$compiler" == "$expected_compiler" ]]
printf 'source_commit=%s source_tree=%s compiler=%s\n' "$source_commit" "$source_tree" "$compiler"
(
  cd "$owned/build-source"
  GOOS=linux GOARCH="$arch" bounded 300 go build -mod=readonly -p=2 -buildvcs=false \
    -o "$owned/context/dist/github-actions-runner-job-linux-$arch" ./cmd/github-actions-runner-job
)
binary_sha=$(sha256sum "$owned/context/dist/github-actions-runner-job-linux-$arch" | cut -d' ' -f1)
printf 'runner_job_sha256=%s\n' "$binary_sha"
cp "$dockerfile" "$owned/context/Dockerfile"
cp "$owned/build-source/cmd/github-actions-runner-job/entrypoint.sh" "$owned/context/cmd/github-actions-runner-job/entrypoint.sh"
# This closed context contains exactly three files: no .git, home, cache or token.
[[ $(find "$owned/context" -type f | wc -l) -eq 3 ]]
docker_started=1
bounded 600 docker build --platform "$platform" --pull --iidfile "$owned/image.id" \
  --label "$label" --label "org.opencontainers.image.revision=$source_commit" \
  --label "workflow.github.source-tree=$source_tree" --tag "$image" "$owned/context"
build_complete=1
image_id=$(cat "$owned/image.id")
[[ "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]]
[[ "$(bounded 15 docker image inspect --format '{{.Os}}/{{.Architecture}} {{.Config.User}}' "$image_id")" == "$platform runner" ]]
printf 'local_image_id=%s\n' "$image_id"
bounded 15 docker image inspect --format 'rootfs_layers={{json .RootFS.Layers}}' "$image_id"
# Use the real Compute sandbox shape: no shared home/cache mounts, a
# private workspace bound to the invoking UID/GID and a noexec /tmp.
spec_workspace="$owned/spec-workspace"
go_workspace="$owned/go-workspace"
mkdir -m 0700 "$spec_workspace" "$go_workspace"
common=(--label "$label" --network none --read-only --cap-drop ALL
  --security-opt no-new-privileges --cpus 2 --memory 3g --memory-swap 3g --pids-limit 128
  --user "$runtime_uid:$runtime_gid" --tmpfs "/tmp:rw,noexec,nosuid,nodev,size=64m")
check_runtime() {
  local cid=$1 workspace=$2 mounts tmpfs
  [[ "$cid" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$(bounded 15 docker container inspect --format '{{.HostConfig.ReadonlyRootfs}} {{.HostConfig.NetworkMode}} {{.HostConfig.Privileged}}' "$cid")" == "true none false" ]] || return 1
  [[ "$(bounded 15 docker container inspect --format '{{.Config.User}}' "$cid")" == "$runtime_uid:$runtime_gid" ]] || return 1
  mounts=$(bounded 15 docker container inspect --format '{{json .Mounts}}' "$cid") || return 1
  tmpfs=$(bounded 15 docker container inspect --format '{{json .HostConfig.Tmpfs}}' "$cid") || return 1
  MOUNTS="$mounts" TMPFS="$tmpfs" python3 - "$workspace" <<'PY' || return 1
import json,os,sys
mounts=json.loads(os.environ["MOUNTS"])
binds=[m for m in mounts if m.get("Type")=="bind"]
if len(binds)!=1 or binds[0].get("Source")!=sys.argv[1] or binds[0].get("Destination")!="/workspace" or binds[0].get("RW") is not True:
    raise SystemExit("unexpected workspace bind")
if any(m.get("Type")!="bind" and (m.get("Type")!="tmpfs" or m.get("Destination")!="/tmp") for m in mounts):
    raise SystemExit("unexpected additional mount")
tmpfs=json.loads(os.environ["TMPFS"])
if set(tmpfs)!={"/tmp"} or sorted(tmpfs["/tmp"].split(","))!=sorted(["rw","noexec","nosuid","nodev","size=64m"]):
    raise SystemExit("unexpected tmpfs policy")
PY
}
check_workspace() {
  local workspace=$1 size
  python3 - "$workspace" "$runtime_uid" "$runtime_gid" <<'PY' || return 1
from pathlib import Path
import stat,sys
workspace=Path(sys.argv[1])
uid,gid=map(int,sys.argv[2:])
homes=list(workspace.glob(".runner-home.*"))
if len(homes)!=1:
    raise SystemExit("expected exactly one fresh private home")
for path in (workspace,homes[0],homes[0]/"tmp"):
    info=path.lstat()
    if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode)!=0o700 or (info.st_uid,info.st_gid)!=(uid,gid):
        raise SystemExit("invalid owned private workspace directory")
# The signed runner archive includes a ./ directory with mode 0755; the
# enclosing workspace, not the archive directory, is the private boundary.
runner=(workspace/".github-actions-runner").lstat()
if not stat.S_ISDIR(runner.st_mode) or (runner.st_uid,runner.st_gid)!=(uid,gid):
    raise SystemExit("invalid owned runner directory")
print("fresh private task home, executable temp and runner directory verified")
PY
  # The previous tmpfs provided a 2 GiB scratch budget. Keep that limit as
  # an explicit receipt check for these bounded, synthetic bind fixtures.
  size=$(du -sk "$workspace" | awk '{print $1}') || return 1
  [[ "$size" =~ ^[0-9]+$ && "$size" -le 2097152 ]]
}
check_finished() {
  [[ "$(bounded 15 docker container inspect --format '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$1")" == "exited 0 false" ]]
}
cat >"$owned/spec-input.json" <<'SPEC'
{"mode":"dispatch_then_wait","environment":"ci","os":"linux","worker_id":"worker1","task_id":"task1","organization":"example","repository":"example/fixture","workflow":"never-dispatched.yml","ref":"0000000000000000000000000000000000000000","runner_group":"ci-fixture","require_preflight":true}
SPEC
# Real packaged entrypoint extracts its archive and invokes --spec; this path
# returns deterministic metadata before any provider or GitHub request.
create_pending=1
spec_id=$(bounded 30 docker create -i --name "$nonce-spec" "${common[@]}" --mount "type=bind,src=$spec_workspace,dst=/workspace" "$image_id" --spec)
check_runtime "$spec_id" "$spec_workspace"
create_pending=0
bounded 120 docker start --attach --interactive "$spec_id" <"$owned/spec-input.json" >"$owned/spec-output.json"
check_finished "$spec_id"
check_workspace "$spec_workspace"
python3 - "$owned/spec-output.json" <<'PY'
import json,sys
with open(sys.argv[1]) as stream:
    result=json.load(stream)
name="wfc-ci-ghp-linux-worker1-task1"
expected={"runner_name":name,"runner_group":"ci-fixture",
          "labels":["self-hosted","linux",name,"wfc-ghp-ci","wfc-ghp-ephemeral"]}
if result != expected:
    raise SystemExit("packaged spec did not match the synthetic request")
print("packaged entrypoint --spec passed; no runner registered")
PY
# Offline real module download fixture: no network, no host Go cache.
python3 - "$go_workspace" <<'PY'
from pathlib import Path
import zipfile,sys
module="example.invalid/image-dep"
version="v1.0.0"
proxy=Path(sys.argv[1])/"proxy"/module/"@v"
proxy.mkdir(parents=True)
mod=f"module {module}\n\ngo 1.26.0\n"
(proxy/(version+".mod")).write_text(mod)
(proxy/(version+".info")).write_text('{"Version":"v1.0.0","Time":"2026-01-01T00:00:00Z"}')
with zipfile.ZipFile(proxy/(version+".zip"),"w") as archive:
    archive.writestr(f"{module}@{version}/go.mod",mod)
    archive.writestr(f"{module}@{version}/dep.go","package dep\nfunc Value() int { return 6 }\n")
PY
cat >"$owned/probe.sh" <<'PROBE'
set -euo pipefail
test "$(id -u)" -ne 0
case "$2:$(uname -sm)" in
  "linux/amd64:Linux x86_64"|"linux/arm64:Linux aarch64") ;;
  *) echo "image kernel does not match native platform" >&2; exit 1 ;;
esac
test "$(go version)" = "go version go1.27.4 $2"
printf 'image_platform=%s sdk=%s\n' "$2" "$(go version)"
test "$(sha256sum /usr/local/bin/github-actions-runner-job | cut -d' ' -f1)" = "$1"
if (: >/ci-readonly-check) 2>/dev/null; then echo "root write unexpectedly succeeded" >&2; exit 1; fi
# Reuse the shipped entrypoint setup for the separate native Go process;
# sourcing it does not invoke the runner or create a JIT registration.
source /usr/local/bin/github-actions-runner-job-entrypoint
prepare_runner_runtime /workspace
[[ "$HOME" == /workspace/.runner-home.* && "$TMPDIR" == "$HOME/tmp" && "$TMP" == "$TMPDIR" && "$TEMP" == "$TMPDIR" ]]
[[ -z "${GOCACHE+x}${GOMODCACHE+x}${GOPATH+x}${GOTMPDIR+x}" ]]
export GOENV=off GOAUTH=off GOWORK=off GOTOOLCHAIN=local GOPROXY=file:///workspace/proxy GOSUMDB=off CGO_ENABLED=0 GOFLAGS=
export GOMAXPROCS=1 GOMEMLIMIT=256MiB
[[ "$(go env GOCACHE)" == "$HOME/.cache/go-build" && "$(go env GOMODCACHE)" == "$HOME/go/pkg/mod" && "$(go env GOPATH)" == "$HOME/go" && -z "$(go env GOTMPDIR)" ]]
mkdir -p /workspace/probe
cd /workspace/probe
printf 'module example.invalid/imageprobe\n\ngo 1.26.0\n\nrequire example.invalid/image-dep v1.0.0\n' >go.mod
printf 'package imageprobe\nimport dep "example.invalid/image-dep"\nfunc Sum() int { return dep.Value() }\n' >sum.go
printf 'package imageprobe\nimport "testing"\nfunc TestSum(t *testing.T) { if Sum()!=6 { t.Fatal("sum mismatch") } }\n' >sum_test.go
go test -p=1 -count=1 -mod=mod ./...
test -f "$(go env GOMODCACHE)/example.invalid/image-dep@v1.0.0/dep.go"
printf 'package imageprobe\nfunc Sum() int { return missingValue }\n' >sum.go
if go build -p=1 ./... >/tmp/ordinary-build-failure.log 2>&1; then
  echo "ordinary invalid build unexpectedly succeeded" >&2; exit 1
fi
grep -q 'undefined: missingValue' /tmp/ordinary-build-failure.log
printf 'image Go version, source binary, non-root/read-only and success/failure probes passed; uid=%s\n' "$(id -u)"
PROBE
create_pending=1
probe_id=$(bounded 30 docker create -i --name "$nonce-go" "${common[@]}" --mount "type=bind,src=$go_workspace,dst=/workspace" \
  --entrypoint /bin/bash "$image_id" -s -- "$binary_sha" "$platform")
check_runtime "$probe_id" "$go_workspace"
create_pending=0
bounded 180 docker start --attach --interactive "$probe_id" <"$owned/probe.sh"
check_finished "$probe_id"
check_workspace "$go_workspace"
echo "image qualification body passed; owned cleanup must still succeed"
