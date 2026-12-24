#!/usr/bin/env bash
set -euo pipefail

# Create only owned, nonsymlink directory descendants of the task workspace.
# No host HOME, shared cache or additional writable mount is needed.
owned_workspace_directory() {
  local root="$1" target="$2" path part rest
  [[ "$target" == "$root/"* && "$target" != */ && "$target" != *$'\n'* && "$target" != *$'\r'* ]] || return 1
  path="$root"
  rest="${target#"$root/"}"
  while [[ -n "$rest" ]]; do
    part="${rest%%/*}"
    [[ -n "$part" && "$part" != . && "$part" != .. ]] || return 1
    path="$path/$part"
    [[ ! -L "$path" ]] || return 1
    if [[ ! -e "$path" ]]; then
      mkdir -m 0700 -- "$path" || return 1
    fi
    [[ -d "$path" && ! -L "$path" && -O "$path" && -w "$path" && -x "$path" ]] || return 1
    [[ "$rest" != "$part" ]] || break
    rest="${rest#*/}"
  done
}

prepare_runner_runtime() {
  local workspace="$1" archive runner_dir home temp_dir temp_alias temporary_alias
  if [[ ! -d "$workspace" || -L "$workspace" || ! -O "$workspace" || ! -w "$workspace" || ! -x "$workspace" || "$(cd -- "$workspace" && pwd -P)" != "$workspace" ]]; then
    echo "github-actions-runner-job: task workspace is not an owned writable directory" >&2
    return 1
  fi
  archive="${GITHUB_ACTIONS_RUNNER_ARCHIVE:-/opt/actions-runner/actions-runner.tar.gz}"
  runner_dir="${GITHUB_ACTIONS_RUNNER_DIR:-$workspace/.github-actions-runner}"
  if [ ! -f "$archive" ]; then
    echo "github-actions-runner-job: runner archive not found at $archive" >&2
    return 1
  fi

  # The image sets the mount root as a sentinel, not a reusable home. The
  # directory is fresh on every invocation, including if a caller reuses a root.
  home="${HOME:-$workspace}"
  if [[ "$home" == "$workspace" ]]; then
    home="$(mktemp -d "$workspace/.runner-home.XXXXXXXX")" || return 1
  fi
  temp_dir="${TMPDIR:-$workspace}"
  [[ "$temp_dir" != "$workspace" ]] || temp_dir="$home/tmp"
  temp_alias="${TMP:-$workspace}"
  [[ "$temp_alias" != "$workspace" ]] || temp_alias="$temp_dir"
  temporary_alias="${TEMP:-$workspace}"
  [[ "$temporary_alias" != "$workspace" ]] || temporary_alias="$temp_dir"
  if ! owned_workspace_directory "$workspace" "$home" ||
     ! owned_workspace_directory "$workspace" "$temp_dir" ||
     ! owned_workspace_directory "$workspace" "$temp_alias" ||
     ! owned_workspace_directory "$workspace" "$temporary_alias" ||
     ! owned_workspace_directory "$workspace" "$runner_dir" || [[ -L "$runner_dir/config.sh" ]]; then
    echo "github-actions-runner-job: runtime paths must be owned directories inside the task workspace" >&2
    return 1
  fi
  export HOME="$home" TMPDIR="$temp_dir" TMP="$temp_alias" TEMP="$temporary_alias"
  export GITHUB_ACTIONS_RUNNER_DIR="$runner_dir"

  if [ ! -x "$runner_dir/config.sh" ]; then
    tar --no-same-owner -xzf "$archive" -C "$runner_dir"
  fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  prepare_runner_runtime /workspace
  exec /usr/local/bin/github-actions-runner-job "$@"
fi
