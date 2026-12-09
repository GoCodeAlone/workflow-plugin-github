#!/usr/bin/env python3
"""Unwired, local-only pilot transfer review. Never uploads or executes payloads."""
import datetime
import hashlib
import json
import os
import pathlib
import re
import selectors
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import types

sys.dont_write_bytecode = True
IMPLEMENTATION_BLOB = "c1545758fe41ac09a40d9fcfd9583a6096f89bfa"
IMPLEMENTATION_SHA256 = "f6ee897042708388bb8256ee1087bbc9dd33d76a013b5b89ca92193d9aeb347c"
PRIMARY = "workflow-plugin-github-linux-amd64.tar.gz"
IMAGE = "github-actions-runner-job-linux-amd64.oci.tar"
ROOT = "github.com/GoCodeAlone/workflow-plugin-github"
# Go 1.27.4 derives this one module version from the frozen commit's UTC
# committer time and vetted ancestor v1.0.37 at 130c000f67a7a65e1f78ea0e55fbc41415c44989.
# These are reviewed expectations, never values learned from a supplied binary.
BUILD_REVISION = "40a11e72b290a71f3df6947314af117a4e723c97"
BUILD_VCS_TIME = "2026-12-09T08:41:59Z"
BUILD_MODULE_VERSION = "v1.0.38-0.20261209084159-40a11e72b290"
BINARIES = {
    "workflow-plugin-github": ROOT + "/cmd/workflow-plugin-github",
    "github-runner-provider": ROOT + "/cmd/github-runner-provider",
    "github-actions-runner-job": ROOT + "/cmd/github-actions-runner-job",
}
STATIC = (
    "plugin.contracts.json", "provider.contracts.json",
    "schemas/github-runner-provider.schema.json",
    "schemas/github-runner-ephemeral-job-input.schema.json",
    "schemas/github-runner-ephemeral-job-output.schema.json",
    "schemas/github-runner-retained-config.schema.json",
    "examples/github-runner-retained-config.json", "README.md", "LICENSE",
)
GENERATED = ("plugin.json", "contracts/github-runner-provider.json")
EXPECTED = set(BINARIES) | set(STATIC) | set(GENERATED)
HEX = re.compile(r"[0-9a-f]{64}")
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?")
SECRET_MARKER = re.compile(
    r"authorization\s*[:=]|bearer\s+|(?:password|passwd|token|secret|private_key|access_key)\s*[:=]"
    r"|-----BEGIN [^\r\n]*PRIVATE KEY-----", re.I)
SETTINGS = {
    "-buildmode", "-compiler", "-ldflags", "-trimpath", "CGO_ENABLED", "GOARCH",
    "GOOS", "GOAMD64", "vcs", "vcs.revision", "vcs.time", "vcs.modified",
    "DefaultGODEBUG", "GOEXPERIMENT", "GOFIPS140",
}
PUBLIC_ENV = {
    "PATH": "/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    "APP_UID": "1654", "ASPNETCORE_HTTP_PORTS": "8080",
    "DOTNET_RUNNING_IN_CONTAINER": "true",
    "GITHUB_ACTIONS_RUNNER_ARCHIVE": "/opt/actions-runner/actions-runner.tar.gz",
    "GITHUB_ACTIONS_RUNNER_DIR": "/workspace/.github-actions-runner",
}

PHASES = frozenset("""
startup verifier binding resources source receipts tools modules archive version
plugin-metadata provider-metadata runner-metadata oci-verify oci-inspect transfer
""".split())
REASONS = frozenset("""
check-refused invalid-arguments verifier-identity disk-budget compiler-version
tool-timeout tool-output-limit tool-failed source-identity source-dirty
receipt-mismatch run-binding archive-format module-not-approved module-replacement
module-checksum build-setting oci-history oci-environment oci-config malformed-json
missing-input-or-tool io-denied io-error malformed-input unexpected-error
main-package main-module-shape main-module-path main-module-version main-module-sum
main-module-replacement dependency-inventory dependency-shape settings-inventory
setting-shape setting-credential identity-os identity-arch identity-cgo identity-vcs
identity-revision identity-clean vcs-time-shape vcs-time-value
""".split())
CHECK_CODES = {
    "arguments": "invalid-arguments", "verifier identity": "verifier-identity",
    "disk headroom": "disk-budget", "copy disk budget": "disk-budget",
    "metadata compiler": "compiler-version", "embedded compiler": "compiler-version",
    "metadata tool timeout": "tool-timeout", "metadata output size": "tool-output-limit",
    "metadata tool failed": "tool-failed", "source identity": "source-identity",
    "source tree": "source-identity", "dirty source": "source-dirty",
    "receipt changed": "receipt-mismatch", "archive receipt changed": "receipt-mismatch",
    "primary archive changed": "receipt-mismatch", "binary receipt differs": "receipt-mismatch",
    "OCI receipt differs": "receipt-mismatch", "receipt source": "receipt-mismatch",
    "receipt run binding": "run-binding", "qualification identity": "run-binding",
    "run binding": "run-binding", "unsupported archive header extension": "archive-format",
    "unknown module or version": "module-not-approved", "module replacement": "module-replacement",
    "module checksum": "module-checksum", "unknown or duplicate build setting": "build-setting",
    "private or malformed OCI history": "oci-history", "unknown OCI history author": "oci-history",
    "unknown OCI history comment": "oci-history", "unknown OCI history field": "oci-history",
    "private or unknown OCI environment": "oci-environment", "OCI environment": "oci-environment",
    "unknown OCI runtime field": "oci-config", "unexpected OCI runtime configuration": "oci-config",
    "private OCI base label": "oci-config",
    "main package": "main-package",
    "main module shape": "main-module-shape",
    "main module path": "main-module-path",
    "main module version": "main-module-version",
    "main module sum": "main-module-sum",
    "main module replacement": "main-module-replacement",
    "dependency inventory": "dependency-inventory",
    "malformed module": "dependency-shape",
    "build settings": "settings-inventory",
    "malformed build setting": "setting-shape",
    "credential marker in build setting": "setting-credential",
    "embedded build OS": "identity-os",
    "embedded build architecture": "identity-arch",
    "embedded build CGO": "identity-cgo",
    "embedded build VCS": "identity-vcs",
    "embedded build revision": "identity-revision",
    "embedded build cleanliness": "identity-clean",
    "VCS timestamp": "vcs-time-shape",
    "VCS timestamp value": "vcs-time-value",
}
_PHASE = "startup"

class Refusal(ValueError):
    def __init__(self, code, reason):
        super().__init__(reason)
        self.code = code

def phase(name):
    global _PHASE
    _PHASE = name

def refusal_record(error):
    if isinstance(error, Refusal):
        code = error.code
    elif isinstance(error, json.JSONDecodeError):
        code = "malformed-json"
    elif isinstance(error, subprocess.TimeoutExpired):
        code = "tool-timeout"
    elif isinstance(error, FileNotFoundError):
        code = "missing-input-or-tool"
    elif isinstance(error, PermissionError):
        code = "io-denied"
    elif isinstance(error, OSError):
        code = "io-error"
    elif isinstance(error, (TypeError, KeyError, UnicodeError)):
        code = "malformed-input"
    elif isinstance(error, ValueError):
        code = "check-refused"
    else:
        code = "unexpected-error"
    return {"scope": "pilot-transfer-refusal/v1",
            "phase": _PHASE if isinstance(_PHASE, str) and _PHASE in PHASES else "startup",
            "reason": code if isinstance(code, str) and code in REASONS else "unexpected-error"}

def need(ok, reason):
    if not ok:
        raise Refusal(CHECK_CODES.get(reason, "check-refused"), reason)

def regular(path, limit=2 ** 31 - 1):
    path = pathlib.Path(path)
    need(not path.is_symlink() and path.is_file(), "nonregular input")
    info = path.stat()
    need(0 < info.st_size <= limit, "input size")
    return path

def read(path, limit=4 << 20):
    path = regular(path, limit)
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(descriptor, "rb") as stream:
        need(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "nonregular input")
        data = stream.read(limit + 1)
    need(len(data) <= limit, "input size")
    return data

def library():
    path = pathlib.Path(__file__).with_name("pilot_retained_build.py")
    data = read(path, 1 << 20)
    blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
    need(blob == IMPLEMENTATION_BLOB and hashlib.sha256(data).hexdigest() == IMPLEMENTATION_SHA256,
         "verifier identity")
    module = types.ModuleType("pinned_pilot_verifier")
    exec(compile(data, str(path), "exec"), module.__dict__)
    return module

def quiet(args, cwd=None):
    # Only trusted Git/Go metadata commands are called, never archive binaries.
    environment = {
        "PATH": os.environ.get("PATH", os.defpath), "LANG": "C.UTF-8",
        "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "/bin/false",
        "GOTOOLCHAIN": "local", "GOENV": "off", "GOWORK": "off",
        "GOPROXY": "off", "GONOPROXY": "none", "GOVCS": "*:off", "GOSUMDB": "off",
    }
    process = subprocess.Popen(args, cwd=cwd, env=environment, stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL)
    output, deadline = bytearray(), time.monotonic() + 20
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                need(remaining > 0, "metadata tool timeout")
                need(selector.select(remaining), "metadata tool timeout")
                data = os.read(process.stdout.fileno(), 65536)
                if not data:
                    break
                output.extend(data)
                need(len(output) <= 4 << 20, "metadata output size")
        need(process.wait(timeout=max(0.01, deadline - time.monotonic())) == 0, "metadata tool failed")
        return bytes(output)
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        process.stdout.close()

def source_ok(source, m):
    need(source.is_dir() and not source.is_symlink(), "source directory")
    need(quiet(["git", "rev-parse", "HEAD"], source).strip().decode() == m.SOURCE, "source identity")
    need(quiet(["git", "rev-parse", "HEAD^{tree}"], source).strip().decode() == m.TREE, "source tree")
    need(not quiet(["git", "status", "--porcelain=v1", "--untracked-files=all"], source).strip(),
         "dirty source")
    for path in (*STATIC, *GENERATED, "go.mod", "go.sum",
                 "cmd/github-actions-runner-job/entrypoint.sh"):
        regular(source / path, 8 << 20)

def approved_modules(source):
    text = read(source / "go.mod").decode()
    need(not re.search(r"(?m)^\s*(replace|exclude|tool)\b", text), "unsupported module directives")
    approved = dict(re.findall(r"(?m)^\s*([^\s()]+)\s+(v[^\s]+)(?:\s+//[^\r\n]*)?$", text))
    need(approved, "empty module inventory")
    sums = {}
    for line in read(source / "go.sum").decode().splitlines():
        fields = line.split()
        need(len(fields) == 3, "malformed source sums")
        key = tuple(fields[:2])
        need(key not in sums or sums[key] == fields[2], "ambiguous source sums")
        sums[key] = fields[2]
    return approved, sums

def build_info(binary, path, approved, sums, m):
    need(m.SOURCE == BUILD_REVISION, "source identity")
    raw = quiet(["go", "version", "-m", "-json", str(path)])
    try:
        value = m.decode(raw)
    except ValueError:
        raise Refusal("malformed-json", "metadata JSON") from None
    need(isinstance(value, dict) and set(value) <= {"GoVersion", "Path", "Main", "Deps", "Settings"} and
         value.get("GoVersion") == "go1.27.4", "embedded compiler")
    need(value.get("Path") == BINARIES[binary], "main package")
    main = value.get("Main")
    need(isinstance(main, dict) and set(main) <= {"Path", "Version", "Sum", "Replace"}, "main module shape")
    need(main.get("Path") == ROOT, "main module path")
    need(main.get("Version") == BUILD_MODULE_VERSION, "main module version")
    need(main.get("Sum", "") == "", "main module sum")
    need(main.get("Replace") is None, "main module replacement")
    modules, seen = [], set()
    dependencies = value.get("Deps")
    need(isinstance(dependencies, list) and 0 < len(dependencies) <= 1024, "dependency inventory")
    for module in dependencies:
        need(isinstance(module, dict) and set(module) <= {"Path", "Version", "Sum", "Replace"}, "malformed module")
        name, version, checksum = module.get("Path"), module.get("Version"), module.get("Sum")
        need(isinstance(name, str) and name not in seen and approved.get(name) == version,
             "unknown module or version")
        need(module.get("Replace") is None, "module replacement")
        need(isinstance(checksum, str) and sums.get((name, version)) == checksum and
             re.fullmatch(r"h1:[A-Za-z0-9+/]{43}=", checksum), "module checksum")
        seen.add(name)
        modules.append({"path": name, "version": version, "sum": checksum, "replacement": None})
    settings, setting_rows = {}, value.get("Settings")
    need(isinstance(setting_rows, list) and len(setting_rows) <= 64, "build settings")
    for item in setting_rows:
        need(isinstance(item, dict) and set(item) == {"Key", "Value"}, "malformed build setting")
        key, text = item.get("Key"), item.get("Value")
        need(key in SETTINGS and key not in settings and isinstance(text, str) and len(text) <= 16384,
             "unknown or duplicate build setting")
        need(not SECRET_MARKER.search(text), "credential marker in build setting")
        settings[key] = text
    for key, expected, reason in (
            ("GOOS", "linux", "embedded build OS"),
            ("GOARCH", "amd64", "embedded build architecture"),
            ("CGO_ENABLED", "0", "embedded build CGO"),
            ("vcs", "git", "embedded build VCS"),
            ("vcs.revision", m.SOURCE, "embedded build revision"),
            ("vcs.modified", "false", "embedded build cleanliness")):
        need(settings.get(key) == expected, reason)
    stamp = settings.get("vcs.time", "")
    need(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", stamp), "VCS timestamp")
    try:
        datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        raise Refusal("vcs-time-value", "VCS timestamp value") from None
    need(stamp == BUILD_VCS_TIME, "VCS timestamp value")
    return {
        "main_package": BINARIES[binary], "main_module": ROOT, "main_version": BUILD_MODULE_VERSION,
        "go_version": value["GoVersion"], "dependencies": sorted(modules, key=lambda x: x["path"]),
        "vcs": {"kind": "git", "revision": m.SOURCE, "modified": False, "time": stamp},
        "build_setting_keys": sorted(settings), "other_setting_values": "withheld",
        "replacements": [],
    }

def generated_ok(values, source, m):
    plugin, contract = m.decode(values["plugin.json"]), m.decode(values[GENERATED[1]])
    version = plugin.get("version") if isinstance(plugin, dict) else None
    need(isinstance(version, str) and len(version) <= 128 and VERSION.fullmatch(version),
         "generated version")
    expected = m.decode(read(source / "plugin.json"))
    expected["version"] = version
    for item in expected["downloads"]:
        item["url"] = re.sub(r"/download/v[^/]*/", "/download/v" + version + "/", item["url"])
    need(plugin == expected, "private or unexpected generated plugin metadata")
    expected = m.decode(read(source / GENERATED[1]))
    expected["version"] = "v" + version
    need(contract == expected, "private or unexpected generated provider metadata")
    return version

def public_version(source, version):
    # Read existing refs only; never create a tag or infer an official release.
    tag = "refs/tags/v" + version
    commit = quiet(["git", "rev-parse", "--verify", tag + "^{commit}"], source).strip().decode()
    need(re.fullmatch(r"[0-9a-f]{40}", commit), "public version tag")
    quiet(["git", "merge-base", "--is-ancestor", tag, "HEAD"], source)

def archive_inventory(path, temporary, source, m):
    regular(path)
    import gzip
    members, generated, binaries, seen = [], {}, {}, set()
    parents = {str(p) for name in EXPECTED for p in pathlib.PurePosixPath(name).parents
               if str(p) != "."}
    with gzip.open(path, "rb") as compressed, tempfile.TemporaryFile(dir=temporary) as raw:
        reader = m.HashedReader(compressed, [2 << 30])
        shutil.copyfileobj(reader, raw, 1 << 20)
        expanded_size, end = raw.tell(), 0
        raw.seek(0)
        with tarfile.open(fileobj=raw, mode="r:") as archive:
            for count, member in enumerate(archive):
                need(count < 128, "archive entry count")
                need(member.offset == end and member.offset_data == member.offset + 512 and
                     not member.pax_headers, "unsupported archive header extension")
                end = member.offset_data + ((member.size + 511) // 512) * 512
                need(member.uname in ("", "root", "runner") and member.gname in ("", "root", "runner"),
                     "private archive owner metadata")
                if member.isdir() and member.name in (".", "./"):
                    continue
                name = m.canonical(member.name)
                need(name not in seen, "duplicate member")
                seen.add(name)
                if member.isdir():
                    need(name in parents, "unknown archive directory")
                    continue
                need(name in EXPECTED and member.isfile() and not member.sparse,
                     "unknown, linked or sparse archive member")
                need(member.mode & 0o7777 == (0o755 if name in BINARIES else 0o644), "archive mode")
                need(0 < member.size <= (256 << 20 if name in BINARIES else 4 << 20), "member size")
                with archive.extractfile(member) as stream:
                    if name in BINARIES:
                        target = temporary / name
                        with target.open("xb") as output:
                            shutil.copyfileobj(stream, output, 1 << 20)
                        need(target.stat().st_size == member.size, "truncated binary")
                        binaries[name] = target
                        digest = m.digest(target)
                    else:
                        data = stream.read((4 << 20) + 1)
                        need(len(data) == member.size, "truncated metadata")
                        digest = hashlib.sha256(data).hexdigest()
                        if name in GENERATED:
                            generated[name] = data
                        else:
                            need(data == read(source / name), "private or changed static member")
                members.append({"path": name, "bytes": member.size, "mode": oct(member.mode & 0o777),
                                "kind": "binary" if name in BINARIES else
                                "rendered-public-json" if name in GENERATED else "static-public-source",
                                "sha256": digest})
        need(expanded_size >= end + 1024, "missing tar terminator")
        raw.seek(end)
        for block in iter(lambda: raw.read(1 << 20), b""):
            need(not any(block), "private trailing archive data")
    need({item["path"] for item in members} == EXPECTED, "incomplete archive")
    version = generated_ok(generated, source, m)
    return sorted(members, key=lambda x: x["path"]), binaries, version

def oci_inventory(path, config_digest, m):
    with tarfile.open(path, "r:") as archive:
        name = "blobs/sha256/" + config_digest.removeprefix("sha256:")
        entries = m.tar_members(archive)
        entry = entries[name]
        need(entry.isfile() and entry.size <= 4 << 20, "OCI config size")
        data = archive.extractfile(entry).read()
        need(hashlib.sha256(data).hexdigest() == config_digest.removeprefix("sha256:"), "OCI config digest")
        config = m.decode(data)
    need(set(config) <= {"created", "architecture", "os", "config", "rootfs", "history",
                         "variant", "author", "os.version", "os.features"}, "unknown OCI config field")
    need(isinstance(config.get("rootfs"), dict) and
         set(config["rootfs"]) == {"type", "diff_ids"}, "unknown OCI rootfs field")
    if "created" in config:
        stamp = config["created"]
        need(isinstance(stamp, str) and
             re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)", stamp),
             "malformed OCI creation time")
        datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    need(config.get("author", "") in ("", "Canonical", "Microsoft") and
         config.get("variant", "v1") == "v1" and config.get("os.version", "") == "" and
         config.get("os.features", []) == [], "unexpected OCI platform metadata")
    runtime = config.get("config")
    need(isinstance(runtime, dict) and set(runtime) <= {
        "User", "Env", "Entrypoint", "Cmd", "WorkingDir", "Labels", "ArgsEscaped", "StopSignal"},
        "unknown OCI runtime field")
    need(runtime.get("WorkingDir") == "/workspace" and runtime.get("Cmd") in (None, [], ["bash"]) and
         runtime.get("StopSignal") in (None, "", "SIGTERM") and
         runtime.get("ArgsEscaped") in (None, False), "unexpected OCI runtime configuration")
    environment = runtime.get("Env")
    need(isinstance(environment, list) and len(environment) <= len(PUBLIC_ENV), "OCI environment")
    keys = set()
    for item in environment:
        need(isinstance(item, str) and "=" in item, "malformed OCI environment")
        key, value = item.split("=", 1)
        need(key not in keys and key in PUBLIC_ENV and value == PUBLIC_ENV[key], "private or unknown OCI environment")
        keys.add(key)
    need({"PATH", "GITHUB_ACTIONS_RUNNER_ARCHIVE", "GITHUB_ACTIONS_RUNNER_DIR"} <= keys,
         "missing OCI environment")
    labels = runtime.get("Labels", {})
    need(isinstance(labels, dict) and set(labels) <= {
        "org.opencontainers.image.ref.name", "org.opencontainers.image.version",
        "org.opencontainers.image.revision", "io.gocodealone.pilot.archive-sha256",
        "io.gocodealone.pilot.runner-sha256"}, "unknown OCI label")
    for key, expected in {"org.opencontainers.image.ref.name": "ubuntu",
                          "org.opencontainers.image.version": "22.04"}.items():
        need(key not in labels or labels[key] == expected, "private OCI base label")
    history, result = config.get("history"), []
    need(isinstance(history, list) and len(history) <= 256, "OCI history")
    for index, item in enumerate(history):
        need(isinstance(item, dict) and set(item) <= {
            "created", "created_by", "author", "comment", "empty_layer"}, "unknown OCI history field")
        need(type(item.get("empty_layer", False)) is bool, "malformed OCI history")
        need(item.get("author", "") in ("", "Canonical", "Microsoft"), "unknown OCI history author")
        need(re.fullmatch(r"(?:|buildkit\.dockerfile\.v0|debuerreotype [0-9.]+)",
                          item.get("comment", "")), "unknown OCI history comment")
        row = {"index": index, "keys": sorted(item), "empty_layer": item.get("empty_layer", False)}
        for key in ("created", "created_by", "author", "comment"):
            if key in item:
                value = item[key]
                need(isinstance(value, str) and len(value) <= 65536 and not SECRET_MARKER.search(value),
                     "private or malformed OCI history")
                if key == "created":
                    need(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)", value),
                         "malformed OCI history timestamp")
                    datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
                row[key + "_bytes"] = len(value.encode())
                row[key + "_sha256"] = hashlib.sha256(value.encode()).hexdigest()
        result.append(row)
    return {"config_digest": config_digest, "top_level_keys": sorted(config),
            "runtime_keys": sorted(runtime), "environment_keys": sorted(keys),
            "label_keys": sorted(labels), "history": result, "raw_values": "withheld"}

def assemble(source, custody, output, bundle_sha, qualification_sha, controller, run_id):
    phase("verifier")
    m = library()
    phase("binding")
    need(HEX.fullmatch(bundle_sha) and HEX.fullmatch(qualification_sha), "receipt digests")
    need(re.fullmatch(r"[0-9a-f]{40}", controller) and re.fullmatch(r"[1-9][0-9]{0,19}", run_id),
         "run binding")
    source, custody, output = map(pathlib.Path, (source, custody, output))
    need(output.parent.is_dir() and not output.parent.is_symlink(), "output parent")
    destination = output.resolve()
    need(not destination.is_relative_to(source.resolve()) and
         not destination.is_relative_to(custody.resolve()) and
         not destination.is_relative_to(pathlib.Path(__file__).resolve().parent.parent),
         "output overlaps inputs or checkout")
    need(custody.is_dir() and not custody.is_symlink() and not output.exists() and not output.is_symlink(),
         "custody or output directory")
    phase("resources")
    need(shutil.disk_usage(output.parent).free >= 8 << 30, "disk headroom")
    phase("source")
    source_ok(source, m)
    phase("receipts")
    bundle_bytes, qualification_bytes = read(custody / "pilot-bundle.json"), read(custody / "qualification.json")
    need(hashlib.sha256(bundle_bytes).hexdigest() == bundle_sha and
         hashlib.sha256(qualification_bytes).hexdigest() == qualification_sha, "receipt changed")
    bundle, qualification = m.decode(bundle_bytes), m.decode(qualification_bytes)
    need(isinstance(bundle, dict) and set(bundle) == {
        "source_commit", "source_tree", "archives", "pilot_binaries", "oci", "recipe_blobs"},
        "unknown bundle field")
    need(isinstance(qualification, dict) and set(qualification) == {
        "scope", "source_commit", "source_tree", "tools", "events_sha256", "controller_sha",
        "run_id", "run_attempt", "workflow_ref", "protected_ref", "reference_archive_run",
        "reference_receipt_sha256", "reference_is_current_payload", "custody",
        "release_or_registry_publication", "oci"}, "unknown qualification field")
    need(set(p.name for p in custody.iterdir()) == m.ARCHIVES | {
        IMAGE, "pilot-bundle.json", "qualification.json", "checksums.txt"}, "unknown custody input")
    for path in custody.iterdir():
        regular(path)
    need(isinstance(qualification.get("events_sha256"), str) and
         HEX.fullmatch(qualification["events_sha256"]) and
         type(qualification.get("reference_archive_run")) is int and
         qualification["reference_archive_run"] > 0 and
         isinstance(qualification.get("reference_receipt_sha256"), str) and
         HEX.fullmatch(qualification["reference_receipt_sha256"]), "malformed qualification")
    need(qualification.get("tools") == {
        "go": "go version go1.27.4 linux/amd64", "goreleaser": "2.20.5"} and
        qualification.get("reference_is_current_payload") is False and
        qualification.get("workflow_ref") ==
        "GoCodeAlone/workflow-plugin-github/.github/workflows/pilot-retained-build.yml@refs/heads/main",
        "qualification identity")
    need(isinstance(bundle.get("archives"), dict) and set(bundle["archives"]) == m.ARCHIVES and
         all(isinstance(value, str) and HEX.fullmatch(value) for value in bundle["archives"].values()),
         "archive receipt inventory")
    for name, digest in bundle["archives"].items():
        need(m.digest(custody / name) == digest, "archive receipt changed")
    need(set(bundle.get("pilot_binaries", {})) ==
         {"github-runner-provider", "github-actions-runner-job"}, "binary receipt inventory")
    need(bundle.get("source_commit") == qualification.get("source_commit") == m.SOURCE and
         bundle.get("source_tree") == qualification.get("source_tree") == m.TREE and
         bundle.get("recipe_blobs") == m.PINS, "receipt source")
    need(qualification.get("scope") == "pilot-retained-build-logical/v1" and
         qualification.get("controller_sha") == controller and qualification.get("run_id") == run_id and
         qualification.get("run_attempt") == "1" and qualification.get("protected_ref") is True and
         qualification.get("custody") == "not_attempted" and
         qualification.get("release_or_registry_publication") is False, "receipt run binding")
    primary = regular(custody / PRIMARY)
    image = regular(custody / IMAGE)
    phase("resources")
    required_free = 2 * (primary.stat().st_size + image.stat().st_size) + 3 * (256 << 20) + (2 << 30) + (1 << 30)
    need(shutil.disk_usage(output.parent).free >= max(8 << 30, required_free), "copy disk budget")
    phase("receipts")
    archive_sha = bundle.get("archives", {}).get(PRIMARY)
    need(isinstance(archive_sha, str) and HEX.fullmatch(archive_sha) and m.digest(primary) == archive_sha,
         "primary archive changed")
    phase("tools")
    need(quiet(["go", "version"]).strip() == b"go version go1.27.4 linux/amd64", "metadata compiler")
    phase("modules")
    approved, sums = approved_modules(source)
    with tempfile.TemporaryDirectory(prefix="pilot-transfer-review-", dir=output.parent) as temp:
        temporary = pathlib.Path(temp)
        phase("archive")
        members, binaries, version = archive_inventory(primary, temporary, source, m)
        phase("version")
        public_version(source, version)
        inventories = {}
        for name, path in binaries.items():
            phase({"workflow-plugin-github": "plugin-metadata",
                   "github-runner-provider": "provider-metadata",
                   "github-actions-runner-job": "runner-metadata"}[name])
            inventories[name] = build_info(name, path, approved, sums, m)
        phase("receipts")
        for name in ("github-runner-provider", "github-actions-runner-job"):
            expected = bundle.get("pilot_binaries", {}).get(name)
            need(expected == {"sha256": m.digest(binaries[name]), "bytes": binaries[name].stat().st_size},
                 "binary receipt differs")
        phase("oci-verify")
        actual = m.verify_oci(image, {
            "usr/local/bin/github-actions-runner-job": m.digest(binaries["github-actions-runner-job"]),
            "usr/local/bin/github-actions-runner-job-entrypoint":
                hashlib.sha256(read(source / "cmd/github-actions-runner-job/entrypoint.sh")).hexdigest()},
            archive_sha)
        need(actual == bundle.get("oci") == qualification.get("oci"), "OCI receipt differs")
        phase("oci-inspect")
        inspection = oci_inventory(image, actual["config_digest"], m)
        phase("source")
        source_ok(source, m)
        phase("transfer")
        manifest = {
            "schema": "pilot-local-transfer-review/v1", "source_commit": m.SOURCE, "source_tree": m.TREE,
            "run": {"controller": controller, "id": run_id, "attempt": 1},
            "current_input_receipts": {"bundle_sha256": bundle_sha, "qualification_sha256": qualification_sha},
            "payloads": {PRIMARY: {"sha256": archive_sha, "bytes": primary.stat().st_size},
                         IMAGE: {"sha256": actual["export_sha256"], "bytes": image.stat().st_size}},
            "archive_members": members, "rendered_version": version,
            "version_label_scope": "existing ancestor tag only; not an official release claim", "binaries": inventories,
            "oci": {"verification": actual, "inspection": inspection},
            "disclosure_approved": False, "upload_attempted": False,
            "limits": [
                "Local inspection and byte binding only; not authenticated provenance or runtime acceptance.",
                "Known private/unknown metadata is refused; no exhaustive assertion that secrets are absent.",
                "Binary static strings, all image filesystem contents and opaque history values are not fully reviewed.",
                "Only ordinary archive headers are accepted; PAX/GNU header extensions are refused.",
                "Raw OCI/history and nonidentity build-setting values are withheld here but remain in payloads.",
                "Historical reference receipt fields are not copied; these input digests bind only this run.",
            ],
        }
        staging = temporary / "transfer"
        staging.mkdir()
        for original, name in ((primary, PRIMARY), (image, IMAGE)):
            regular(original)
            with original.open("rb") as src, (staging / name).open("xb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
            need(m.digest(staging / name) == manifest["payloads"][name]["sha256"], "copy drift")
        m.write_json(staging / "transfer-review.json", manifest)
        names = sorted(path.name for path in staging.iterdir())
        with (staging / "checksums.txt").open("x") as stream:
            stream.write("".join(m.digest(staging / name) + "  " + name + "\n" for name in names))
        need({p.name for p in staging.iterdir()} == {PRIMARY, IMAGE, "transfer-review.json", "checksums.txt"},
             "transfer set")
        phase("source")
        source_ok(source, m)
        phase("transfer")
        expected_transfer = {PRIMARY: archive_sha, IMAGE: actual["export_sha256"],
                             "transfer-review.json": m.digest(staging / "transfer-review.json"),
                             "checksums.txt": m.digest(staging / "checksums.txt")}
        output.mkdir(mode=0o700)
        created = []
        try:
            for path in sorted(staging.iterdir()):
                target = output / path.name
                with path.open("rb") as src, target.open("xb") as dst:
                    created.append(target)
                    shutil.copyfileobj(src, dst, 1 << 20)
                need(m.digest(target) == expected_transfer[path.name], "final copy drift")
            need({p.name for p in output.iterdir()} == set(expected_transfer) and
                 all(not (output / name).is_symlink() and m.digest(output / name) == value
                     for name, value in expected_transfer.items()), "transfer changed before completion")
        except BaseException:
            for path in created:
                path.unlink()
            output.rmdir()
            raise
    return {"scope": "local-transfer-review-only", "manifest_sha256": m.digest(output / "transfer-review.json"),
            "files": sorted(path.name for path in output.iterdir()), "disclosure_approved": False}

if __name__ == "__main__":
    try:
        need(len(sys.argv) == 8, "arguments")
        print(json.dumps(assemble(*sys.argv[1:]), sort_keys=True))
    except Exception as error:
        # Only fixed enums reach stdout; exception text and tool stderr never do.
        print(json.dumps(refusal_record(error), sort_keys=True))
        raise SystemExit(1)
