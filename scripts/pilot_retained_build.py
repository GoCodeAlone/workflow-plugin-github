#!/usr/bin/env python3
"""Fixed-source pilot archive preparation and offline OCI verification. No uploads."""
import base64
import gzip
import hashlib
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile

SOURCE = "40a11e72b290a71f3df6947314af117a4e723c97"
TREE = "ac4a29a9279f35c31df3f77a8563fefd965a78ab"
PINS = {".goreleaser.yaml": "14229c88f9d0620612ccaf37f8670cf9f62db4b1",
        "release_packaging_test.go": "25aa65afd2c50cbdefbac7a8f2990439d17ca289",
        "cmd/github-actions-runner-job/Dockerfile": "9addbc548a3bc50c53d3d6dbcf673b720fbdb535",
        "cmd/github-actions-runner-job/entrypoint.sh": "bd147b003110e9e5880bd1f83a212208a7929573"}
ARCHIVES = {"github-linux-amd64.tar.gz", "workflow-plugin-github-linux-amd64.tar.gz"}
TARGET = "TestGitHubCLIReleaseArchiveLinuxAMD64"
MI = "application/vnd.oci.image.manifest.v1+json"
IX = "application/vnd.oci.image.index.v1+json"
DM = "application/vnd.docker.distribution.manifest.v2+json"
DX = "application/vnd.docker.distribution.manifest.list.v2+json"
ATTEST = "application/vnd.docker.attestation.manifest.v1+json"
MAX_FILE = 2 ** 31 - 1
MAX_BINARY = 256 << 20

def require(ok, reason):
    if not ok:
        raise ValueError(reason)

def digest_stream(stream):
    value, size = hashlib.sha256(), 0
    for chunk in iter(lambda: stream.read(1 << 20), b""):
        value.update(chunk)
        size += len(chunk)
    return value.hexdigest(), size

def digest(path):
    with pathlib.Path(path).open("rb") as stream:
        return digest_stream(stream)[0]

def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result

def decode(data):
    return json.loads(data, object_pairs_hook=unique)

def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()

def write_json(path, value):
    with pathlib.Path(path).open("xb") as stream:
        stream.write(encoded(value))

def command(args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, text=True, timeout=20).strip()

def source_ok(source):
    source = pathlib.Path(source)
    require(command(["git", "rev-parse", "HEAD"], source) == SOURCE, "source SHA changed")
    require(command(["git", "rev-parse", "HEAD^{tree}"], source) == TREE, "source tree changed")
    require(not command(["git", "status", "--porcelain=v1", "--untracked-files=all"], source),
            "source is dirty")
    for name, expected in PINS.items():
        require(command(["git", "rev-parse", "HEAD:" + name], source) == expected, "recipe pin changed")

def tools_ok():
    require(command(["go", "version"]) == "go version go1.27.4 linux/amd64", "wrong Go compiler")
    observed = command(["goreleaser", "--version"])
    versions = re.findall(r"(?m)^GitVersion:\s*(\S+)\s*$", observed)
    require(versions == ["2.20.5"], "wrong GoReleaser")
    return {"go": "go version go1.27.4 linux/amd64", "goreleaser": versions[0]}

def events_ok(path):
    events = [decode(line) for line in pathlib.Path(path).read_bytes().splitlines()]
    require(all(isinstance(e, dict) for e in events), "malformed test event")
    require(not any(e.get("Action") in ("fail", "skip") for e in events), "failed or skipped proof")
    require(sum(e.get("Action") == "pass" and e.get("Test") == TARGET for e in events) == 1,
            "named proof did not pass once")
    require(sum(e.get("Action") == "pass" and "Test" not in e for e in events) == 1,
            "package did not pass once")

def canonical(name):
    while name.startswith("./"):
        name = name[2:]
    name = name.rstrip("/")
    require(name and not name.startswith("/") and
            all(part not in ("", ".", "..") for part in name.split("/")), "unsafe archive path")
    return name

def tar_members(archive):
    result = {}
    for index, member in enumerate(archive):
        require(index < 250000, "too many tar entries")
        if member.isdir() and member.name in (".", "./"):
            continue
        name = canonical(member.name)
        require(name not in result, "duplicate archive member")
        result[name] = member
    return result

def extract_binaries(path, destination):
    destination = pathlib.Path(destination)
    destination.mkdir()
    result = {}
    with gzip.open(path, "rb") as raw:
        reader, seen = HashedReader(raw, [2 << 30]), set()
        with tarfile.open(fileobj=reader, mode="r|") as archive:
            for index, member in enumerate(archive):
                require(index < 250000, "too many archive entries")
                if member.isdir() and member.name in (".", "./"):
                    continue
                name = canonical(member.name)
                require(name not in seen, "duplicate archive member")
                seen.add(name)
                if name not in ("github-runner-provider", "github-actions-runner-job"):
                    continue
                require(member.isfile() and 0 < member.size <= MAX_BINARY, "invalid archive binary")
                target = destination / name
                with archive.extractfile(member) as stream, target.open("xb") as output:
                    shutil.copyfileobj(stream, output, 1 << 20)
                require(target.stat().st_size == member.size, "truncated archive binary")
                result[name] = {"sha256": digest(target), "bytes": member.size}
        while reader.read(1 << 20):
            pass
    require(set(result) == {"github-runner-provider", "github-actions-runner-job"}, "missing archive binary")
    return result

def inspect_binary(path):
    text = command(["go", "version", "-m", str(path)])
    require(text.splitlines()[0].endswith("go1.27.4"), "wrong embedded compiler")
    settings = {}
    for key, value in re.findall(r"(?m)^\s*build\s+([^=\s]+)=(.*)$", text):
        require(key not in settings, "duplicate Go build setting")
        settings[key] = value.strip()
    for key, value in {"GOOS": "linux", "GOARCH": "amd64", "CGO_ENABLED": "0",
                       "vcs": "git", "vcs.revision": SOURCE, "vcs.modified": "false"}.items():
        require(settings.get(key) == value, "wrong embedded " + key)

def regular(path, maximum=MAX_FILE):
    path = pathlib.Path(path)
    require(path.is_file() and not path.is_symlink() and
            0 < path.stat().st_size <= maximum, "invalid bounded input file")

def prepare(source, root):
    source, root = pathlib.Path(source), pathlib.Path(root)
    source_ok(source)
    tools = tools_ok()
    regular(root / "events.jsonl", 64 << 20)
    events_ok(root / "events.jsonl")
    runs = [p for p in root.glob("matrix-*") if p.is_dir()]
    require(len(runs) == 1, "ambiguous archive output")
    dist = runs[0] / "dist"
    require({p.name for p in dist.glob("*.tar.gz")} == ARCHIVES, "unexpected archive set")
    for name in ARCHIVES:
        regular(dist / name)
    regular(dist / "checksums.txt", 1 << 20)
    checks = {}
    for line in (dist / "checksums.txt").read_text().splitlines():
        fields = line.split()
        require(len(fields) == 2 and re.fullmatch("[0-9a-f]{64}", fields[0]) and
                fields[1] not in checks, "invalid archive checksums")
        checks[fields[1]] = fields[0]
    archives = {name: digest(dist / name) for name in sorted(ARCHIVES)}
    require(all(checks.get(name) == value for name, value in archives.items()), "archive digest differs")
    binaries = extract_binaries(dist / "workflow-plugin-github-linux-amd64.tar.gz", root / "bin")
    for name in binaries:
        inspect_binary(root / "bin" / name)
    context = root / "image-context"
    (context / "dist").mkdir(parents=True)
    (context / "cmd/github-actions-runner-job").mkdir(parents=True)
    shutil.copyfile(root / "bin/github-actions-runner-job",
                    context / "dist/github-actions-runner-job-linux-amd64")
    for name, target in (("cmd/github-actions-runner-job/Dockerfile", context / "Dockerfile"),
                         ("cmd/github-actions-runner-job/entrypoint.sh",
                          context / "cmd/github-actions-runner-job/entrypoint.sh")):
        require((source / name).is_file() and not (source / name).is_symlink(), "invalid image recipe")
        shutil.copyfile(source / name, target)
    state = {"source": SOURCE, "tree": TREE, "dist": str(dist), "archives": archives,
             "binaries": binaries, "tools": tools, "events_sha256": digest(root / "events.jsonl"),
             "dockerfile_sha256": digest(context / "Dockerfile"),
             "entrypoint_sha256": digest(context / "cmd/github-actions-runner-job/entrypoint.sh")}
    write_json(root / "prepared.json", state)
    return state

class HashedReader:
    def __init__(self, raw, budget):
        self.raw, self.budget, self.value = raw, budget, hashlib.sha256()
    def read(self, size=-1):
        data = self.raw.read(size if size >= 0 else 1 << 20)
        self.budget[0] -= len(data)
        require(self.budget[0] >= 0, "expanded image exceeds verification budget")
        self.value.update(data)
        return data

def verify_oci(path, expected, archive_digest):
    regular(path)
    with tarfile.open(path, "r:") as archive:
        members = tar_members(archive)
        require(all(m.isdir() or m.isfile() for m in members.values()), "OCI outer links refused")
        require(set(members) >= {"oci-layout", "index.json"}, "missing OCI layout")
        require(all(name in ("oci-layout", "index.json", "blobs", "blobs/sha256") or
                    re.fullmatch(r"blobs/sha256/[0-9a-f]{64}", name) for name in members),
                "unexpected OCI outer entry")
        def small(name):
            member = members[name]
            require(member.isfile() and member.size <= 4 << 20, "oversized OCI JSON")
            return archive.extractfile(member).read()
        require(decode(small("oci-layout")) == {"imageLayoutVersion": "1.0.0"}, "wrong OCI layout")
        visited, manifests, runtime, attestations = set(), set(), [], []
        def descriptor(desc, as_json=False):
            require(isinstance(desc, dict) and not desc.get("urls"), "external OCI descriptor refused")
            value = desc.get("digest", "")
            require(re.fullmatch(r"sha256:[0-9a-f]{64}", value) and
                    type(desc.get("size")) is int and 0 <= desc["size"] <= MAX_FILE,
                    "invalid OCI descriptor")
            name = "blobs/sha256/" + value[7:]
            if "data" in desc:
                data = base64.b64decode(desc["data"], validate=True)
                require(len(data) == desc["size"] and
                        hashlib.sha256(data).hexdigest() == value[7:], "inline descriptor differs")
                if name in members:
                    require(members[name].isfile() and members[name].size == len(data) and
                            small(name) == data, "inline/blob disagreement")
            else:
                require(name in members and members[name].isfile() and
                        members[name].size == desc["size"], "missing OCI blob")
                with archive.extractfile(members[name]) as stream:
                    observed, count = digest_stream(stream)
                require("sha256:" + observed == value and count == desc["size"], "OCI blob digest differs")
                data = small(name) if as_json else None
            visited.add(name)
            return decode(data) if as_json else name
        def walk(desc, depth=0):
            require(depth < 8 and desc.get("digest") not in manifests, "repeated/nested OCI manifest")
            manifests.add(desc.get("digest"))
            document = descriptor(desc, True)
            require(document.get("schemaVersion") == 2, "wrong OCI schema")
            kind = desc.get("mediaType")
            if kind in (IX, DX):
                require(document.get("manifests"), "empty OCI index")
                for child in document["manifests"]:
                    walk(child, depth + 1)
                return
            require(kind in (MI, DM), "unsupported OCI manifest")
            config = descriptor(document["config"], True)
            annotations = desc.get("annotations", {})
            is_attestation = (document.get("artifactType") == ATTEST or
                              annotations.get("vnd.docker.reference.type") == "attestation-manifest")
            for layer in document.get("layers", []):
                descriptor(layer)
            if is_attestation:
                subject = document.get("subject")
                if subject:
                    descriptor(subject)
                attestations.append(subject["digest"] if subject else
                                    annotations.get("vnd.docker.reference.digest"))
                return
            require(not document.get("artifactType") and config.get("os") == "linux" and
                    config.get("architecture") == "amd64", "wrong OCI runtime platform")
            platform = desc.get("platform", {})
            require(not platform or (platform.get("os"), platform.get("architecture")) ==
                    ("linux", "amd64"), "descriptor platform differs")
            runtime.append((desc, document, config))
        index = decode(small("index.json"))
        require(index.get("schemaVersion") == 2 and index.get("manifests"), "invalid OCI index")
        for desc in index["manifests"]:
            walk(desc)
        require(len(runtime) == 1, "expected one Linux amd64 runtime")
        desc, document, config = runtime[0]
        require(all(value == desc["digest"] for value in attestations), "attestation subject differs")
        require({name for name, member in members.items() if member.isfile() and
                 name.startswith("blobs/")} <= visited, "unreferenced OCI blob")
        settings = config.get("config", {})
        require(settings.get("User") == "runner" and
                settings.get("Entrypoint") == ["/usr/local/bin/github-actions-runner-job-entrypoint"],
                "OCI execution config differs")
        labels = settings.get("Labels", {})
        require(labels.get("org.opencontainers.image.revision") == SOURCE and
                labels.get("io.gocodealone.pilot.runner-sha256") ==
                expected["usr/local/bin/github-actions-runner-job"] and
                labels.get("io.gocodealone.pilot.archive-sha256") == archive_digest, "OCI source labels differ")
        layers, diff_ids = document["layers"], config.get("rootfs", {}).get("diff_ids", [])
        require(config.get("rootfs", {}).get("type") == "layers" and
                len(layers) == len(diff_ids), "OCI layer count differs")
        state, ancestors, budget = {}, {}, [8 << 30]
        parent_paths = {str(p) for target in expected for p in pathlib.PurePosixPath(target).parents
                        if str(p) != "."}
        for layer, diff_id in zip(layers, diff_ids):
            kind = layer.get("mediaType")
            require(kind in ("application/vnd.oci.image.layer.v1.tar",
                             "application/vnd.oci.image.layer.v1.tar+gzip",
                             "application/vnd.docker.image.rootfs.diff.tar.gzip"), "unsupported layer encoding")
            raw = archive.extractfile(members[descriptor(layer)])
            decoded = gzip.GzipFile(fileobj=raw) if kind.endswith("gzip") else raw
            reader = HashedReader(decoded, budget)
            updates, parent_updates, removed, removed_parents = {}, {}, set(), set()
            seen = set()
            with tarfile.open(fileobj=reader, mode="r|") as entries:
                for number, member in enumerate(entries):
                    require(number < 250000, "too many layer entries")
                    if member.isdir() and member.name in (".", "./"):
                        continue
                    name = canonical(member.name)
                    require(name not in seen, "duplicate layer path")
                    seen.add(name)
                    parent, _, leaf = name.rpartition("/")
                    if leaf.startswith(".wh."):
                        prefix = parent if leaf == ".wh..wh..opq" else (
                            (parent + "/" if parent else "") + leaf[4:])
                        for target in expected:
                            if target == prefix or target.startswith(prefix + "/") or not prefix:
                                removed.add(target)
                        removed_parents.update(p for p in parent_paths if p == prefix or
                                               p.startswith(prefix + "/") or not prefix)
                    elif name in expected:
                        require(member.isfile() and 0 < member.size <= MAX_BINARY and
                                member.mode & 0o777 == 0o755, "invalid OCI executable")
                        with entries.extractfile(member) as stream:
                            updates[name] = digest_stream(stream)[0]
                    elif name in parent_paths:
                        parent_updates[name] = member.isdir()
            while reader.read(1 << 20):
                pass
            require("sha256:" + reader.value.hexdigest() == diff_id, "uncompressed layer digest differs")
            for target in removed:
                state.pop(target, None)
            for parent in removed_parents:
                ancestors.pop(parent, None)
            ancestors.update(parent_updates)
            state.update(updates)
        require(all(ancestors.get(parent, True) for parent in parent_paths), "OCI executable ancestor is linked")
        require(state == expected, "effective OCI executable bytes differ")
        return {"manifest_digest": desc["digest"], "index_sha256": hashlib.sha256(small("index.json")).hexdigest(),
                "export_sha256": digest(path), "config_digest": document["config"]["digest"],
                "attestations": len(attestations), "platform": "linux/amd64"}

def finish(source, root, expected_prepared):
    source, root = pathlib.Path(source), pathlib.Path(root)
    regular(root / "prepared.json", 4 << 20)
    require(digest(root / "prepared.json") == expected_prepared, "prepared receipt changed")
    state = decode((root / "prepared.json").read_bytes())
    source_ok(source)
    tools_ok()
    require(all(digest(pathlib.Path(state["dist"]) / name) == value
                for name, value in state["archives"].items()), "archive changed before OCI verification")
    context = root / "image-context"
    require(digest(context / "dist/github-actions-runner-job-linux-amd64") ==
            state["binaries"]["github-actions-runner-job"]["sha256"], "staged runner changed")
    require(digest(context / "Dockerfile") == state["dockerfile_sha256"] and
            digest(context / "cmd/github-actions-runner-job/entrypoint.sh") == state["entrypoint_sha256"],
            "staged recipe changed")
    image = verify_oci(root / "runner.oci.tar", {
        "usr/local/bin/github-actions-runner-job": state["binaries"]["github-actions-runner-job"]["sha256"],
        "usr/local/bin/github-actions-runner-job-entrypoint": state["entrypoint_sha256"]},
        state["archives"]["workflow-plugin-github-linux-amd64.tar.gz"])
    source_ok(source)
    custody = root / "custody"
    custody.mkdir()
    for name in ARCHIVES:
        shutil.copyfile(pathlib.Path(state["dist"]) / name, custody / name)
    shutil.copyfile(root / "runner.oci.tar", custody / "github-actions-runner-job-linux-amd64.oci.tar")
    expected_payloads = dict(state["archives"])
    expected_payloads["github-actions-runner-job-linux-amd64.oci.tar"] = image["export_sha256"]
    require(all(digest(custody / name) == value for name, value in expected_payloads.items()),
            "payload changed during custody copy")
    bundle = {"source_commit": SOURCE, "source_tree": TREE, "archives": state["archives"],
              "pilot_binaries": state["binaries"], "oci": image, "recipe_blobs": PINS}
    qualification = {"scope": "pilot-retained-build-logical/v1", "source_commit": SOURCE,
        "source_tree": TREE, "tools": state["tools"], "events_sha256": state["events_sha256"],
        "controller_sha": os.environ.get("WORKFLOW_SOURCE_SHA"),
        "run_id": os.environ.get("GITHUB_RUN_ID"), "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "workflow_ref": os.environ.get("WORKFLOW_SOURCE_REF"),
        "protected_ref": os.environ.get("GITHUB_REF_PROTECTED") == "true",
        "reference_archive_run": 48263501144,
        "reference_receipt_sha256": "c2804431923a8d343a47306a66a8ae56b094e9fe4fd7244c295ef1cf40d43518",
        "reference_is_current_payload": False, "custody": "not_attempted",
        "release_or_registry_publication": False, "oci": image}
    write_json(custody / "pilot-bundle.json", bundle)
    write_json(custody / "qualification.json", qualification)
    names = sorted(p.name for p in custody.iterdir())
    (custody / "checksums.txt").write_text("".join(digest(custody / name) + "  " + name + "\n" for name in names))
    require({p.name for p in custody.iterdir()} == ARCHIVES | {
        "github-actions-runner-job-linux-amd64.oci.tar", "pilot-bundle.json",
        "qualification.json", "checksums.txt"}, "unexpected custody asset")
    require(all(p.is_file() and not p.is_symlink() and 0 < p.stat().st_size <= MAX_FILE
                for p in custody.iterdir()), "invalid custody payload")
    source_ok(source)
    assets = {p.name: {"sha256": digest(p), "bytes": p.stat().st_size} for p in sorted(custody.iterdir())}
    require(all(assets[name]["sha256"] == value for name, value in expected_payloads.items()),
            "custody payload changed before receipt")
    print(json.dumps({"scope": "qualified-custody-directory/v1", "source": SOURCE,
                      "assets": assets, "oci": image}, sort_keys=True))
    return custody

if __name__ == "__main__":
    mode, source, root = sys.argv[1:4]
    if mode == "prepare":
        state = prepare(source, root)
        values = {"prepared_sha256": digest(pathlib.Path(root) / "prepared.json"),
                  "archive_sha256": state["archives"]["workflow-plugin-github-linux-amd64.tar.gz"],
                  "runner_sha256": state["binaries"]["github-actions-runner-job"]["sha256"]}
    elif mode == "finish":
        values = {"custody_dir": str(finish(source, root, sys.argv[4]))}
    else:
        raise ValueError("unknown mode")
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        for key, value in values.items():
            require("\n" not in value and "\r" not in value, "invalid step output")
            output.write(key + "=" + value + "\n")
