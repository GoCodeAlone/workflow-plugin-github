#!/usr/bin/env python3
"""Inert standard-library controls. Never invokes Go, Docker, a binary, or network."""
import contextlib
import gzip
import hashlib
import importlib.util
import io
import json
import os
import pathlib
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

HERE = pathlib.Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("retained", HERE / "pilot_retained_build.py")
M = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(M)
RUNNER = b"inert runner fixture\n"
ENTRY = b"#!/bin/sh\nexit 0\n"
PROVIDER = b"inert provider fixture\n"
RPATH = "usr/local/bin/github-actions-runner-job"
EPATH = "usr/local/bin/github-actions-runner-job-entrypoint"
PRIMARY = "workflow-plugin-github-linux-amd64.tar.gz"

def sha(data):
    return hashlib.sha256(data).hexdigest()

def tar_bytes(entries):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, data, kind in entries:
            info = tarfile.TarInfo(name)
            info.mode, info.mtime = 0o755, 0
            if kind == "symlink":
                info.type, info.linkname = tarfile.SYMTYPE, "/unapproved"
            elif kind == "dir":
                info.type = tarfile.DIRTYPE
            else:
                info.size = len(data)
            archive.addfile(info, io.BytesIO(data) if info.isfile() else None)
    return output.getvalue()

def archive_fixture(root, duplicate=False):
    source, work = root / "source", root / "work"
    source.mkdir()
    for name in M.PINS:
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(ENTRY if name.endswith("entrypoint.sh") else b"inert recipe\n")
    dist = work / "matrix-owned" / "dist"
    dist.mkdir(parents=True)
    primary = [("github-runner-provider", PROVIDER, "file"),
               ("github-actions-runner-job", RUNNER, "file")]
    if duplicate:
        primary.append(primary[-1])
    (dist / PRIMARY).write_bytes(gzip.compress(tar_bytes(primary), mtime=0))
    (dist / "github-linux-amd64.tar.gz").write_bytes(
        gzip.compress(tar_bytes([("github", b"inert cli\n", "file")]), mtime=0))
    (dist / "checksums.txt").write_text("".join(
        M.digest(dist / name) + "  " + name + "\n" for name in sorted(M.ARCHIVES)))
    (work / "events.jsonl").write_bytes(b"".join(M.encoded(e) for e in (
        {"Action": "pass", "Test": M.TARGET},
        {"Action": "pass"})))
    return source, work, dist

def prepare(source, work):
    with patch.object(M, "source_ok"), patch.object(M, "tools_ok", return_value={"inert": True}), \
            patch.object(M, "inspect_binary"):
        return M.prepare(source, work)

def image(path, archive_sha, compressed=False, entries=None, changed=None,
          duplicate_outer=False, duplicate_json=False, wrong_diff=False,
          platform="amd64", attestation=False):
    blobs = {}
    def blob(raw, media):
        key = sha(raw)
        blobs["blobs/sha256/" + key] = raw
        return {"mediaType": media, "digest": "sha256:" + key, "size": len(raw)}
    entries = entries if entries is not None else [
        (RPATH, RUNNER, "file"), (EPATH, ENTRY, "file")]
    unpacked = tar_bytes(entries)
    layer = blob(gzip.compress(unpacked, mtime=0) if compressed else unpacked,
                 "application/vnd.oci.image.layer.v1.tar" + ("+gzip" if compressed else ""))
    config = {
        "os": "linux", "architecture": platform,
        "config": {"User": "runner",
                   "Entrypoint": ["/usr/local/bin/github-actions-runner-job-entrypoint"],
                   "Labels": {"org.opencontainers.image.revision": M.SOURCE,
                              "io.gocodealone.pilot.runner-sha256": sha(RUNNER),
                              "io.gocodealone.pilot.archive-sha256": archive_sha}},
        "rootfs": {"type": "layers", "diff_ids": ["sha256:" + ("0" * 64 if wrong_diff else sha(unpacked))]}}
    raw_config = M.encoded(config)
    if duplicate_json:
        raw_config = raw_config.rstrip()[:-1] + b',"os":"linux"}'
    config_desc = blob(raw_config, "application/vnd.oci.image.config.v1+json")
    manifest = {"schemaVersion": 2, "mediaType": M.MI,
                "config": config_desc, "layers": [layer]}
    runtime = blob(M.encoded(manifest), M.MI)
    runtime["platform"] = {"os": "linux", "architecture": platform}
    descriptors = [runtime]
    if attestation:
        statement = blob(b'{"inert":true}', "application/vnd.in-toto+json")
        empty = blob(b"{}", "application/vnd.oci.empty.v1+json")
        proof = {"schemaVersion": 2, "mediaType": M.MI, "artifactType": M.ATTEST,
                 "subject": runtime, "config": empty, "layers": [statement]}
        descriptors.append(blob(M.encoded(proof), M.MI))
    index = {"schemaVersion": 2, "manifests": descriptors}
    outer = [("oci-layout", b'{"imageLayoutVersion":"1.0.0"}', "file"),
             ("index.json", M.encoded(index), "file")]
    if changed:
        # Keep old descriptor so verification must detect the changed blob.
        key = "blobs/sha256/" + layer["digest"][7:]
        blobs[key] = changed
    outer.extend((name, raw, "file") for name, raw in blobs.items())
    if duplicate_outer:
        outer.append(outer[1])
    path.write_bytes(tar_bytes(outer))

class ArchiveControls(unittest.TestCase):
    def test_clean_archive_preparation(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, work, _ = archive_fixture(pathlib.Path(tmp))
            state = prepare(source, work)
            self.assertEqual(state["binaries"]["github-actions-runner-job"]["sha256"], sha(RUNNER))
            self.assertEqual((work / "image-context/dist/github-actions-runner-job-linux-amd64").read_bytes(), RUNNER)

    def test_archive_refusals(self):
        for failure in ("checksum", "duplicate-checksum", "duplicate-member", "malformed-events",
                        "skipped-test", "missing-test", "dirty-source"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                source, work, dist = archive_fixture(pathlib.Path(tmp), failure == "duplicate-member")
                if failure == "checksum":
                    (dist / PRIMARY).write_bytes(b"changed archive")
                if failure == "duplicate-checksum":
                    check = dist / "checksums.txt"
                    check.write_text(check.read_text() * 2)
                if failure == "malformed-events":
                    (work / "events.jsonl").write_text("{broken\n")
                if failure == "skipped-test":
                    with (work / "events.jsonl").open("ab") as stream:
                        stream.write(M.encoded({"Action": "skip", "Test": M.TARGET}))
                if failure == "missing-test":
                    (work / "events.jsonl").write_bytes(M.encoded({"Action": "pass"}))
                with patch.object(M, "source_ok", side_effect=ValueError("source drift")
                                  if failure == "dirty-source" else None), \
                        patch.object(M, "tools_ok", return_value={}), patch.object(M, "inspect_binary"):
                    with self.assertRaises(ValueError):
                        M.prepare(source, work)
                self.assertFalse((work / "prepared.json").exists())
                self.assertFalse((work / "custody").exists())

class OCIControls(unittest.TestCase):
    def test_clean_raw_gzip_and_attestation_exports(self):
        for compressed, attestation in ((False, False), (True, False), (True, True)):
            with self.subTest(compressed=compressed, attestation=attestation), tempfile.TemporaryDirectory() as tmp:
                path = pathlib.Path(tmp) / "image.tar"
                image(path, "a" * 64, compressed=compressed, attestation=attestation)
                receipt = M.verify_oci(path, {RPATH: sha(RUNNER), EPATH: sha(ENTRY)}, "a" * 64)
                self.assertEqual(receipt["platform"], "linux/amd64")
                self.assertEqual(receipt["export_sha256"], M.digest(path))
                self.assertEqual(receipt["attestations"], int(attestation))

    def test_export_refusals(self):
        cases = {
            "changed-blob": {"changed": b"changed"},
            "duplicate-outer": {"duplicate_outer": True},
            "duplicate-json": {"duplicate_json": True},
            "wrong-diff": {"wrong_diff": True},
            "wrong-platform": {"platform": "arm64"},
            "missing-runner": {"entries": [(EPATH, ENTRY, "file")]},
            "changed-runner": {"entries": [(RPATH, b"other bytes\n", "file"), (EPATH, ENTRY, "file")]},
            "linked-parent": {"entries": [("usr/local/bin", b"", "symlink"),
                                          (RPATH, RUNNER, "file"), (EPATH, ENTRY, "file")]},
            "duplicate-member": {"entries": [(RPATH, RUNNER, "file"), (RPATH, RUNNER, "file"),
                                             (EPATH, ENTRY, "file")]},
        }
        for name, change in cases.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                path = pathlib.Path(tmp) / "image.tar"
                image(path, "a" * 64, **change)
                with self.assertRaises(ValueError):
                    M.verify_oci(path, {RPATH: sha(RUNNER), EPATH: sha(ENTRY)}, "a" * 64)

    def test_wrong_archive_label(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "image.tar"
            image(path, "a" * 64)
            with self.assertRaisesRegex(ValueError, "labels"):
                M.verify_oci(path, {RPATH: sha(RUNNER), EPATH: sha(ENTRY)}, "b" * 64)

class CustodyControls(unittest.TestCase):
    def test_finished_set_contains_only_six_qualified_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, work, _ = archive_fixture(pathlib.Path(tmp))
            state = prepare(source, work)
            image(work / "runner.oci.tar", state["archives"][PRIMARY], compressed=True)
            with patch.object(M, "source_ok"), patch.object(M, "tools_ok"), \
                    contextlib.redirect_stdout(io.StringIO()):
                custody = M.finish(source, work, M.digest(work / "prepared.json"))
            self.assertEqual({p.name for p in custody.iterdir()}, M.ARCHIVES | {
                "github-actions-runner-job-linux-amd64.oci.tar", "pilot-bundle.json",
                "qualification.json", "checksums.txt"})
            receipt = M.decode((custody / "qualification.json").read_bytes())
            self.assertEqual(receipt["custody"], "not_attempted")
            self.assertFalse(receipt["reference_is_current_payload"])
            self.assertFalse(receipt["release_or_registry_publication"])
            for line in (custody / "checksums.txt").read_text().splitlines():
                value, name = line.split()
                self.assertEqual(M.digest(custody / name), value)

    def test_copy_drift_is_not_qualified(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, work, _ = archive_fixture(pathlib.Path(tmp))
            state = prepare(source, work)
            image(work / "runner.oci.tar", state["archives"][PRIMARY])
            original_copy = M.shutil.copyfile
            def changed_copy(source_path, destination):
                result = original_copy(source_path, destination)
                if pathlib.Path(destination).name.endswith(".oci.tar"):
                    pathlib.Path(destination).write_bytes(b"changed during copy\n")
                return result
            with patch.object(M, "source_ok"), patch.object(M, "tools_ok"), \
                    patch.object(M.shutil, "copyfile", side_effect=changed_copy):
                with self.assertRaisesRegex(ValueError, "custody copy"):
                    M.finish(source, work, M.digest(work / "prepared.json"))
            self.assertFalse((work / "custody/qualification.json").exists())

    def test_changed_prepared_archive_recipe_or_source_never_reaches_custody(self):
        for failure in ("receipt", "archive", "runner", "recipe", "source"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                source, work, dist = archive_fixture(pathlib.Path(tmp))
                state = prepare(source, work)
                expected = M.digest(work / "prepared.json")
                image(work / "runner.oci.tar", state["archives"][PRIMARY])
                if failure == "receipt":
                    (work / "prepared.json").write_bytes(b"{}\n")
                if failure == "archive":
                    (dist / PRIMARY).write_bytes(b"changed\n")
                if failure == "runner":
                    (work / "image-context/dist/github-actions-runner-job-linux-amd64").write_bytes(b"changed\n")
                if failure == "recipe":
                    (work / "image-context/Dockerfile").write_bytes(b"changed\n")
                with patch.object(M, "source_ok", side_effect=ValueError("source drift")
                                  if failure == "source" else None), patch.object(M, "tools_ok"):
                    with self.assertRaises(ValueError):
                        M.finish(source, work, expected)
                self.assertFalse((work / "custody").exists())

class WorkflowControls(unittest.TestCase):
    def test_first_guard_refuses_before_resources_and_setup(self):
        workflow = (HERE.parent / ".github/workflows/pilot-retained-build.yml").read_text()
        marker = "      - name: Admit canonical manual request before resources or setup\n        run: |\n"
        guard = workflow.split(marker, 1)[1].split("      - name: Require initial", 1)[0]
        guard = "\n".join(line[10:] for line in guard.splitlines()) + "\n"
        valid = {
            "PATH": os.defpath, "GITHUB_EVENT_NAME": "workflow_dispatch",
            "GITHUB_REF": "refs/heads/main", "GITHUB_REF_PROTECTED": "true",
            "GITHUB_REPOSITORY": "GoCodeAlone/workflow-plugin-github",
            "REPOSITORY_ID": "1166334892", "REPOSITORY_PRIVATE": "false",
            "GITHUB_RUN_ATTEMPT": "1", "EXPECTED_CONTROLLER_SHA": "a" * 40,
            "GITHUB_SHA": "a" * 40, "WORKFLOW_SOURCE_SHA": "a" * 40,
            "WORKFLOW_SOURCE_REF": "GoCodeAlone/workflow-plugin-github/.github/workflows/pilot-retained-build.yml@refs/heads/main"}
        cases = [None, ("GITHUB_REF_PROTECTED", "false"), ("GITHUB_REF_PROTECTED", None),
                 ("GITHUB_EVENT_NAME", "push"), ("GITHUB_REF", "refs/heads/topic"),
                 ("GITHUB_REPOSITORY", "elsewhere/fork"), ("REPOSITORY_ID", "0"),
                 ("REPOSITORY_PRIVATE", "true"), ("GITHUB_RUN_ATTEMPT", "2"),
                 ("EXPECTED_CONTROLLER_SHA", "wrong"), ("GITHUB_SHA", "b" * 40),
                 ("WORKFLOW_SOURCE_SHA", "c" * 40), ("WORKFLOW_SOURCE_REF", "wrong")]
        for change in cases:
            with self.subTest(change=change):
                env = dict(valid)
                if change:
                    key, value = change
                    if value is None:
                        env.pop(key)
                    else:
                        env[key] = value
                result = subprocess.run(["bash", "-c", guard], env=env, capture_output=True, timeout=3)
                self.assertEqual(result.returncode == 0, change is None)
        self.assertNotIn("actions/upload-artifact@", workflow)
        self.assertNotIn("contents: write", workflow)
        self.assertNotIn("packages:", workflow)
        self.assertNotIn("secrets.", workflow)
        self.assertNotIn("pull_request_target", workflow)
        self.assertNotIn("--push", workflow)
        self.assertNotIn("--load", workflow)
        self.assertIn("GONOPROXY: none", workflow)
        self.assertIn('GOVCS: "*:off"', workflow)
        self.assertLess(workflow.index("Verify actual OCI bytes"), workflow.index("Verify admission and source after build"))

if __name__ == "__main__":
    unittest.main()
