#!/usr/bin/env python3
"""Synthetic only: stubs Git/Go metadata and the already-qualified OCI byte verifier."""
import base64
import gzip
import hashlib
import importlib.util
import io
import json
import pathlib
import subprocess
import sys
import tarfile
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("transfer_review", HERE / "pilot_transfer_review.py")
T = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(T)
M = T.library()
MOD, VER = "example.org/public-fixture", "v1.2.3"
SUM = "h1:" + base64.b64encode(b"x" * 32).decode()
CONTROLLER, RUN = "c" * 40, "42"

def encoded(value):
    return M.encoded(value)

def build_metadata(name):
    return {
        "GoVersion": "go1.27.4", "Path": T.BINARIES[name],
        "Main": {"Path": T.ROOT, "Version": "v1.0.38-0.20261209084159-40a11e72b290", "Sum": "", "Replace": None},
        "Deps": [{"Path": MOD, "Version": VER, "Sum": SUM, "Replace": None}],
        "Settings": [{"Key": key, "Value": value} for key, value in {
            "GOOS": "linux", "GOARCH": "amd64", "CGO_ENABLED": "0", "vcs": "git",
            "vcs.revision": M.SOURCE, "vcs.modified": "false",
            "vcs.time": "2026-12-09T08:41:59Z", "-ldflags": "public fixture flags"}.items()],
    }

def fake_quiet(args, cwd=None):
    if args[:3] == ["git", "rev-parse", "--verify"]:
        return b"cccccccccccccccccccccccccccccccccccccccc\n"
    if args[:3] == ["git", "merge-base", "--is-ancestor"]:
        return b""
    if args == ["go", "version"]:
        return b"go version go1.27.4 linux/amd64\n"
    if args[:4] == ["go", "version", "-m", "-json"]:
        return encoded(build_metadata(pathlib.Path(args[4]).name))
    raise AssertionError("unexpected metadata command")

def source_fixture(root):
    source = root / "source"
    source.mkdir()
    for name in T.STATIC:
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(("public fixture " + name + "\n").encode())
    plugin = {"name": "public-fixture", "version": "0.0.0", "downloads": [
        {"url": "https://example.invalid/download/v0.0.0/github-linux-amd64.tar.gz"}]}
    contract = {"version": "v0.0.0", "protocol_version": "public-fixture"}
    for name, value in zip(T.GENERATED, (plugin, contract)):
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(encoded(value))
    (source / "go.mod").write_text("module " + T.ROOT + "\n\ngo 1.26.9\nrequire (\n\t" + MOD + " " + VER + "\n)\n")
    (source / "go.sum").write_text(MOD + " " + VER + " " + SUM + "\n")
    entry = source / "cmd/github-actions-runner-job/entrypoint.sh"
    entry.parent.mkdir(parents=True)
    entry.write_bytes(b"public entrypoint fixture\n")
    return source

def archive_entries(source):
    entries = [(name, ("inert binary " + name).encode(), "file") for name in T.BINARIES]
    entries += [(name, (source / name).read_bytes(), "file") for name in T.STATIC]
    plugin = M.decode((source / "plugin.json").read_bytes())
    plugin["version"] = "1.2.3-review"
    plugin["downloads"][0]["url"] = plugin["downloads"][0]["url"].replace("v0.0.0", "v1.2.3-review")
    contract = M.decode((source / T.GENERATED[1]).read_bytes())
    contract["version"] = "v1.2.3-review"
    entries += [(name, encoded(value), "file") for name, value in zip(T.GENERATED, (plugin, contract))]
    return entries

def tar_data(entries):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, data, kind in entries:
            item = tarfile.TarInfo(name)
            item.mode = 0o755 if name in T.BINARIES else 0o644
            if kind == "private-owner":
                item.uname = "private-fixture"
            if kind == "symlink":
                item.type, item.linkname = tarfile.SYMTYPE, "private-fixture"
            else:
                item.size = len(data)
            archive.addfile(item, io.BytesIO(data) if item.isfile() else None)
    return output.getvalue()

def oci_config():
    return {
        "architecture": "amd64", "os": "linux",
        "config": {"User": "runner", "WorkingDir": "/workspace",
                   "Entrypoint": ["/usr/local/bin/github-actions-runner-job-entrypoint"],
                   "Env": [key + "=" + value for key, value in T.PUBLIC_ENV.items()],
                   "Labels": {"org.opencontainers.image.revision": M.SOURCE,
                              "io.gocodealone.pilot.archive-sha256": "a" * 64,
                              "io.gocodealone.pilot.runner-sha256": "b" * 64}},
        "rootfs": {"type": "layers", "diff_ids": []},
        "history": [{"created": "2026-12-09T00:00:00Z", "created_by": "RUN public fixture",
                     "comment": "buildkit.dockerfile.v0", "empty_layer": False}],
    }

def oci_file(path, config):
    data = encoded(config)
    digest = hashlib.sha256(data).hexdigest()
    path.write_bytes(tar_data([("blobs/sha256/" + digest, data, "file")]))
    return "sha256:" + digest

def custody_fixture(root):
    source = source_fixture(root)
    custody = root / "custody"
    custody.mkdir()
    entries = archive_entries(source)
    primary = custody / T.PRIMARY
    primary.write_bytes(gzip.compress(tar_data(entries), mtime=0))
    (custody / "github-linux-amd64.tar.gz").write_bytes(b"excluded CLI fixture\n")
    (custody / "checksums.txt").write_bytes(b"OLD SIX-FILE CHECKSUM LIST MUST NOT BE REUSED\n")
    config_digest = oci_file(custody / T.IMAGE, oci_config())
    verification = {"config_digest": config_digest, "export_sha256": M.digest(custody / T.IMAGE),
                    "manifest_digest": "sha256:" + "d" * 64, "index_sha256": "e" * 64,
                    "attestations": 0, "platform": "linux/amd64"}
    payloads = {name: data for name, data, _ in entries if name in T.BINARIES}
    bundle = {
        "source_commit": M.SOURCE, "source_tree": M.TREE, "recipe_blobs": M.PINS,
        "archives": {name: M.digest(custody / name) for name in M.ARCHIVES},
        "pilot_binaries": {name: {"sha256": hashlib.sha256(payloads[name]).hexdigest(),
                                   "bytes": len(payloads[name])}
                           for name in ("github-runner-provider", "github-actions-runner-job")},
        "oci": verification,
    }
    qualification = {
        "scope": "pilot-retained-build-logical/v1", "source_commit": M.SOURCE,
        "source_tree": M.TREE, "tools": {"go": "go version go1.27.4 linux/amd64", "goreleaser": "2.20.5"},
        "events_sha256": "f" * 64, "controller_sha": CONTROLLER, "run_id": RUN,
        "run_attempt": "1",
        "workflow_ref": "GoCodeAlone/workflow-plugin-github/.github/workflows/pilot-retained-build.yml@refs/heads/main",
        "protected_ref": True, "reference_archive_run": 987654321,
        "reference_receipt_sha256": "1" * 64, "reference_is_current_payload": False,
        "custody": "not_attempted", "release_or_registry_publication": False, "oci": verification,
    }
    (custody / "pilot-bundle.json").write_bytes(encoded(bundle))
    (custody / "qualification.json").write_bytes(encoded(qualification))
    return source, custody, verification

class MetadataTests(unittest.TestCase):
    def test_build_info_is_bounded_public_metadata(self):
        with patch.object(T, "quiet", side_effect=fake_quiet):
            result = T.build_info("github-runner-provider", pathlib.Path("github-runner-provider"),
                                  {MOD: VER}, {(MOD, VER): SUM}, M)
        self.assertEqual(result["dependencies"][0]["path"], MOD)
        self.assertEqual(result["replacements"], [])
        self.assertNotIn("public fixture flags", json.dumps(result))

    def test_build_info_refuses_unknown_private_or_malformed_data(self):
        for case in ("module", "version", "replacement", "sum", "duplicate", "vcs",
                     "modified", "setting", "credential", "malformed"):
            with self.subTest(case=case):
                value = build_metadata("github-runner-provider")
                if case == "module": value["Deps"][0]["Path"] = "private.invalid/hidden"
                if case == "version": value["Deps"][0]["Version"] = "v99.0.0"
                if case == "replacement": value["Deps"][0]["Replace"] = {"Path": "/private/fixture"}
                if case == "sum": value["Deps"][0]["Sum"] = "h1:wrong"
                if case == "duplicate": value["Deps"].append(value["Deps"][0])
                if case == "vcs": value["Settings"][4]["Value"] = "0" * 40
                if case == "modified": value["Settings"][5]["Value"] = "true"
                if case == "setting": value["Settings"].append({"Key": "PRIVATE_FIELD", "Value": "inert"})
                if case == "credential": value["Settings"][-1]["Value"] = "token=INERT_REFUSAL_FIXTURE"
                data = b"{broken" if case == "malformed" else encoded(value)
                with patch.object(T, "quiet", return_value=data), self.assertRaises(ValueError):
                    T.build_info("github-runner-provider", pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, M)

    def test_all_selected_metadata_keeps_the_existing_positive_contract(self):
        for binary in T.BINARIES:
            with self.subTest(binary=binary), patch.object(T, "quiet", return_value=encoded(build_metadata(binary))):
                result = T.build_info(binary, pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, M)
            self.assertEqual(result["main_version"], "v1.0.38-0.20261209084159-40a11e72b290")
            self.assertEqual(result["vcs"]["revision"], M.SOURCE)
            self.assertFalse(result["vcs"]["modified"])

    def test_frozen_module_version_rejects_wrong_base_time_revision_and_dirty_values(self):
        versions = (
            "(devel)", "v1.0.37",
            "v1.0.39-0.20261209084159-40a11e72b290",
            "v1.0.38-0.20261209084200-40a11e72b290",
            "v1.0.38-0.20261209084159-" + "b" * 12,
            "v1.0.38-0.20261209084159-40a11e72b290+dirty",
            "v1.0.38-0.20261209084159-40a11e72b290+incompatible",
        )
        for binary in T.BINARIES:
            for version in versions:
                value = build_metadata(binary)
                value["Main"]["Version"] = version
                with self.subTest(binary=binary, version=version), patch.object(T, "_PHASE", "plugin-metadata"), \
                        patch.object(T, "quiet", return_value=encoded(value)):
                    with self.assertRaises(ValueError) as caught:
                        T.build_info(binary, pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, M)
                    self.assertEqual(T.refusal_record(caught.exception),
                                     {"scope": "pilot-transfer-refusal/v1", "phase": "plugin-metadata",
                                      "reason": "main-module-version"})

    def test_sealed_version_does_not_replace_exact_source_time_or_clean_checks(self):
        for key, text, reason in (
                ("vcs.revision", "b" * 40, "identity-revision"),
                ("vcs.time", "2026-12-09T08:42:00Z", "vcs-time-value"),
                ("vcs.modified", "true", "identity-clean")):
            value = build_metadata("workflow-plugin-github")
            for row in value["Settings"]:
                if row["Key"] == key:
                    row["Value"] = text
            with self.subTest(key=key), patch.object(T, "_PHASE", "plugin-metadata"), \
                    patch.object(T, "quiet", return_value=encoded(value)):
                with self.assertRaises(ValueError) as caught:
                    T.build_info("workflow-plugin-github", pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, M)
                self.assertEqual(T.refusal_record(caught.exception),
                                 {"scope": "pilot-transfer-refusal/v1", "phase": "plugin-metadata", "reason": reason})
        changed_source = SimpleNamespace(SOURCE="b" * 40)
        with patch.object(T, "_PHASE", "plugin-metadata"), patch.object(T, "quiet") as quiet:
            with self.assertRaises(ValueError) as caught:
                T.build_info("workflow-plugin-github", pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, changed_source)
            self.assertEqual(T.refusal_record(caught.exception),
                             {"scope": "pilot-transfer-refusal/v1", "phase": "plugin-metadata",
                              "reason": "source-identity"})
            quiet.assert_not_called()

    def test_remaining_metadata_predicates_have_fixed_non_disclosing_codes(self):
        marker = "INERT_METADATA_VALUE_DO_NOT_ECHO"
        def setting(value, key, text):
            for row in value["Settings"]:
                if row["Key"] == key:
                    row["Value"] = text
                    return
            raise AssertionError("fixture setting absent")

        cases = (
            ("package", lambda v: v.update(Path=marker), "main-package"),
            ("main-shape", lambda v: v.update(Main=None), "main-module-shape"),
            ("main-fields", lambda v: v["Main"].update(Unknown=marker), "main-module-shape"),
            ("main-path", lambda v: v["Main"].update(Path=marker), "main-module-path"),
            ("main-version", lambda v: v["Main"].update(Version=marker), "main-module-version"),
            ("vcs-derived-version", lambda v: v["Main"].update(Version="v1.2.4-0.20261209000000-" + "a" * 12),
             "main-module-version"),
            ("main-sum", lambda v: v["Main"].update(Sum=marker), "main-module-sum"),
            ("main-replace", lambda v: v["Main"].update(Replace={}), "main-module-replacement"),
            ("deps-type", lambda v: v.update(Deps=None), "dependency-inventory"),
            ("deps-empty", lambda v: v.update(Deps=[]), "dependency-inventory"),
            ("deps-limit", lambda v: v.update(Deps=[v["Deps"][0]] * 1025), "dependency-inventory"),
            ("dep-shape", lambda v: v.update(Deps=[None]), "dependency-shape"),
            ("dep-fields", lambda v: v["Deps"][0].update(Unknown=marker), "dependency-shape"),
            ("settings-type", lambda v: v.update(Settings=None), "settings-inventory"),
            ("settings-limit", lambda v: v.update(Settings=[v["Settings"][0]] * 65), "settings-inventory"),
            ("setting-shape", lambda v: v["Settings"].append(None), "setting-shape"),
            ("setting-fields", lambda v: v["Settings"][0].update(Unknown=marker), "setting-shape"),
            ("credential-marker", lambda v: setting(v, "-ldflags", "token=" + marker), "setting-credential"),
            ("os", lambda v: setting(v, "GOOS", marker), "identity-os"),
            ("arch", lambda v: setting(v, "GOARCH", marker), "identity-arch"),
            ("cgo", lambda v: setting(v, "CGO_ENABLED", marker), "identity-cgo"),
            ("vcs", lambda v: setting(v, "vcs", marker), "identity-vcs"),
            ("revision", lambda v: setting(v, "vcs.revision", marker), "identity-revision"),
            ("clean", lambda v: setting(v, "vcs.modified", marker), "identity-clean"),
            ("time-shape", lambda v: setting(v, "vcs.time", marker), "vcs-time-shape"),
            ("time-value", lambda v: setting(v, "vcs.time", "2026-13-09T00:00:00Z"), "vcs-time-value"),
        )
        for label, change, reason in cases:
            value = build_metadata("workflow-plugin-github")
            change(value)
            with self.subTest(case=label), patch.object(T, "_PHASE", "plugin-metadata"), \
                    patch.object(T, "quiet", return_value=encoded(value)):
                with self.assertRaises(ValueError) as caught:
                    T.build_info("workflow-plugin-github", pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, M)
                record = T.refusal_record(caught.exception)
                self.assertEqual(record,
                                 {"scope": "pilot-transfer-refusal/v1", "phase": "plugin-metadata", "reason": reason})
                self.assertNotIn(marker, json.dumps(record))

    def test_metadata_duplicate_or_invalid_json_is_a_fixed_refusal(self):
        marker = "INERT_METADATA_VALUE_DO_NOT_ECHO"
        for raw in (b'{"Main":null,"Main":null}', ('{"Main":"' + marker).encode()):
            with self.subTest(raw_length=len(raw)), patch.object(T, "_PHASE", "plugin-metadata"), \
                    patch.object(T, "quiet", return_value=raw):
                with self.assertRaises(ValueError) as caught:
                    T.build_info("workflow-plugin-github", pathlib.Path("unused"), {MOD: VER}, {(MOD, VER): SUM}, M)
                record = T.refusal_record(caught.exception)
                self.assertEqual(record,
                                 {"scope": "pilot-transfer-refusal/v1", "phase": "plugin-metadata",
                                  "reason": "malformed-json"})
                self.assertNotIn(marker, json.dumps(record))

class ArchiveTests(unittest.TestCase):
    def test_regular_inventory_and_frozen_generated_metadata(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            source = source_fixture(root)
            path = root / "primary.tgz"
            path.write_bytes(gzip.compress(tar_data(archive_entries(source)), mtime=0))
            binaries = root / "bin"
            binaries.mkdir()
            members, selected, version = T.archive_inventory(path, binaries, source, M)
            self.assertEqual({x["path"] for x in members}, T.EXPECTED)
            self.assertEqual(set(selected), set(T.BINARIES))
            self.assertEqual(version, "1.2.3-review")

    def test_unknown_linked_duplicate_changed_or_private_members_refused(self):
        for case in ("unknown", "missing", "symlink", "duplicate", "static", "generated", "traversal", "trailing", "owner"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as temp:
                root = pathlib.Path(temp)
                source = source_fixture(root)
                entries = archive_entries(source)
                if case == "owner": entries[0] = (entries[0][0], entries[0][1], "private-owner")
                if case == "unknown": entries.append(("private-config.json", b"{}", "file"))
                if case == "missing": entries.pop()
                if case == "symlink": entries[0] = (entries[0][0], b"", "symlink")
                if case == "duplicate": entries.append(entries[0])
                if case == "static": entries = [(n, b"changed" if n == "README.md" else d, k) for n, d, k in entries]
                if case == "generated":
                    entries = [(n, encoded({"version": "1.2.3-review", "private": "INERT"}) if n == "plugin.json" else d, k) for n, d, k in entries]
                if case == "traversal": entries.append(("../private-fixture", b"x", "file"))
                path = root / "primary.tgz"
                decoded = tar_data(entries) + (b"PRIVATE_TRAILING_FIXTURE" if case == "trailing" else b"")
                path.write_bytes(gzip.compress(decoded, mtime=0))
                binaries = root / "bin"
                binaries.mkdir()
                with self.assertRaises(ValueError):
                    T.archive_inventory(path, binaries, source, M)

class OCITests(unittest.TestCase):
    def test_config_inventory_withholds_values(self):
        with tempfile.TemporaryDirectory() as temp:
            path = pathlib.Path(temp) / "image.tar"
            digest = oci_file(path, oci_config())
            result = T.oci_inventory(path, digest, M)
            self.assertEqual(result["environment_keys"], sorted(T.PUBLIC_ENV))
            text = json.dumps(result)
            self.assertNotIn("RUN public fixture", text)
            self.assertNotIn(T.PUBLIC_ENV["PATH"], text)

    def test_unknown_private_or_malformed_config_refused(self):
        for case in ("env", "env-value", "env-duplicate", "runtime", "label", "history",
                     "history-field", "history-author", "rootfs", "timestamp"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as temp:
                value = oci_config()
                if case == "env": value["config"]["Env"].append("PRIVATE_TOKEN=INERT")
                if case == "env-value": value["config"]["Env"][0] = "PATH=private-fixture"
                if case == "env-duplicate": value["config"]["Env"].append(value["config"]["Env"][0])
                if case == "runtime": value["config"]["OnBuild"] = ["private-fixture"]
                if case == "label": value["config"]["Labels"]["private.label"] = "inert"
                if case == "history": value["history"][0]["created_by"] = "Authorization: Bearer INERT"
                if case == "history-field": value["history"][0]["private"] = "inert"
                if case == "history-author": value["history"][0]["author"] = "private-fixture"
                if case == "rootfs": value["rootfs"]["private"] = "inert"
                if case == "timestamp": value["created"] = "private-fixture"
                path = pathlib.Path(temp) / "image.tar"
                digest = oci_file(path, value)
                with self.assertRaises(ValueError):
                    T.oci_inventory(path, digest, M)

class AssemblyTests(unittest.TestCase):
    def run_fixture(self, source, custody, output, verification, **kwargs):
        bundle = kwargs.get("bundle", M.digest(custody / "pilot-bundle.json"))
        qualifier = kwargs.get("qualifier", M.digest(custody / "qualification.json"))
        run = kwargs.get("run", RUN)
        with patch.object(T, "library", return_value=M), patch.object(T, "source_ok"), \
                patch.object(T, "quiet", side_effect=fake_quiet), \
                patch.object(T.shutil, "disk_usage", return_value=SimpleNamespace(free=kwargs.get("free", 8 << 30))), \
                patch.object(M, "verify_oci", return_value=verification):
            return T.assemble(str(source), str(custody), str(output), bundle, qualifier, CONTROLLER, run)

    def test_four_fresh_files_and_no_historical_receipt_or_checksum_reuse(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            source, custody, verification = custody_fixture(root)
            output = root / "transfer"
            result = self.run_fixture(source, custody, output, verification)
            self.assertEqual(set(result["files"]), {T.PRIMARY, T.IMAGE, "transfer-review.json", "checksums.txt"})
            manifest = M.decode((output / "transfer-review.json").read_bytes())
            text = json.dumps(manifest)
            self.assertFalse(manifest["disclosure_approved"])
            self.assertFalse(manifest["upload_attempted"])
            self.assertEqual(set(manifest["binaries"]), set(T.BINARIES))
            self.assertNotIn("reference_receipt_sha256", text)
            self.assertNotIn("987654321", text)
            checks = (output / "checksums.txt").read_text()
            self.assertNotIn("OLD SIX-FILE", checks)
            self.assertEqual(len(checks.splitlines()), 3)
            for line in checks.splitlines():
                digest, name = line.split()
                self.assertEqual(M.digest(output / name), digest)

    def test_failed_binding_symlink_or_changed_input_never_creates_transfer(self):
        for case in ("bundle-hash", "run", "unknown-receipt", "private-input", "changed", "symlink", "oci", "disk"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as temp:
                root = pathlib.Path(temp)
                source, custody, verification = custody_fixture(root)
                kwargs = {}
                if case == "disk": kwargs["free"] = (8 << 30) - 1
                if case == "bundle-hash": kwargs["bundle"] = "0" * 64
                if case == "run": kwargs["run"] = "43"
                if case == "unknown-receipt":
                    path = custody / "qualification.json"
                    value = M.decode(path.read_bytes())
                    value["private"] = "inert"
                    path.write_bytes(encoded(value))
                if case == "private-input": (custody / "private.txt").write_bytes(b"inert")
                if case == "changed": (custody / T.PRIMARY).write_bytes(b"changed")
                if case == "symlink":
                    path = custody / T.IMAGE
                    path.rename(root / "original-image")
                    path.symlink_to(root / "original-image")
                if case == "oci": verification = dict(verification, manifest_digest="sha256:" + "0" * 64)
                output = root / "transfer"
                with self.assertRaises(ValueError):
                    self.run_fixture(source, custody, output, verification, **kwargs)
                self.assertFalse(output.exists())

    def test_final_copy_drift_is_failure_and_owned_partial_output_is_removed(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            source, custody, verification = custody_fixture(root)
            output = root / "result"
            original_copy = T.shutil.copyfileobj
            def changed_copy(src, dst, length=0):
                original_copy(src, dst, length)
                if isinstance(dst.name, str) and pathlib.Path(dst.name).parent == output:
                    dst.write(b"copy drift")
            with patch.object(T.shutil, "copyfileobj", side_effect=changed_copy):
                with self.assertRaisesRegex(ValueError, "final copy drift"):
                    self.run_fixture(source, custody, output, verification)
            self.assertFalse(output.exists())

    def test_existing_output_is_preserved(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            source, custody, verification = custody_fixture(root)
            output = root / "transfer"
            output.mkdir()
            marker = output / "keep"
            marker.write_bytes(b"owned existing work")
            with self.assertRaises(ValueError):
                self.run_fixture(source, custody, output, verification)
            self.assertEqual(marker.read_bytes(), b"owned existing work")

    def test_cli_refusal_does_not_echo_input(self):
        value = "INERT_CREDENTIAL_FIXTURE_DO_NOT_ECHO"
        result = subprocess.run(
            [sys.executable, str(HERE / "pilot_transfer_review.py"), *([value] * 7)],
            capture_output=True, timeout=5,
        )
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout), {
            "scope": "pilot-transfer-refusal/v1", "phase": "binding", "reason": "check-refused"})
        self.assertEqual(result.stderr, b"")
        self.assertNotIn(value.encode(), result.stdout + result.stderr)


class RefusalDiagnosticsTests(unittest.TestCase):
    def test_exception_values_are_never_reported(self):
        marker = "INERT_PRIVATE_PATH_OR_CREDENTIAL_DO_NOT_ECHO"
        cases = (
            (T.Refusal("tool-failed", marker), "tool-failed"),
            (ValueError(marker), "check-refused"),
            (TypeError(marker), "malformed-input"),
            (FileNotFoundError(marker), "missing-input-or-tool"),
            (PermissionError(marker), "io-denied"),
            (json.JSONDecodeError(marker, marker, 0), "malformed-json"),
            (RuntimeError(marker), "unexpected-error"),
            (T.Refusal(marker, marker), "unexpected-error"),
        )
        for error, reason in cases:
            with self.subTest(reason=reason), patch.object(T, "_PHASE", "plugin-metadata"):
                record = T.refusal_record(error)
                self.assertEqual(record, {"scope": "pilot-transfer-refusal/v1",
                                          "phase": "plugin-metadata", "reason": reason})
                self.assertNotIn(marker, json.dumps(record))
        with patch.object(T, "_PHASE", marker):
            self.assertEqual(T.refusal_record(ValueError(marker))["phase"], "startup")

    def test_known_check_records_fixed_reason_without_changing_valueerror_contract(self):
        with patch.object(T, "_PHASE", "modules"):
            with self.assertRaisesRegex(ValueError, "unknown module or version") as caught:
                T.need(False, "unknown module or version")
            self.assertEqual(T.refusal_record(caught.exception),
                             {"scope": "pilot-transfer-refusal/v1", "phase": "modules",
                              "reason": "module-not-approved"})
        self.assertLessEqual(set(T.CHECK_CODES.values()), T.REASONS)

    def test_argument_refusal_is_fixed_and_nonzero(self):
        result = subprocess.run([sys.executable, str(HERE / "pilot_transfer_review.py")],
                                capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr, b"")
        self.assertEqual(json.loads(result.stdout),
                         {"scope": "pilot-transfer-refusal/v1", "phase": "startup",
                          "reason": "invalid-arguments"})

    def test_workflow_forwarder_emits_only_allowed_enums(self):
        workflow = (HERE.parent / ".github/workflows/pilot-retained-build.yml").read_text()
        marker = "            python3 - \"$summary\" <<'PY_REFUSAL'\n"
        body = workflow.split(marker, 1)[1].split("          PY_REFUSAL\n", 1)[0]
        body = "\n".join(line[10:] for line in body.splitlines()) + "\n"
        marker = "INERT_PRIVATE_PATH_OR_CREDENTIAL_DO_NOT_ECHO"
        valid = {"scope": "pilot-transfer-refusal/v1", "phase": "tools", "reason": "tool-failed"}
        cases = (
            (encoded(valid), "tools", "tool-failed"),
            (encoded(dict(valid, phase=marker)), "unavailable", "diagnostic-unavailable"),
            (encoded(dict(valid, reason=marker)), "unavailable", "diagnostic-unavailable"),
            (encoded(dict(valid, raw_stderr=marker)), "unavailable", "diagnostic-unavailable"),
            (b'{"scope":"pilot-transfer-refusal/v1","phase":"tools","phase":"tools","reason":"tool-failed"}',
             "unavailable", "diagnostic-unavailable"),
            (b"{broken", "unavailable", "diagnostic-unavailable"),
            (b"x" * 4097, "unavailable", "diagnostic-unavailable"),
        )
        cases += tuple(
            (encoded(dict(valid, phase="plugin-metadata", reason=reason)), "plugin-metadata", reason)
            for reason in sorted(T.REASONS)
        )
        for data, phase, reason in cases:
            with self.subTest(phase=phase, reason=reason), tempfile.TemporaryDirectory() as temp:
                path = pathlib.Path(temp) / "refusal.json"
                path.write_bytes(data)
                result = subprocess.run([sys.executable, "-", str(path)], input=body.encode(),
                                        capture_output=True, timeout=5)
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stdout, b"")
                self.assertEqual(result.stderr,
                                 ("same-run transfer inspection refused phase=" + phase +
                                  " reason=" + reason + "\n").encode())
                self.assertNotIn(marker.encode(), result.stdout + result.stderr)

if __name__ == "__main__":
    unittest.main()
