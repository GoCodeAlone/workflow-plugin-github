#!/usr/bin/env python3
"""Exercise the actual inline admission guard only; never checkout or run tools."""
import os
import pathlib
import shutil
import subprocess
import unittest

WORKFLOW = pathlib.Path(__file__).resolve().parents[2] / ".github/workflows/archive-proof.yml"
REFERENCE = "GoCodeAlone/workflow-plugin-github/.github/workflows/archive-proof.yml@refs/heads/main"
START = "      - name: Admit canonical manual request before setup\n"
END = "      - uses: actions/checkout@"
MARKER = "__fixture_df__"

def read_guard():
    source = WORKFLOW.read_text()
    if source.count(START) != 1:
        raise AssertionError("missing unique manual admission step")
    block = source.split(START, 1)[1].split(END, 1)[0].splitlines()
    if not block or block[0] != "        run: |":
        raise AssertionError("unexpected admission source boundary")
    lines = []
    for line in block[1:]:
        if line and not line.startswith("          "):
            raise AssertionError("unexpected admission indentation")
        lines.append(line[10:] if line else "")
    return "\n".join(lines) + "\n"

class ManualAdmissionTests(unittest.TestCase):
    def test_source_refusals_before_setup(self):
        bash = shutil.which("bash")
        self.assertIsNotNone(bash, "existing Bash is required; do not skip admission controls")
        guard = read_guard()
        environment = {
            "PATH": os.defpath, "BASH_ENV": os.devnull, "ENV": os.devnull, "LC_ALL": "C",
            "GITHUB_EVENT_NAME": "workflow_dispatch",
            "GITHUB_REF": "refs/heads/main",
            "GITHUB_REF_PROTECTED": "true",
            "GITHUB_REPOSITORY": "GoCodeAlone/workflow-plugin-github",
            "REPOSITORY_ID": "1166334892", "REPOSITORY_PRIVATE": "false",
            "GITHUB_RUN_ATTEMPT": "1", "EXPECTED_SOURCE_SHA": "a" * 40,
            "GITHUB_SHA": "a" * 40, "WORKFLOW_SOURCE_SHA": "a" * 40,
            "WORKFLOW_SOURCE_REF": REFERENCE, "RUNNER_TEMP": "/inert-fixture",
            "FIXTURE_FREE_KIB": str(8 * 1024 * 1024),
        }
        controls = [
            ("canonical_first_attempt", {}, True, True),
            ("wrong_event", {"GITHUB_EVENT_NAME": "push"}, False, False),
            ("wrong_branch", {"GITHUB_REF": "refs/heads/topic"}, False, False),
            ("unprotected_ref", {"GITHUB_REF_PROTECTED": "false"}, False, False),
            ("missing_protected_ref", {"GITHUB_REF_PROTECTED": None}, False, False),
            ("tag_ref", {"GITHUB_REF": "refs/tags/v0.0.0-pilot.1"}, False, False),
            ("wrong_repository", {"GITHUB_REPOSITORY": "example/fixture"}, False, False),
            ("wrong_repository_id", {"REPOSITORY_ID": "1"}, False, False),
            ("private_repository", {"REPOSITORY_PRIVATE": "true"}, False, False),
            ("missing_privacy", {"REPOSITORY_PRIVATE": ""}, False, False),
            ("rerun", {"GITHUB_RUN_ATTEMPT": "2"}, False, False),
            ("missing_sha", {"EXPECTED_SOURCE_SHA": ""}, False, False),
            ("short_sha", {"EXPECTED_SOURCE_SHA": "a" * 39}, False, False),
            ("uppercase_sha", {"EXPECTED_SOURCE_SHA": "A" * 40}, False, False),
            ("malformed_sha", {"EXPECTED_SOURCE_SHA": "not-a-commit"}, False, False),
            ("event_sha_mismatch", {"GITHUB_SHA": "b" * 40}, False, False),
            ("workflow_sha_mismatch", {"WORKFLOW_SOURCE_SHA": "b" * 40}, False, False),
            ("topic_workflow", {"WORKFLOW_SOURCE_REF": REFERENCE.replace("refs/heads/main", "refs/heads/topic")}, False, False),
            ("different_workflow", {"WORKFLOW_SOURCE_REF": REFERENCE.replace("archive-proof.yml", "ci.yml")}, False, False),
            ("low_disk", {"FIXTURE_FREE_KIB": str(8 * 1024 * 1024 - 1)}, False, True),
            ("malformed_disk", {"FIXTURE_FREE_KIB": "unknown"}, False, True),
        ]
        preamble = """df() {
    printf '__fixture_df__\\n' >&2
    printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n'
    printf 'fixture 20000000 1 %s 1%% /inert-fixture\\n' "$FIXTURE_FREE_KIB"
}
"""
        for name, changes, accepted, reached_disk in controls:
            with self.subTest(name=name):
                result = subprocess.run(
                    [bash, "--noprofile", "--norc", "-c", preamble + guard],
                    env={key: value for key, value in dict(environment, **changes).items() if value is not None}, capture_output=True,
                    text=True, timeout=5)
                self.assertEqual(result.returncode == 0, accepted, result.stderr)
                self.assertEqual(MARKER in result.stderr, reached_disk)
                self.assertEqual(result.stdout, "")

if __name__ == "__main__":
    unittest.main()
