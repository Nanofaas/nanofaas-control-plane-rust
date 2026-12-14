"""Regression tests for the Java reference accepted by the Rust CLI probe."""

import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from textwrap import dedent
import unittest
from unittest.mock import patch

import yaml


SCRIPT = Path(__file__).with_name("verify-cli-api.py")
SPEC = importlib.util.spec_from_file_location("verify_cli_api", SCRIPT)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class CliReferenceTest(unittest.TestCase):
    def test_regular_ci_uses_the_local_java_reference(self):
        workflow = SCRIPT.parents[1] / ".github/workflows/ci.yml"
        jobs = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]
        pinned = jobs["cli-api"]["with"]["java-sha"]
        self.assertRegex(pinned, r"^[0-9a-f]{40}$")
        self.assertEqual(pinned, probe.JAVA_COMMIT)

    def test_reference_mismatch_and_explicit_sha(self):
        with self.assertRaisesRegex(RuntimeError, f"expected {'b' * 40}.*found {'a' * 40}"):
            probe.verify_reference("a" * 40, "b" * 40)
        self.assertIsNone(probe.verify_reference("b" * 40, "b" * 40))

    def test_cli_uses_pinned_sha_unless_explicitly_requested(self):
        command = [str(SCRIPT), "--java-root", "java", "--bin-root", "bin"]
        cases = (([], probe.JAVA_COMMIT), (["--expected-java-sha", "b" * 40], "b" * 40))
        for flag, expected in cases:
            with (
                self.subTest(flag=flag),
                patch.object(sys, "argv", command + flag),
                patch.object(probe, "run") as run,
            ):
                probe.main()
                self.assertEqual(run.call_args.args[0].expected_java_sha, expected)

    def test_removed_java_route_fails_real_probe(self):
        rust_core = SCRIPT.resolve().parents[1] / "platform/control-plane/app/src/openapi/core.json"
        java_document = json.loads(rust_core.read_text())
        del java_document["paths"]["/v1/functions"]["get"]

        with tempfile.TemporaryDirectory() as folder:
            java_root = Path(folder)
            (java_root / "scripts").mkdir()
            (java_root / "scripts" / SCRIPT.name).write_text(dedent("""\
                import json
                from pathlib import Path

                MODULES = {"cli-core": set()}

                def load_documents():
                    return {"core": json.loads(Path(__file__).with_name("core.json").read_text())}

                def route_keys(documents):
                    return {(method.upper(), path) for doc in documents.values()
                            for path, methods in doc["paths"].items() for method in methods}

                def verify_route_matrix(documents):
                    raise AssertionError("Java's own probe matrix is missing a source operation")
            """))
            (java_root / "scripts/core.json").write_text(json.dumps(java_document))
            args = argparse.Namespace(java_root=java_root, bin_root=java_root / "bin",
                                      expected_java_sha="b" * 40)
            revision = subprocess.CompletedProcess(args=[], returncode=0, stdout="b" * 40 + "\n")

            with patch.object(probe.subprocess, "run", return_value=revision):
                with self.assertRaisesRegex(AssertionError, r"OpenAPI drift.*Java is missing.*GET /v1/functions"):
                    probe.run(args)


if __name__ == "__main__":
    unittest.main()
