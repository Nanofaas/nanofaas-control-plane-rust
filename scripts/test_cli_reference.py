"""Regression tests for the Java reference accepted by the Rust CLI probe."""

import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from textwrap import dedent
from types import SimpleNamespace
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

    def test_checkout_tracks_java_repository_identity(self):
        workflow = SCRIPT.parents[1] / ".github/workflows/cli-api.yml"
        steps = yaml.safe_load(workflow.read_text())["jobs"]["cli-api"]["steps"]
        resolve = next(s for s in steps if s.get("id") == "java")
        checkout = next(s["with"] for s in steps if s.get("with", {}).get("path") == "target/java-reference")
        self.assertEqual(checkout["repository"], "${{ steps.java.outputs.repository }}")
        self.assertEqual(checkout["ref"], "${{ steps.java.outputs.sha }}")
        # Run the real resolver without credentials or network access.
        mock = dedent("""\
            gh() {
              case "$1 $2" in
                "api repositories/1141798325") printf '%s\\t%s\\n' "$ID" "$REPO" ;;
                "api repositories/1141798325/commits/main") echo "$MAIN" ;;
                *) return 1 ;;
              esac
            }
        """)
        before = "Nanofaas/" + "nanofaas"
        after = "Nanofaas/nanofaas-control-plane-java"
        pin = probe.JAVA_COMMIT
        for repo, identity, event, requested, expected in [
            (before, "1141798325", "pull_request", pin, pin),
            (after, "1141798325", "schedule", "", "a" * 40),
            (after, "1141798325", "workflow_dispatch", pin, pin),
            (before, "999", "schedule", "", None),
            ("another/java", "1141798325", "pull_request", pin, None),
            (after, "1141798325", "pull_request", "", None),
            (after, "1141798325", "push", "main", None),
        ]:
            with self.subTest(repo=repo, event=event, requested=requested), tempfile.TemporaryDirectory() as work:
                output = Path(work) / "output"
                result = subprocess.run(
                    ["bash", "-eo", "pipefail", "-c", mock + resolve["run"]],
                    env=dict(ID=identity, REPO=repo, MAIN="a" * 40, EVENT=event,
                             PINNED_JAVA_SHA=requested, GITHUB_OUTPUT=str(output)),
                    capture_output=True, text=True,
                )
                if expected:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertCountEqual(output.read_text().splitlines(),
                                          [f"repository={repo}", f"sha={expected}"])
                else:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertFalse(output.exists())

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

    def test_document_drift_outside_the_listed_differences_fails(self):
        source = SCRIPT.resolve().parents[1] / "platform/control-plane/core/http/api/openapi/core.json"
        rust = json.loads(source.read_text())
        java = json.loads(source.read_text())
        properties = java["components"]["schemas"]
        for schema in ("InvocationResponse", "ExecutionStatus"):
            properties[schema]["properties"]["headers"]["description"] = "Java text"
        probe.verify_document("core", java, rust)

        def change(document, path, value):
            for key in path[:-1]:
                document = document[key]
            if value is None:
                del document[path[-1]]
            else:
                document[path[-1]] = value

        spec = ["components", "schemas", "FunctionSpec"]
        for path, value in [
            ([*spec, "required"], ["name"]),
            ([*spec, "properties", "image", "type"], "integer"),
            ([*spec, "properties", "queueSize", "description"], "Another promise"),
            ([*spec, "properties", "queueSize", "description"], None),
            (["x-unreviewed"], {"a": 1}),
        ]:
            with self.subTest(path=path, value=value):
                changed = json.loads(json.dumps(rust))
                change(changed, path, value)
                with self.assertRaisesRegex(AssertionError, "OpenAPI drift at /" + path[0]):
                    probe.verify_document("core", java, changed)
        with self.assertRaisesRegex(AssertionError, "no longer differ"):
            probe.verify_document("core", rust, rust)

    def test_provider_replicas_route_placement(self):
        replicas = "/v1/functions/{name}/replicas"
        provider = "container-deployment-provider"
        routes = {"get": {}, "put": {}}
        expected = {"core": {"paths": {}}, "deployment-provider": {"paths": {replicas: routes}}}
        oracle = SimpleNamespace(
            MODULES={"cli-core": set(), "cli-admin": {"async-queue", "sync-queue", "runtime-config"},
                     "cli-offload": {provider}},
            load_documents=lambda: expected,
            route_keys=lambda documents: {
                (method.upper(), path) for doc in documents.values()
                for path, methods in doc["paths"].items() for method in methods
            },
            selected_documents=lambda recipe, documents: {
                key: value for key, value in documents.items()
                if key == "core" or recipe == "cli-offload"
            },
            verify_route_matrix=lambda documents: None,
        )
        for misplaced in (True, False):
            with self.subTest(misplaced=misplaced), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                source = root / "platform/control-plane/core/http/api"
                core = source / "openapi/core.json"
                core.parent.mkdir(parents=True)
                core.write_text(json.dumps({"paths": {replicas: routes} if misplaced else {}}))
                if misplaced:
                    fragment = root / "platform/modules/managed-deployment/openapi/managed-deployment-provider.json"
                    fragment.parent.mkdir(parents=True)
                    fragment.write_text(json.dumps({"paths": {}}))
                script = root / "scripts" / SCRIPT.name
                args = argparse.Namespace(java_root=root, bin_root=root / "bin",
                                          expected_java_sha=probe.JAVA_COMMIT)
                recipe = "cli-core" if misplaced else "cli-offload"
                with (patch.object(probe, "load_oracle", return_value=oracle),
                      patch.object(probe, "__file__", str(script))):
                    with self.assertRaisesRegex(AssertionError, f"{recipe}.*GET {replicas}.*PUT {replicas}"):
                        probe.run(args)

    def test_removed_java_route_fails_real_probe(self):
        rust_core = SCRIPT.resolve().parents[1] / "platform/control-plane/core/http/api/openapi/core.json"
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

                def selected_documents(recipe, documents):
                    return documents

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

            clean = subprocess.CompletedProcess(args=[], returncode=0, stdout="")
            with patch.object(probe.subprocess, "run", side_effect=[revision, clean]):
                with self.assertRaisesRegex(AssertionError, r"OpenAPI drift.*Java is missing.*GET /v1/functions"):
                    probe.run(args)


if __name__ == "__main__":
    unittest.main()
