"""Keep selective verification conservative and exercise the real Git diff."""
import subprocess
import tempfile
import unittest
from pathlib import Path

import ci_matrix as ci


class MatrixTest(unittest.TestCase):
    def test_regular_shared_matrix_covers_every_module_without_isolated_duplicates(self):
        full = ci.plan(None)
        regular = ci.plan(["Cargo.lock"], regular=True)
        self.assertEqual(regular["providers"], full["providers"])
        self.assertEqual({row["name"] for row in regular["recipes"]},
                         {"core", "combined", "peers", "external", "docker", "kubernetes", "containerd"})
        covered = {name for row in regular["recipes"] for name in row["modules"].split(",")}
        self.assertTrue(ci.MODULES <= covered)
        paths = ["platform/modules/async-queue/tests/server.rs"]
        self.assertEqual(ci.plan(paths, regular=True), ci.plan(paths))

    def test_unknown_paths_and_shared_changes_run_everything(self):
        for path in ["platform/modules/unknown/src/x", "platform/control-plane/core/x",
                     "platform/libs/scheduler/x", ".github/workflows/ci.yml",
                     "platform/modules/async-queue/module.properties"]:
            with self.subTest(path=path):
                self.assertEqual(ci.plan([path, "platform/modules/offload/src/x"]), ci.plan(None))
        self.assertEqual(ci.plan([]), ci.plan(None))

    def test_docs_and_combined_changes(self):
        self.assertFalse(any(ci.plan(["README.md", "docs/note.md"]).values()))
        self.assertEqual(ci.plan(["docs/note.md", "platform/modules/offload/src/x"]),
                         ci.plan(["platform/modules/offload/src/x"]))
        self.assertEqual(ci.plan(["docs/fixture.json"]), ci.plan(None))

    def test_git_includes_both_sides_of_a_rename_and_handles_unavailable_base(self):
        with tempfile.TemporaryDirectory() as work:
            def git(*args):
                subprocess.run(["git", "-c", "user.name=CI", "-c", "user.email=ci@example.org",
                                *args], cwd=work, check=True)
            git("init", "-q")
            old = "platform/modules/offload/src/old file"
            new = "platform/modules/async-queue/src/new\nfile"
            for name in (old, new):
                (Path(work) / name).parent.mkdir(parents=True)
            (Path(work) / old).write_text("unchanged")
            git("add", ".")
            git("commit", "-qm", "base")
            git("mv", old, new)
            git("commit", "-qm", "rename")
            self.assertCountEqual(ci.changed_paths("HEAD^", work), [old, new])
            self.assertIsNone(ci.changed_paths("", work))
            self.assertIsNone(ci.changed_paths("missing", work))

    def test_every_module_has_recipe_and_provider_coverage(self):
        full = ci.plan(None)
        self.assertEqual(len(full["recipes"]), 11)
        self.assertEqual(len(full["providers"]), 3)
        for descriptor in Path("platform/modules").glob("*/module.properties"):
            module = descriptor.parent.name
            selection = ci.plan([f"platform/modules/{module}/src/lib.rs"])
            self.assertTrue(any(module in row["modules"].split(",") for row in selection["recipes"]), module)
            self.assertTrue(selection["providers"], module)

    def test_provider_tests_and_assembly_are_both_covered(self):
        for module, expected in {
            "offload": {"Docker"}, "containerd-deployment-provider": {"containerd"},
            "autoscaler": {"Kubernetes", "Docker"},
            "async-queue": {"Kubernetes", "Docker", "containerd"},
        }.items():
            result = ci.plan([f"platform/modules/{module}/tests/server.rs"])
            self.assertEqual({row["provider"] for row in result["providers"]}, expected)
        combined = ci.plan(["platform/modules/offload/api/mod.rs",
                            "platform/modules/k8s-deployment-provider/src/lib.rs"])
        self.assertEqual({row["name"] for row in combined["recipes"]}, {"offload", "peers", "kubernetes"})
        self.assertEqual({row["provider"] for row in combined["providers"]}, {"Docker", "Kubernetes"})

    def test_api_cli_and_shared_inputs(self):
        for path in ["api/schema", "cli/command", "tests/handler"]:
            with self.subTest(path=path):
                self.assertEqual(ci.plan(["platform/modules/async-queue/" + path]),
                                 ci.plan(["platform/modules/async-queue/src/file"]))
        for shared in ["platform/libs/scheduler/api/change", "platform/control-plane/core/api/file",
                       "platform/modules/async-queue/module.properties"]:
            self.assertEqual(ci.plan([shared]), ci.plan(None))

    def test_release_checks_are_read_only(self):
        workflow = Path(".github/workflows/ci.yml").read_text()
        self.assertIn("tags: ['v*']", workflow)
        self.assertIn("contents: read", workflow)
        self.assertNotIn("docker push", workflow)
        self.assertNotIn("contents: write", workflow)
        self.assertIn("cargo test --locked --workspace", workflow)
        cli = Path(".github/workflows/cli-api.yml").read_text()
        self.assertIn("github.event_name", cli)
        self.assertNotIn("contents: write", cli)


class JobScopeTest(unittest.TestCase):
    def test_scopes_and_shared_inputs(self):
        app = "platform/control-plane/app/tests/"
        module = "platform/modules/async-queue/tests/server.rs"
        for scope, paths in [
            ("docs", ["docs/ROADMAP.md"]), ("app", [app + "http_pool_lifecycle.rs", "README.md"]),
            ("modules", [module]), ("full", [app + "support/http_pool_fixture.rs"]),
            ("full", [app + "catalog_restart.rs"]), ("full", [module, "Cargo.lock"]),
            ("full", ["docs/examples/run.md"]), ("full", None), ("full", []),
        ]:
            with self.subTest(paths=paths):
                self.assertEqual(ci.scope(paths), scope)
        self.assertEqual(ci.scope([module, app + "api_connection_limit.rs"]), "modules")
        self.assertEqual(ci.plan([module, app + "api_connection_limit.rs"]), ci.plan([module]))
        self.assertEqual(ci.plan([app + "api_connection_limit.rs"])["providers"], [])

    def test_gate_requires_exact_results(self):
        import json
        import os
        import yaml
        jobs = yaml.safe_load(Path(".github/workflows/ci.yml").read_text())["jobs"]
        gate = jobs["required"]
        self.assertEqual(set(gate["needs"]), set(jobs) - {"required"})
        self.assertIn("test-core-image-local.sh", str(jobs["selected-modules"]))
        self.assertIn("check_one_shot.py", str(jobs["providers"]))
        for mode, active in {"docs": [], "reused": [], "app": ["core"],
                             "modules": ["core", "architecture", "selected-modules", "cli-api", "providers"],
                             "full": list(gate["needs"])}.items():
            planned = {name: {"result": "success" if name in active or name == "plan" else "skipped"}
                       for name in gate["needs"]}
            def check(outcomes):
                env = dict(os.environ, JOB_RESULTS=json.dumps(outcomes), SCOPE=mode)
                return subprocess.run(["bash", "-e", "-c", gate["steps"][0]["run"]],
                                      env=env, capture_output=True).returncode == 0
            self.assertTrue(check(planned), mode)
            for name in ("plan", *active):
                for result in ("cancelled", "skipped", "failure"):
                    self.assertFalse(check({**planned, name: {"result": result}}))
            self.assertFalse(check({k: v for k, v in planned.items() if k != "core"}))


class DockerOneShotTest(unittest.TestCase):
    def test_java_diagnostic_input_and_historical_default(self):
        import json
        import os
        import sys

        for enabled, payload, expected in [
            ("1", {"iterations": 500000, "working_set_bytes": 4096, "seed": 7}, 3141142004419441389),
            ("0", {"iterations": 0, "working_set_bytes": 0, "seed": 42}, 42),
        ]:
            result = subprocess.check_output([
                sys.executable, "-B", "-c",
                "import json, check_managed_one_shot_v2 as probe; "
                "print(json.dumps([probe.PAYLOAD, probe.EXPECTED_OUTPUT]))",
            ], cwd="tools/java-oracles/recipe-producer",
                env=dict(os.environ, NANOFAAS_ONE_SHOT_JAVA_INPUT=enabled))
            self.assertEqual(json.loads(result), [payload, expected])


    def test_both_profiles_run_the_epochs_and_the_assembled_server(self):
        import hashlib
        import json
        from unittest.mock import patch
        import yaml

        jobs = yaml.safe_load(Path(".github/workflows/ci.yml").read_text())["jobs"]
        steps = jobs["providers"]["steps"]
        workflow = yaml.safe_load(Path(".github/workflows/ci.yml").read_text())
        self.assertIn("github.event_name == 'pull_request'", workflow["env"]["REGULAR_CI"])
        self.assertIn("github.ref == 'refs/heads/main'", workflow["env"]["REGULAR_CI"])
        self.assertIn("github.event_name == 'push'", workflow["env"]["REGULAR_CI"])
        self.assertTrue(any(step.get("if") == "matrix.provider == 'Docker' && env.REGULAR_CI != 'true'"
                            and "python3 scripts/check_one_shot.py" in step.get("run", "")
                            for step in steps))
        catalog = next(step for step in steps if step.get("with", {}).get("repository")
                       == "Nanofaas/nanofaas-functions")
        self.assertRegex(catalog["with"]["ref"], r"^[a-f0-9]{40}$")
        self.assertTrue(catalog["with"]["submodules"])
        import tomllib
        workspace = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]
        self.assertIn(catalog["with"]["path"], workspace["exclude"])
        self.assertTrue(catalog["with"]["submodules"])
        self.assertFalse(catalog["with"]["persist-credentials"])
        self.assertEqual(catalog["if"], "matrix.provider == 'Docker' && env.REGULAR_CI != 'true'")
        for step in steps[steps.index(catalog):]:
            self.assertIn("env.REGULAR_CI != 'true'", step["if"])
        self.assertIn("python3 scripts/prepare.py one-shot-workload/rust", str(steps))
        self.assertIn("docker build -t nanofaas-one-shot-workload .", str(steps))
        import check_one_shot

        minimal = yaml.safe_load(Path("recipes/cli-offload.yaml").read_text())["controlPlane"]["modules"]
        self.assertNotIn("sync-queue", minimal)
        expected = [minimal, [*minimal, "sync-queue"]]
        default = yaml.safe_load(Path("recipes/docker-one-shot.yaml").read_text())
        self.assertEqual(default["controlPlane"]["modules"], minimal)
        tested, built, invoked = [], {}, []
        packaged, probes = {}, []
        workload = Path("diagnostic.tar")

        def run(args, **kwargs):
            if args[0] == "cargo":
                tested.append(args[args.index("--features") + 1].split(","))
                self.assertIn("--no-default-features", args)
                self.assertIn("docker_one_shot_prepares_and_activates_from_http", args)
                self.assertIn("docker_one_shot_arms_activates_and_disarms_scheduled_v2", args)
                return subprocess.CompletedProcess(args, 0, "test result: ok. 2 passed; 0 failed")
            if args[0] == "./gradlew":
                recipe = yaml.safe_load(Path(args[2].split("=", 1)[1]).read_text())
                root = Path(args[3].split("=", 1)[1])
                output = root / "server"
                output.mkdir(parents=True)
                built[recipe["name"]] = recipe["controlPlane"]["modules"]
                (root / "distribution.json").write_text(json.dumps({
                    "components": [{"kind": "control-plane", "artifact": "server"}]}))
                (output / "nanofaas-control-plane").write_bytes(b"binary")
                (output / "artifact-manifest.json").write_text(json.dumps({
                    "binarySha256": hashlib.sha256(b"binary").hexdigest(),
                    "effectiveModules": built[recipe["name"]] + extra}))
            elif args[1] == "scripts/package-control-plane-image.sh":
                self.assertEqual(args[2], "/var/run/docker.sock")
                packaged[args[4]] = args[3]
            elif args[1] == "scripts/test-offload-preview-native.sh":
                self.assertEqual(args[2], "/var/run/docker.sock")
                self.assertEqual(args[4], workload)
                self.assertEqual(kwargs["env"]["NANOFAAS_ONE_SHOT_JAVA_INPUT"], "1")
                self.assertTrue(kwargs["check"])
                probes.append((packaged[args[3]], args[5]))
            else:
                self.assertEqual(args[:3], ["sh", "scripts/test-docker-native.sh", "/var/run/docker.sock"])
                invoked.append(args[3])

        extra = []
        with patch("check_one_shot.subprocess.run", side_effect=run):
            check_one_shot.main(workload)
        self.assertEqual(tested, expected)
        self.assertEqual(list(built.values()), expected)
        self.assertEqual(len(set(invoked)), 2)
        self.assertEqual(probes, [(binary.parent, mode) for binary in invoked
                                  for mode in ("manual", "scheduled", "mesh-forward")])

        extra = ["sync-queue"]
        with patch("check_one_shot.subprocess.run", side_effect=run):
            with self.assertRaisesRegex(RuntimeError, "Expected"):
                check_one_shot.main(workload)
        self.assertEqual(len(invoked), 2)

        incomplete = subprocess.CompletedProcess([], 0, "test result: ok. 1 passed; 0 failed")
        with patch("check_one_shot.subprocess.run", return_value=incomplete):
            with self.assertRaisesRegex(RuntimeError, "Both manual and scheduled"):
                check_one_shot.main(workload)


if __name__ == "__main__":
    unittest.main()
