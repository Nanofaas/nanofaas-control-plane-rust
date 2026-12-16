"""Keep selective verification conservative and exercise the real Git diff."""
import subprocess
import tempfile
import unittest
from pathlib import Path

import ci_matrix as ci


class MatrixTest(unittest.TestCase):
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
