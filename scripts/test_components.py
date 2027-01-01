"""Check the inventory against real source trees and deliberately invalid fixtures."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from check_components import (
    ROOT, check, check_api_contract, check_commands, check_module, check_owner, check_selection, cycles,
)


class Components(unittest.TestCase):
    def test_inventory(self):
        check(ROOT)

    def test_tests_cannot_stand_in_for_production_sources(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            for name in ("src/main/java/Service.java", "api/src/test/java/OnlyTest.java",
                         "tests/java/ServiceTest.java", "cli/src/test/java/CommandTest.java"):
                file = path / name
                file.parent.mkdir(parents=True)
                file.touch()
            with self.assertRaisesRegex(ValueError, "missing api"):
                check_owner(path, "optional", "java")
            (path / "api/Contract.java").touch()
            with self.assertRaisesRegex(ValueError, "missing cli"):
                check_owner(path, "optional", "java")

    def test_server_only_requires_a_guide_and_rejects_nested_cli_tests(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            for part in ("src", "api", "tests", "cli"):
                (path / part).mkdir()
                if part != "cli":
                    (path / part / "mod.rs").touch()
            with self.assertRaisesRegex(ValueError, "guide"):
                check_owner(path, "server-only", "rust")
            (path / "cli/README.md").write_text("Select via server recipe")
            check_owner(path, "server-only", "rust")
            (path / "tests/cli").mkdir()
            (path / "tests/cli/contract.rs").touch()
            with self.assertRaisesRegex(ValueError, "cli=false"):
                check_owner(path, "server-only", "rust")

    def test_cli_detection_is_relative_to_its_owner(self):
        with TemporaryDirectory() as temp:
            owner = Path(temp) / "tests" / "module"
            (owner / "cli").mkdir(parents=True)
            (owner / "cli/Deploy.java").write_text('@Command(name = "deploy")')
            check_commands(owner, ["deploy"], "java")

    def test_cli_registration_must_resolve_inside_its_java_module(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            (path / "cli.properties").write_text("extension=sample.Deploy")
            with self.assertRaisesRegex(ValueError, "does not resolve"):
                check_module(path, "java", ["deploy"], {"cli": "true"})
            source = path / "cli/src/main/java/sample/Deploy.java"
            source.parent.mkdir(parents=True)
            source.touch()
            check_module(path, "java", ["deploy"], {"cli": "true"})

    def test_cargo_features_must_match_selection(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            manifest = path / "Cargo.toml"
            manifest.write_text("[features]\nserver = []\ncli = []")
            with self.assertRaisesRegex(ValueError, "CLI feature"):
                check_module(path, "rust", [], {"cli": "false"})
            manifest.write_text("[features]\nserver = []")
            with self.assertRaisesRegex(ValueError, "server test"):
                check_module(path, "rust", [], {"cli": "false"})
            (path / "tests").mkdir()
            (path / "tests/server.rs").touch()
            check_module(path, "rust", [], {"cli": "false"})

    def test_api_contract_requires_a_dedicated_test(self):
        with TemporaryDirectory() as temp:
            owner = Path(temp)
            for language in ("rust", "java"):
                with self.assertRaisesRegex(ValueError, "API contract"):
                    check_api_contract(owner, language)
            (owner / "tests").mkdir()
            (owner / "tests/api.rs").touch()
            check_api_contract(owner, "rust")
            api = owner / "api/src/test/java"
            api.mkdir(parents=True)
            (owner / "api/build.gradle").touch()
            (api / "ContractTest.java").touch()
            check_api_contract(owner, "java")

    def test_illegal_library_and_missing_contract(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            for part in ("src", "tests", "cli"):
                (path / part).mkdir()
                (path / part / "Example.java").touch()
            with self.assertRaisesRegex(ValueError, "library cannot own a CLI"):
                check_owner(path, "library", "java")
            with self.assertRaisesRegex(ValueError, "missing api"):
                check_owner(path, "optional", "java")
            (path / "api").mkdir()
            (path / "api/Contract.java").touch()
            check_owner(path, "optional", "java")
            (path / "src/Example.java").write_text('@GetMapping("/v1/example")')
            with self.assertRaisesRegex(ValueError, "declare routes"):
                check_owner(path, "optional", "java")
            (path / "src/Example.java").write_text("")
            (path / "build.gradle").write_text("tasks.named('composeControlPlaneOpenApi')")
            with self.assertRaisesRegex(ValueError, "OpenAPI"):
                check_owner(path, "optional", "java")

    def test_dependency_references_and_symmetric_conflicts(self):
        empty = {"requires.strong": "", "requires.weak": "", "requires.oneOf": "", "conflicts": ""}
        for key in empty:
            for name in ("missing", "a"):
                with self.assertRaisesRegex(ValueError, "invalid"):
                    check_selection({"a": {**empty, key: name}})
        a = {**empty, "conflicts": "b"}
        with self.assertRaisesRegex(ValueError, "asymmetric"):
            check_selection({"a": a, "b": empty})
        check_selection({"a": a, "b": {**empty, "conflicts": "a"}})

    def test_cycle(self):
        cycles({"scheduler": ["protocol"], "http": ["protocol"]})
        with self.assertRaisesRegex(ValueError, "cycle"):
            cycles({"scheduler": ["protocol"], "protocol": ["scheduler"]})

    def test_application_cannot_register_routes(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            (path / "src").mkdir()
            for language, name, statement in (
                ("java", "App.java", '@PostMapping("/oops")'),
                ("rust", "lib.rs", 'router.route("/oops", get(handler));'),
            ):
                file = path / "src" / name
                file.write_text(statement)
                with self.assertRaisesRegex(ValueError, "declare routes"):
                    check_owner(path, "application", language)
            file.write_text('#[cfg(test)]\nmod tests {\n    Router::new();\n}\n')
            check_owner(path, "application", "rust")
            file.write_text(file.read_text() + 'fn boot() { Router::new(); }')
            with self.assertRaisesRegex(ValueError, "declare routes"):
                check_owner(path, "application", "rust")

    def test_server_only_forbids_command_stubs(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            (path / "cli").mkdir()
            for lang, name in (("java", "Stub.java"), ("rust", "mod.rs")):
                stub = path / "cli" / name
                stub.touch()
                with self.assertRaisesRegex(ValueError, "cli=false"):
                    check_owner(path, "server-only", lang)
                stub.unlink()

    def test_command_must_belong_to_its_declared_owner(self):
        with TemporaryDirectory() as temp:
            owner = Path(temp)
            (owner / "cli").mkdir()
            (owner / "cli/Command.java").write_text('@Command(name = "deploy")')
            (owner / "cli/command.rs").write_text('pub const COMMAND: &str = "deploy";')
            for language in ("java", "rust"):
                check_commands(owner, ["deploy"], language)
                with self.assertRaisesRegex(ValueError, "no CLI contribution"):
                    check_commands(owner, ["invoke"], language)
