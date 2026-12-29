"""Check the inventory against real source trees and deliberately invalid fixtures."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from check_components import ROOT, check, check_commands, check_owner, cycles


class Components(unittest.TestCase):
    def test_inventory(self):
        check(ROOT)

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
