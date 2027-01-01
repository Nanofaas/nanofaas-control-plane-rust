"""Audit a full source checkout. --peer optionally compares two independent inventories."""
import argparse
import json
from pathlib import Path
import re
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = Path("docs/architecture/components.json")
MODULES = Path("platform/modules")
CORE = Path("platform/control-plane/core")
LIBS = Path("platform/libs")


def descriptors(root):
    modules = {}
    for file in sorted((root / MODULES).glob("*/module.properties")):
        fields = dict(line.split("=", 1) for line in file.read_text().splitlines()
                      if line and not line.startswith("#"))
        if fields["id"] != file.parent.name:
            raise ValueError(f"{file}: id differs from directory")
        modules[file.parent.name] = fields
    return modules


def cycles(edges):
    done = set()

    def visit(owner, parents):
        if owner in parents:
            raise ValueError("dependency cycle " + " -> ".join((*parents, owner)))
        if owner not in done:
            for dep in edges.get(owner, ()):
                visit(dep, (*parents, owner))
            done.add(owner)

    for name in edges:
        visit(name, ())


def production_files(directory, language):
    extension = "*.rs" if language == "rust" else "*.java"
    for file in directory.rglob(extension):
        # A checkout under /tmp/tests must behave like any other checkout.
        parts = file.relative_to(directory).parts[:-1]
        if not any(p in {"test", "tests", "testFixtures", "build"} or p.endswith("Test") for p in parts):
            yield file


def java_contract_only(path):
    # These Gradle projects either export a shared contract or deliberately
    # export no types. Their contract tests are still mandatory.
    build = path / "api/build.gradle"
    if not build.is_file():
        return False
    if path.name in {"async-queue", "forecasting-wasm"}:
        return "apiClassesDir" in build.read_text()
    return path.name in {"container-deployment-provider", "containerd-deployment-provider",
                         "k8s-deployment-provider"} and "api project(':deployment-provider-api')" in build.read_text()


def check_owner(path, kind, language):
    cli = path / "cli"
    if kind == "library" and (cli.exists() or (path / "cli.properties").exists()):
        raise ValueError(f"{path}: library cannot own a CLI")
    if kind == "server-only":
        if (any(cli.rglob("*.rs")) or any(cli.rglob("*.java")) or (path / "cli.properties").exists()
                or (path / "tests/cli.rs").exists() or (path / "tests/cli").exists()):
            raise ValueError(f"{path}: cli=false forbids CLI sources, registrations and tests")
        guide = cli / "README.md"
        if not guide.is_file() or not guide.read_text().strip():
            raise ValueError(f"{path}: missing server-only CLI guide")

    required = ["src"] if kind == "application" else ["src", "api", "tests"]
    if kind in {"mandatory", "optional", "shared"}:
        required.append("cli")
    suffix = ".rs" if language == "rust" else ".java"
    for part in required:
        if part == "tests":
            if not any((path / part).rglob("*" + suffix)):
                raise ValueError(f"{path}: missing tests sources")
        elif not any(production_files(path / part, language)):
            if part == "api" and language == "java" and java_contract_only(path):
                continue
            raise ValueError(f"{path}: missing {part} sources")
    if (kind, path.name) in {("mandatory", "http"), ("shared", "managed-deployment")}:
        return
    for part in ("api", "src"):
        for file in production_files(path / part, language):
            source = file.read_text()
            if language == "rust":
                # Inline test modules can run local mock servers.
                source = re.sub(r"(?ms)^#\[cfg\(test\)]\s+mod \w+\s*\{.*?^}", "", source)
                route = r'\bRouter::(?:new|default)\b|\.(?:route|nest)(?:_service)?\s*\(\s*"/'
            else:
                route = r"@(?:[\w.]+\.)?(?:Get|Put|Post|Delete|Patch|Request)Mapping\b|\bRouterFunctions\."
            if re.search(route, source):
                raise ValueError(f"{file}: declare routes in http")
            if kind == "library" and re.search(r"picocli\.|Usage: nanofaas |pub const COMMAND:", source):
                raise ValueError(f"{file}: library cannot register commands")
    if language == "java":
        build = path / "build.gradle"
        if build.exists() and "composeControlPlaneOpenApi" in build.read_text():
            raise ValueError(f"{build}: OpenAPI belongs to http")


def check_commands(owner, commands, language):
    source = "\n".join(f.read_text() for f in production_files(owner / "cli", language))
    for command in commands:
        if command == "invoke:429":
            found = "X-Queue-Reject-Reason" in source
        elif language == "java":
            leaf = re.escape(command.split()[-1])
            found = re.search(r'@Command\s*\(\s*name\s*=\s*"' + leaf + '"', source)
        else:
            found = re.search(r'(?:Usage: nanofaas |const (?:OPERATION|COMMAND): &str = ")'
                              + re.escape(command) + r'(?=["\s])', source)
        if not found:
            raise ValueError(f"{owner}: no CLI contribution for {command}")


def check_api_contract(owner, language):
    if language == "java":
        build = "http.gradle" if owner.name == "managed-deployment" else "api/build.gradle"
        tested = (owner / build).is_file() and any(
            (owner / "api/src/test/java").rglob("*Test.java"))
    else:
        tested = (owner / "tests/api.rs").is_file()
    if not tested:
        raise ValueError(f"{owner}: missing API contract or contract tests")


def check_module(owner, language, commands, fields):
    if fields.get("cli") != str(bool(commands)).lower():
        raise ValueError(f"{owner}: CLI contribution differs")
    if language == "java":
        registration = owner / "cli.properties"
        if registration.is_file() != bool(commands):
            raise ValueError(f"{owner}: CLI registration differs")
        if commands:
            key, _, name = registration.read_text().strip().partition("=")
            source = owner / "cli/src/main/java" / (name.replace(".", "/") + ".java")
            if key not in {"command", "extension"} or not source.is_file():
                raise ValueError(f"{owner}: CLI registration does not resolve in this module")
    else:
        features = tomllib.loads((owner / "Cargo.toml").read_text())["features"]
        if ("cli" in features) != bool(commands):
            raise ValueError(f"{owner}: Cargo CLI feature differs")
        if "server" not in features or not (owner / "tests/server.rs").is_file():
            raise ValueError(f"{owner}: missing server tests or server feature")


def check_selection(modules):
    strong = {}
    for name, fields in modules.items():
        for key in ("requires.strong", "requires.weak", "requires.oneOf", "conflicts"):
            refs = set(fields[key].split(",")) if fields[key] else set()
            invalid = (refs - modules.keys()) | (refs & {name})
            if invalid:
                raise ValueError(f"{name}: invalid {key} references {sorted(invalid)}")
            if key == "requires.strong":
                strong[name] = refs
            if key == "conflicts":
                for other in refs:
                    if name not in modules[other]["conflicts"].split(","):
                        raise ValueError(f"{name}: asymmetric conflict with {other}")
    cycles(strong)


def check(root, peer=None):
    language = "rust" if (root / "Cargo.toml").exists() else "java"
    model = json.loads((root / INVENTORY).read_text())
    actual = descriptors(root)
    if actual.keys() != model["optional"].keys():
        raise ValueError(f"optional inventory differs: {actual.keys() ^ model['optional'].keys()}")
    if peer and (model != json.loads((peer / INVENTORY).read_text()) or actual != descriptors(peer)):
        raise ValueError("peer inventory or selection contract differs")
    for path in [*model["applications"].values(), *("tools/" + n for n in model["tools"][language])]:
        if not (root / path).is_dir():
            raise ValueError(f"missing application or tool {path}")
    for app in model["applications"].values():
        check_owner(root / app, "application", language)
    names = set()
    for kind, group in (("mandatory", CORE), ("optional", MODULES), ("libraries", LIBS)):
        entries = model[kind]
        if group == MODULES:
            entries = entries | model["shared"]
        if group == LIBS:
            entries = {name: [] for name, langs in entries.items() if language in langs}
        observed = {p.name for p in (root / group).iterdir() if (p / "src").is_dir() and
                    any((p / "src").rglob("*.rs" if language == "rust" else "*.java"))}
        if observed != entries.keys():
            raise ValueError(f"{group}: unexpected or missing {observed ^ entries.keys()}")
        for name, commands in entries.items():
            owner = root / group / name
            role = "library" if group == LIBS else kind
            if group == MODULES and name in model["shared"]:
                role = "shared"
            check_owner(owner, "server-only" if group == MODULES and not commands else role, language)
            if group != LIBS:
                check_api_contract(owner, language)
            if commands:
                check_commands(owner, commands, language)
                if language == "java":
                    tested = any((owner / "cli/src/test/java").rglob("*Test.java"))
                else:
                    tested = (owner / "tests/cli.rs").is_file() or any((owner / "tests/cli").rglob("*.rs"))
                if not tested:
                    raise ValueError(f"{owner}: missing CLI tests")
            if role != "optional" and (owner / "module.properties").exists():
                raise ValueError(f"{owner}: only optional modules can be selected")
            if role == "optional":
                check_module(owner, language, commands, actual[name])
            for command in commands:
                if command in names:
                    raise ValueError(f"duplicate command {command}")
                names.add(command)
    check_selection(actual)
    if language == "rust":
        workspace = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]
        for path in [*workspace["members"], *(str(MODULES / key) for key in actual)]:
            data = tomllib.loads((root / path / "Cargo.toml").read_text())
            if path == model["applications"]["control-plane"] and data["features"]["default"]:
                raise ValueError("core must start with no optional features")
            if path.startswith("platform/libs/") or path == "clients/cli":
                for dep in data.get("dependencies", {}).values():
                    if isinstance(dep, dict) and "path" in dep:
                        target = (root / path / dep["path"]).resolve().relative_to(root)
                        if not target.is_relative_to(LIBS) and "api" not in target.parts:
                            raise ValueError(f"{path}: implementation dependency {target}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peer", type=Path)
    try:
        check(ROOT, parser.parse_args().peer)
    except (ValueError, KeyError, OSError) as exc:
        sys.exit(str(exc))
    print("Component ownership and selection verified")
