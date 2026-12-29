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


def check_owner(path, kind, language):
    required = ["src", "api", "tests"]
    if kind == "application":
        required = ["src"]
    elif kind == "library":
        if (path / "cli").exists() or (path / "cli.properties").exists():
            raise ValueError(f"{path}: library cannot own a CLI")
    elif kind == "server-only":
        cli = path / "cli"
        if not cli.is_dir() or any(cli.rglob("*.rs")) or any(cli.rglob("*.java")):
            raise ValueError(f"{path}: cli=false forbids CLI sources")
        if (path / "tests/cli.rs").exists() or (path / "cli.properties").exists():
            raise ValueError(f"{path}: cli=false forbids CLI registrations and tests")
    else:
        required.append("cli")
    suffix = ".rs" if language == "rust" else ".java"
    for part in required:
        if not any((path / part).rglob("*" + suffix)):
            raise ValueError(f"{path}: missing {part} sources")
    if kind == "mandatory" and path.name == "http":
        return
    for part in ("api", "src"):
        for file in (path / part).rglob("*" + suffix):
            if {"test", "tests"} & set(file.relative_to(path).parts):
                continue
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
    extension = "*.java" if language == "java" else "*.rs"
    files = (owner / "cli").rglob(extension)
    source = "\n".join(f.read_text() for f in files if "test" not in f.parts and "tests" not in f.parts)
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


def check(root, peer=None):
    language = "rust" if (root / "Cargo.toml").exists() else "java"
    model = json.loads((root / INVENTORY).read_text())
    actual = descriptors(root)
    if len(actual) != 13 or actual.keys() != model["optional"].keys():
        raise ValueError(f"optional inventory differs: {actual.keys() ^ model['optional'].keys()}")
    if peer and (model != json.loads((peer / INVENTORY).read_text()) or actual != descriptors(peer)):
        raise ValueError("peer inventory or selection contract differs")
    for path in [*model["applications"].values(), *("tools/" + n for n in model["tools"][language])]:
        if not (root / path).is_dir():
            raise ValueError(f"missing application or tool {path}")
    check_owner(root / model["applications"]["control-plane"], "application", language)
    names = set()
    for kind, group in (("mandatory", CORE), ("optional", MODULES), ("libraries", LIBS)):
        entries = model[kind]
        if group == LIBS:
            entries = {name: [] for name, langs in entries.items() if language in langs}
        observed = {p.name for p in (root / group).iterdir() if (p / "src").is_dir() and
                    any((p / "src").rglob("*.rs" if language == "rust" else "*.java"))}
        if observed != entries.keys():
            raise ValueError(f"{group}: unexpected or missing {observed ^ entries.keys()}")
        for name, commands in entries.items():
            owner = root / group / name
            role = "library" if group == LIBS else kind
            check_owner(owner, "server-only" if group == MODULES and not commands else role, language)
            if commands:
                check_commands(owner, commands, language)
            if group != MODULES and (owner / "module.properties").exists():
                raise ValueError(f"{owner}: only optional modules can be selected")
            if group == MODULES:
                if actual[name].get("cli") != str(bool(commands)).lower():
                    raise ValueError(f"{owner}: CLI contribution differs")
                if language == "java" and (owner / "cli.properties").exists() != bool(commands):
                    raise ValueError(f"{owner}: CLI registration differs")
            for command in commands:
                if command in names:
                    raise ValueError(f"duplicate command {command}")
                names.add(command)
    cycles({name: set(info["requires.strong"].split(",")) - {""} for name, info in actual.items()})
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
