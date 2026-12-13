#!/usr/bin/env python3
"""Check selected standalone module crate boundaries without resolving Cargo."""
from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
from pathlib import Path

from selected_host_paths import HOSTS, MODULES, host_paths, module_owner

ROOT = Path(__file__).resolve().parents[1]
HOST_PARTS = {"control-plane", "cli", "xtask", "scheduler"}
# Generated host compositions supply this probe crate to the provider adapter.
HOST_ADAPTER_IMPORTS = {"nanofaas_containerd_transport_probe"}
DEPENDENCY_TABLES = {"dependencies", "dev-dependencies", "build-dependencies"}
HOST_INVENTORY = Path("scripts/host-module-paths.json")


def rust_name(name: str) -> str:
    return name.replace("-", "_")


def manifest_paths(manifest: dict):
    """Yield every dependency declaration, including target and renamed tables."""
    def visit(value, table_name=""):
        if not isinstance(value, dict):
            return
        for key, child in value.items():
            if key in DEPENDENCY_TABLES:
                if isinstance(child, dict):
                    for dependency_name, declaration in child.items():
                        if isinstance(declaration, dict) and isinstance(declaration.get("path"), str):
                            yield dependency_name, declaration["path"], f"{table_name}{key}"
            elif key == "target" and isinstance(child, dict):
                for target, tables in child.items():
                    yield from visit(tables, f"target.{target}.")
    yield from visit(manifest)


def selected_roots(root: Path, selected: list[str], external: dict[str, Path]):
    """Resolve only explicit selections; never inspect unrelated module folders."""
    result = {}
    for identity in selected:
        if identity in external:
            result[identity] = external[identity].resolve()
        elif "@" not in identity:
            result[identity] = (root / "platform/modules" / identity).resolve()
    return result


def read_manifest(path: Path):
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise ValueError(f"cannot read Cargo manifest {path}: {error}") from error


def source_files(package: Path):
    for folder in ("src", "api", "cli"):
        base = package / folder
        if base.exists():
            yield from (path for path in base.rglob("*.rs") if path.is_file())
    lib = package / "lib.rs"
    if lib.is_file():
        yield lib


def inventory_path(value) -> bool:
    if not isinstance(value, str) or not value:
        return False
    path = Path(value)
    return not path.is_absolute() and ".." not in path.parts and path.as_posix() == value


def host_path_errors(root: Path, selected: list[str], external_queue: bool) -> list[str]:
    inventory = root / HOST_INVENTORY
    try:
        rows = json.loads(inventory.read_text(encoding="utf-8")) if inventory.is_file() else []
    except (OSError, ValueError) as error:
        return [f"invalid {HOST_INVENTORY}: {error}"]
    if not isinstance(rows, list):
        return [f"invalid {HOST_INVENTORY}: expected an array of source inclusions"]

    errors = []
    allowed = {side: set() for side in HOSTS}
    seen = set()
    selected_set = set(selected)
    for index, row in enumerate(rows, 1):
        label = f"{HOST_INVENTORY} row {index}"
        if not isinstance(row, dict) or not all(isinstance(row.get(key), str)
                                                for key in ("side", "module", "host", "source", "removal")):
            errors.append(f"{label}: inclusion requires side, module owner, host, source and removal task")
            continue
        side, owner, host, source, removal = (row[key] for key in ("side", "module", "host", "source", "removal"))
        if not owner or not inventory_path(source) or module_owner(Path(source)) != owner:
            errors.append(f"{label}: source has no matching module owner: {source}")
            continue
        if side not in HOSTS or not inventory_path(host) or not (
            Path(host).is_relative_to(Path("crates") / HOSTS[side]) or Path(host).is_relative_to(MODULES)
        ):
            errors.append(f"{label}: invalid host path for {side}: {host}")
            continue
        if removal not in ({"3.4"} if side == "cli" else {"3.2", "3.3"}):
            errors.append(f"{label}: invalid removal task for {side}: {removal}")
            continue
        when = row.get("when", [[]])
        if not isinstance(when, list) or not when or any(
            not isinstance(group, list) or any(not isinstance(identity, str) or not identity for identity in group)
            for group in when
        ):
            errors.append(f"{label}: when must list alternative groups of required module IDs")
            continue
        pair = (host, source)
        key = (side, pair)
        if key in seen:
            errors.append(f"{label}: duplicate {side} inclusion: {host} -> {source}")
            continue
        seen.add(key)
        if owner in selected_set and any(selected_set.issuperset(group) for group in when):
            allowed[side].add(pair)

    for side in HOSTS:
        try:
            actual = host_paths(root, selected, side, external_queue=external_queue)
        except ValueError as error:
            errors.append(f"{side} host source scan: {error}")
            continue
        for host, source in sorted(actual - allowed[side]):
            owner = module_owner(Path(source))
            reason = "unlisted production host inclusion" if owner in selected_set else "production host includes omitted module"
            errors.append(f"{owner}: {side} {reason}: {host} -> {source}")
        for host, source in sorted(allowed[side] - actual):
            errors.append(f"{side} stale host inclusion: {host} -> {source}")
    return errors


def check(root: Path, selected: list[str], external: dict[str, Path] | None = None) -> list[str]:
    errors = []
    external = external or {}
    roots = selected_roots(root, selected, external)
    selected_set = set(selected)
    if len(selected_set) != len(selected):
        errors.append("duplicate selected module id")
    unknown = sorted(identity for identity, path in roots.items() if not (path / "Cargo.toml").is_file())
    unknown.extend(sorted(selected_set - roots.keys()))
    if unknown:
        errors.append(f"selected modules have no standalone Cargo crate: {', '.join(unknown)}")
    external_queue = False
    for module_id in sorted(roots.keys() - set(unknown)):
        package = roots[module_id]
        manifest_path = package / "Cargo.toml"
        manifest = read_manifest(manifest_path)
        if module_id in external:
            metadata = manifest["package"].get("metadata", {}).get("nanofaas", {})
            external_queue |= metadata.get("role") == "queue"
        own_crate = rust_name(manifest.get("lib", {}).get("name", manifest["package"]["name"]))
        allowed_imports = {
            own_crate,
            "nanofaas_core_api",
            "nanofaas_protocol",
            "nanofaas_execution_runtime",
            *HOST_ADAPTER_IMPORTS,
        }

        # Inspect the complete path-dependency closure. This catches optional,
        # build and dev edges without asking Cargo to unify features.
        queue = [manifest_path]
        visited = set()
        while queue:
            current_manifest = queue.pop()
            current_manifest = current_manifest.resolve()
            if current_manifest in visited:
                continue
            visited.add(current_manifest)
            current_root = current_manifest.parent
            current = read_manifest(current_manifest)
            package_name = current.get("lib", {}).get("name", current.get("package", {}).get("name", ""))
            if package_name:
                allowed_imports.add(rust_name(package_name))
            for dep_name, relative, kind in manifest_paths(current):
                allowed_imports.add(rust_name(dep_name))
                destination = (current_root / relative).resolve()
                if not destination.is_relative_to(root.resolve()):
                    errors.append(f"{module_id}: {kind} dependency {dep_name} escapes repository")
                    continue
                if any(part in HOST_PARTS for part in destination.parts):
                    errors.append(f"{module_id}: {kind} dependency {dep_name} points into host crate {destination}")
                    continue
                if destination.is_relative_to((root / "platform/modules").resolve()) and destination != package:
                    errors.append(f"{module_id}: path dependency {dep_name} reaches another module implementation")
                    continue
                dep_manifest = destination / "Cargo.toml"
                if not dep_manifest.is_file():
                    errors.append(f"{module_id}: {kind} path dependency {dep_name} has no Cargo.toml")
                    continue
                queue.append(dep_manifest)

        descriptor = package / "module.properties"
        cli_enabled = None
        if descriptor.is_file():
            for line in descriptor.read_text(encoding="utf-8").splitlines():
                if line.startswith("cli="):
                    cli_enabled = line.partition("=")[2].strip().lower() == "true"
        for file in source_files(package):
            try:
                source = file.read_text(encoding="utf-8")
            except OSError as error:
                errors.append(f"{module_id}: cannot read {file}: {error}")
                continue
            relative = file.relative_to(package).as_posix()
            # Files owned by the selected module only are scanned. Host-side
            # #[path] adapters live outside this tree and are intentionally excluded.
            imported_module_crates = {
                name for name in re.findall(r"\b(nanofaas_[a-zA-Z0-9_]+)\s*::", source)
                if name not in allowed_imports and name != own_crate
            }
            for other_crate in sorted(imported_module_crates):
                errors.append(f"{module_id}: {relative} imports another module implementation ({other_crate})")
            if relative.startswith("api/") and re.search(
                r"\b(?:crate|self|super)::\s*(?:\{\s*)?(?:server|cli)\b", source
            ):
                errors.append(f"{module_id}: API layer imports server or CLI")
            if relative.startswith("cli/") and re.search(
                r"\b(?:crate|self|super)::\s*(?:\{\s*)?server\b", source
            ):
                errors.append(f"{module_id}: CLI layer imports server")

        if cli_enabled is False:
            cli_source = package / "cli/mod.rs"
            if not cli_source.is_file():
                errors.append(f"{module_id}: cli=false requires cli/mod.rs with empty COMMANDS")
            else:
                source = cli_source.read_text(encoding="utf-8")
                empty_commands = re.search(
                    r"pub\s+const\s+COMMANDS\s*:\s*&\s*\[\s*&\s*str\s*\]\s*=\s*&\s*\[\s*\]\s*;",
                    source,
                )
                if not empty_commands:
                    errors.append(f"{module_id}: cli=false must expose an empty cli::COMMANDS")
    return errors + host_path_errors(root, selected, external_queue)


def self_test() -> bool:
    """Small negative fixtures exercise each independent policy check."""
    import tempfile

    def fixture(module_source="", api_source="//! API\n", cli_source="pub const COMMANDS: &[&str] = &[];\n",
                manifest_extra="", descriptor="cli=false\n", module_id="sample"):
        tmp = tempfile.TemporaryDirectory()
        root = Path(tmp.name)
        package = root / MODULES / module_id
        (package / "src").mkdir(parents=True)
        (package / "api").mkdir()
        (package / "cli").mkdir()
        (package / "Cargo.toml").write_text(
            f'[package]\nname="nanofaas-{module_id}"\nversion="0.1.0"\nedition="2024"\n'
            + manifest_extra,
            encoding="utf-8",
        )
        (package / "module.properties").write_text(descriptor, encoding="utf-8")
        (package / "src/lib.rs").write_text(module_source, encoding="utf-8")
        (package / "api/mod.rs").write_text(api_source, encoding="utf-8")
        (package / "cli/mod.rs").write_text(cli_source, encoding="utf-8")
        return tmp, root

    cases = [
        ("host path dependency", dict(manifest_extra='[dependencies]\nhost={path="../../../crates/control-plane"}\n')),
        ("cross-module import", dict(module_source='use nanofaas_other::server::Thing;\n')),
        ("API to server", dict(api_source='use crate::server::Thing;\n')),
        ("CLI to server", dict(cli_source='use crate::server::Thing;\npub const COMMANDS: &[&str] = &[];\n')),
        ("nonempty no-op CLI", dict(cli_source='pub const COMMANDS: &[&str] = &["run"];\n')),
        ("optional path dependency", dict(manifest_extra='[dependencies]\nother={path="../../other", optional=true}\n')),
        ("dev path dependency", dict(manifest_extra='[dev-dependencies]\nother={path="../../other"}\n')),
    ]
    # Add a second module target to the optional/dev dependency cases.
    passed = True
    for label, kwargs in cases:
        temp, root = fixture(**kwargs)
        try:
            if label in {"cross-module import", "optional path dependency", "dev path dependency"}:
                other = root / "platform/modules/other"
                other.mkdir(parents=True)
                (other / "Cargo.toml").write_text('[package]\nname="other"\nversion="0.1.0"\n', encoding="utf-8")
            errors = check(root, ["sample"])
            if not errors:
                print(f"self-test failed: {label} violation was accepted", file=sys.stderr)
                passed = False
            else:
                print(f"self-test passed: {label}")
        finally:
            temp.cleanup()
    temp, root = fixture(module_source="use nanofaas_containerd_transport_probe::Client;\n")
    try:
        if check(root, ["sample"]):
            print("self-test failed: generated host adapter import was rejected", file=sys.stderr)
            passed = False
        else:
            print("self-test passed: generated host adapter import is allowed")
    finally:
        temp.cleanup()
    temp, root = fixture(module_id="async-queue", module_source="mod strategy;\n")
    with temp:
        selected_path_mutations(root)
    print("self-test passed: selected host source paths")
    return passed


def selected_path_mutations(root: Path):
    selected = ["async-queue"]
    source = MODULES / "async-queue/src/strategy.rs"
    (root / source).write_text("pub struct Strategy;\n", encoding="utf-8")
    host = Path("crates/control-plane/src/lib.rs")
    (root / host).parent.mkdir(parents=True)
    baseline = '''
        #[cfg(test)]
        mod tests {
            include!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../platform/modules/async-queue/src/strategy.rs"));
        }
        #[cfg(all(feature = "async-queue", not(composed_modules)))]
        #[path = "../../../platform/modules/async-queue/src/strategy.rs"]
        mod direct;
        #[cfg(feature = "omitted")]
        #[path = "../../../platform/modules/omitted/src/lib.rs"]
        mod missing;
        /* #[path = "../../../platform/modules/async-queue/src/strategy.rs"] mod commented; */
        const EXAMPLE: &str = r#"include!("../../../platform/modules/async-queue/src/strategy.rs");"#;
    '''
    (root / host).write_text(baseline, encoding="utf-8")
    assert not host_paths(root, selected, "server")
    assert not check(root, selected)

    omitted = root / MODULES / "omitted"
    omitted.mkdir()
    (omitted / "Cargo.toml").write_text("deliberately invalid", encoding="utf-8")
    assert not check(root, selected)
    (root / host).write_text(baseline + '''
        #[path = "../../../platform/modules/omitted/src/lib.rs"]
        mod missing;
    ''', encoding="utf-8")
    errors = check(root, selected)
    assert len(errors) == 1 and "production host includes omitted module" in errors[0], errors

    mutations = [
        '''#[cfg(all(composed_modules, feature = "async-queue"))]
           #[path = "../../../platform/modules/async-queue/src/strategy.rs"]
           mod duplicate;''',
        '''#[cfg(composed_modules)]
           include!(r"../../../platform/modules/async-queue/src/../src/strategy.rs");''',
        '''#[cfg_attr(composed_modules, path = "../../../platform/modules/async-queue/src/strategy.rs")]
           mod duplicate;''',
        '''#[cfg(all(unix, debug_assertions))]
           mod active {
               #[path = "../../../../platform/modules/async-queue/src/strategy.rs"]
               mod duplicate;
           }''',
    ]
    pair = (host.as_posix(), source.as_posix())
    for mutation in mutations:
        (root / host).write_text(baseline + mutation, encoding="utf-8")
        actual = host_paths(root, selected, "server")
        assert actual == {pair}, actual
        errors = check(root, selected)
        assert errors == [f"async-queue: server unlisted production host inclusion: {host} -> {source}"], errors

    (root / HOST_INVENTORY).parent.mkdir()
    row = {"side": "server", "module": "async-queue", "host": host.as_posix(),
           "source": source.as_posix(), "removal": "3.2"}
    (root / HOST_INVENTORY).write_text(json.dumps([row]), encoding="utf-8")
    assert not check(root, selected)
    (root / host).write_text(baseline, encoding="utf-8")
    errors = check(root, selected)
    assert errors == [f"server stale host inclusion: {host} -> {source}"], errors
    del row["module"]
    (root / HOST_INVENTORY).write_text(json.dumps([row]), encoding="utf-8")
    errors = check(root, selected)
    assert len(errors) == 1 and "module owner" in errors[0], errors


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selected", nargs="*", default=[], metavar="ID")
    parser.add_argument("--external", action="append", default=[], metavar="ID=PATH",
                        help="source directory for a selected external module identity; repeatable")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        return 0 if self_test() else 1
    try:
        external = {}
        for value in args.external:
            identity, separator, path = value.partition("=")
            if not separator or not identity or not path or identity in external:
                print("--external expects unique ID=PATH entries", file=sys.stderr)
                return 2
            external[identity] = Path(path)
        errors = check(ROOT, args.selected, external)
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 1
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    print(f"selected crate boundaries passed ({len(args.selected)} modules)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
