"""Find Rust source files included by the production hosts in an xtask recipe."""
from __future__ import annotations

from dataclasses import dataclass
from os.path import normpath
from pathlib import Path
import re
import tomllib

HOSTS = {"server": Path("platform/control-plane/app"), "cli": Path("clients/cli")}
MODULES = Path("platform/modules")
GENERATED = {".cli-checks.rs", ".queues.rs", ".startup.rs"}
RUST_TOKEN = re.compile(
    r"\s+|//[^\n]*|/\*|(?:br|cr|r)(?P<hashes>\#*)\""
    r"|(?:b|c)?\"(?:[^\"\\]|\\[\s\S])*\""
    r"|b?'(?:[^'\\\n]|\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.))'"
    r"|(?:r\#)?[^\W\d]\w*|::|.",
)
BLOCK_COMMENT_MARKER = re.compile(r"/\*|\*/")
STRING_ESCAPE = re.compile(r"\\(?:u\{(?P<unicode>[\da-fA-F_]+)\}|x(?P<byte>[\da-fA-F]{2})|\r?\n\s*|.)")
SIMPLE_ESCAPE = {"\\": "\\", '"': '"', "'": "'", "0": "\0", "n": "\n", "r": "\r", "t": "\t"}


@dataclass(frozen=True)
class Group:
    opener: str
    tokens: list


def rust_tokens(source: str) -> list:
    """Lex the tokens relevant to source inclusion and balance delimiter groups."""
    groups = [Group("", [])]
    offset = 0
    while offset < len(source):
        match = RUST_TOKEN.match(source, offset)
        token = match[0]
        offset = match.end()
        if token.isspace() or token.startswith("//"):
            continue
        if token == "/*":
            depth = 1
            while depth:
                marker = BLOCK_COMMENT_MARKER.search(source, offset)
                if marker is None:
                    raise ValueError("unclosed block comment")
                depth += 1 if marker[0] == "/*" else -1
                offset = marker.end()
            continue
        if match["hashes"] is not None:
            close = '"' + match["hashes"]
            end = source.find(close, offset)
            if end < 0:
                raise ValueError("unclosed raw string")
            offset = end + len(close)
            token = source[match.start():offset]
        if token in "({[" and len(token) == 1:
            group = Group(token, [])
            groups[-1].tokens.append(group)
            groups.append(group)
        elif token in ")}]" and len(token) == 1:
            if groups[-1].opener != {")": "(", "}": "{", "]": "["}[token]:
                raise ValueError(f"unbalanced delimiter {token}")
            groups.pop()
        else:
            groups[-1].tokens.append(token)
    if len(groups) != 1:
        raise ValueError("unclosed delimiter group")
    return groups[0].tokens


def string_value(token: str) -> str:
    if token.startswith('"'):
        def decode(match):
            code = match["unicode"] or match["byte"]
            if code is not None:
                return chr(int(code.replace("_", ""), 16))
            if "\n" in match[0]:
                return ""
            escape = match[0][1:]
            if escape not in SIMPLE_ESCAPE:
                raise ValueError(f"unsupported string escape {match[0]}")
            return SIMPLE_ESCAPE[escape]

        return STRING_ESCAPE.sub(decode, token[1:-1])
    raw = re.fullmatch(r'r(\#*)"(.*)"\1', token, re.DOTALL)
    if raw:
        return raw[2]
    raise ValueError(f"expected Rust string literal, found {token}")


def arguments(group: Group) -> list[list]:
    args = []
    current = []
    for token in group.tokens:
        if token == ",":
            args.append(current)
            current = []
        else:
            current.append(token)
    if current:
        args.append(current)
    return args


def applies(predicate: list, features: set[str], flags: set[str], target: dict[str, str]) -> bool:
    match predicate:
        case ["feature", "=", str(value)]:
            return string_value(value) in features
        case [str(name), "=", str(value)]:
            return string_value(value) == target.get(name)
        case ["any", Group("(") as group]:
            return any(applies(arg, features, flags, target) for arg in arguments(group))
        case ["all", Group("(") as group]:
            return all(applies(arg, features, flags, target) for arg in arguments(group))
        case ["not", Group("(") as group] if len(arguments(group)) == 1:
            return not applies(arguments(group)[0], features, flags, target)
        case ["true"]:
            return True
        case [str(name)]:
            return name in flags
    raise ValueError(f"unsupported Rust configuration predicate {predicate}")


def active_attrs(attrs, enabled):
    for attr in attrs:
        match attr:
            case ["cfg_attr", Group("(") as group]:
                condition, *nested = arguments(group)
                if enabled(condition):
                    yield from active_attrs(nested, enabled)
            case _:
                yield attr


def read_attrs(tokens: list, pos: int, *, inner=False) -> tuple[list, int]:
    attrs = []
    prefix = ["#", "!"] if inner else ["#"]
    while tokens[pos:pos + len(prefix)] == prefix:
        group_index = pos + len(prefix)
        if group_index == len(tokens):
            break
        group = tokens[group_index]
        if not isinstance(group, Group) or group.opener != "[":
            break
        attrs.append(group.tokens)
        pos = group_index + 1
    return attrs, pos


def attrs_enabled(attrs, enabled) -> bool:
    for attr in attrs:
        match attr:
            case ["cfg", Group("(", predicate)] if not enabled(predicate):
                return False
    return True


def included_path(tokens: list, manifest_dir: Path) -> str | None:
    match tokens:
        case [str(value)]:
            return string_value(value)
        case ["env", "!", Group("(", ['"CARGO_MANIFEST_DIR"'])]:
            return str(manifest_dir)
        case ["env", "!", Group("(", ['"OUT_DIR"'])]:
            return None
        case ["concat", "!", Group("(") as group]:
            values = [included_path(arg, manifest_dir) for arg in arguments(group)]
            return None if None in values else "".join(values)
    raise ValueError(f"unsupported include! source expression {tokens}")


def item_end(tokens: list, start: int) -> int:
    """Skip an inactive attributed item or expression at its delimiter level."""
    for pos in range(start, len(tokens)):
        token = tokens[pos]
        if token in (",", ";") or isinstance(token, Group) and token.opener == "{":
            return pos + 1
    return len(tokens)


def references(tokens, enabled, manifest_dir, mod_dir, attr_dir):
    """Yield source references through active modules and include! invocations."""
    attrs, pos = read_attrs(tokens, 0, inner=True)
    if not attrs_enabled(active_attrs(attrs, enabled), enabled):
        return
    while pos < len(tokens):
        attrs, pos = read_attrs(tokens, pos)
        attrs = list(active_attrs(attrs, enabled))
        if not attrs_enabled(attrs, enabled):
            pos = item_end(tokens, pos)
            continue
        explicit = next((string_value(value) for name, *tail in attrs if name == "path"
                         for equals, value in [tail] if equals == "="), None)
        if tokens[pos:pos + 1] == ["pub"]:
            pos += 1
            if pos < len(tokens) and isinstance(tokens[pos], Group) and tokens[pos].opener == "(":
                pos += 1
        match tokens[pos:pos + 3]:
            case ["mod", str(name), ";"]:
                name = name.removeprefix("r#")
                if explicit is not None:
                    yield attr_dir / explicit, "path"
                else:
                    yield mod_dir / name, "mod"
                pos += 3
                continue
            case ["mod", str(name), Group("{", body)]:
                directory = attr_dir / explicit if explicit is not None else mod_dir / name.removeprefix("r#")
                yield from references(body, enabled, manifest_dir, directory, directory)
                pos += 3
                continue
            case ["include", "!", Group() as group]:
                path = included_path(group.tokens, manifest_dir)
                if path is not None:
                    yield Path(path), "include"
                pos += 3
                continue
            case [str(), "!", Group()]:
                # Other macros accept token trees, which need not be Rust items.
                pos += 3
                continue
        match tokens[pos:pos + 4]:
            case ["macro_rules", "!", str(), Group()]:
                pos += 4
                continue
        if pos < len(tokens) and isinstance(tokens[pos], Group):
            yield from references(tokens[pos].tokens, enabled, manifest_dir, mod_dir, attr_dir)
        pos += 1


def read_toml(path: Path) -> dict:
    if not path.is_file():
        return {}
    return tomllib.loads(path.read_text(encoding="utf-8"))


def recipe_features(root: Path, selected: set[str], side: str, aliases: dict, external_queue: bool) -> set[str]:
    official = {identity for identity in selected if "@" not in identity}
    features = official.copy()
    if side == "cli":
        # Mirror modules::cli_features. Only selected descriptors are read.
        for identity in official:
            descriptor = root / MODULES / identity / "module.properties"
            if descriptor.is_file():
                lines = descriptor.read_text(encoding="utf-8").splitlines()
                if "cli=false" in {line.strip() for line in lines}:
                    features.remove(identity)
        features.add("recipe")
    elif external_queue:
        features.add("external-queue-runtime")
    pending = list(features)
    while pending:
        for alias in aliases.get(pending.pop(), []):
            if alias in aliases and alias not in features:
                features.add(alias)
                pending.append(alias)
    return features


def recipe_flags(features: set[str], side: str) -> set[str]:
    flags = {"composed_modules"}
    if side == "server":
        # Match the cfg emitted by platform/control-plane/app/build.rs.
        if "external-queue-runtime" in features:
            flags.add("external_queue")
        if features & {"external-queue-runtime", "async-queue", "sync-queue"}:
            flags.add("queue_runtime")
        one_shot = {"offload", "container-deployment-provider", "forecasting", "p2p-discovery"} <= features
        if one_shot or "offload-runtime-preview" in features:
            flags.update({"offload_one_shot", "offload_profiles"})
        if "offload-profile-api" in features:
            flags.add("offload_profiles")
    return flags


def module_owner(path: Path) -> str | None:
    if path.is_relative_to(MODULES):
        parts = path.relative_to(MODULES).parts
        if len(parts) >= 2:
            return parts[0]
    return None


def host_paths(root: Path, selected: list[str], side: str, *, external_queue=False) -> set[tuple[str, str]]:
    """Return referring file and source path pairs, relative to the repository."""
    root = Path(normpath(root.absolute()))
    host_dir = root / HOSTS[side]
    manifest = read_toml(host_dir / "Cargo.toml")
    features = recipe_features(root, set(selected), side, manifest.get("features", {}), external_queue)
    flags = recipe_flags(features, side)
    managed = any(identity.endswith("-deployment-provider") for identity in selected)
    if managed:
        flags.add("managed_deployment")
    starts = [host_dir / binary.get("path", "src/main.rs") for binary in manifest.get("bin", [{}])]
    if side == "server":
        starts.append(host_dir / manifest.get("lib", {}).get("path", "src/lib.rs"))
    result = set()

    def visit(file: Path, mod_dir: Path):
        key = (file, mod_dir)
        if key in seen:
            return
        seen.add(key)
        try:
            tokens = parsed.get(file)
            if tokens is None:
                tokens = parsed[file] = rust_tokens(file.read_text(encoding="utf-8"))
            for path, kind in references(tokens, enabled, host_dir, mod_dir, file.parent):
                directory = path if path.is_absolute() else file.parent / path
                destination = Path(normpath(directory))
                if kind == "mod":
                    flat = destination.with_suffix(".rs")
                    nested = destination / "mod.rs"
                    target = flat if flat.is_file() else nested
                    subdir = destination
                else:
                    target = destination
                    subdir = mod_dir if kind == "include" else destination.parent
                if not target.is_relative_to(root):
                    raise ValueError(f"source reference escapes repository: {target}")
                relative = target.relative_to(root)
                owner = module_owner(relative)
                if owner == "managed-deployment" and managed:
                    sections = {"cli"} if side == "cli" else {"src", "api"}
                    if relative.relative_to(MODULES).parts[1] in sections:
                        visit(target, subdir)
                        continue
                if owner is not None:
                    result.add((file.relative_to(root).as_posix(), relative.as_posix()))
                    if owner not in selected:
                        continue
                if kind == "include" and target.parent == host_dir and target.name in GENERATED and not target.exists():
                    continue
                visit(target, subdir)
        except (OSError, ValueError) as error:
            raise ValueError(f"{file.relative_to(root)}: {error}") from error

    parsed = {}
    # Recipes build for both development and release on these target families.
    targets = [("linux", "unix", "gnu"), ("linux", "unix", "musl"),
               ("macos", "unix", ""), ("windows", "windows", "msvc")]
    if "containerd-backend" in features:
        targets = targets[:2]
    for target_os, family, environment in targets:
        for arch in ("x86_64", "aarch64"):
            target = {"target_os": target_os, "target_family": family, "target_env": environment,
                      "target_arch": arch, "target_endian": "little", "target_pointer_width": "64",
                      "panic": "unwind"}
            for profile in (set(), {"debug_assertions"}):
                configuration = flags | {family} | profile

                def enabled(predicate):
                    return applies(predicate, features, configuration, target)

                seen = set()
                for entry in starts:
                    if entry.is_file():
                        visit(entry, entry.parent)
    return result
