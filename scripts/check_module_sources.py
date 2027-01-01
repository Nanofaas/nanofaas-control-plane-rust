"""Include independently packaged modules in the full repository source audit.

ArchUnit enumerates only workspace members. The production workspace must stay
loadable even when optional packages have not been checked out.
"""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def main():
    with tempfile.TemporaryDirectory(prefix="nanofaas-architecture-") as directory:
        root = Path(directory)
        for folder in ("clients", "platform", "tools/xtask"):
            shutil.copytree(ROOT / folder, root / folder, ignore=shutil.ignore_patterns("target", ".git"))
        source = (ROOT / "Cargo.toml").read_text()
        workspace = tomllib.loads(source)["workspace"]
        modules = sorted(str(path.parent.relative_to(root))
                         for path in (root / "platform/modules").glob("*/Cargo.toml"))
        # ArchUnit walks Cargo member directories only. Supply analysis metadata
        # for sources included by path, in the disposable scan tree only.
        members = workspace["members"] + modules
        for parent in ("platform/control-plane/core", "platform/libs", "platform/modules"):
            for owner in sorted((root / parent).iterdir()):
                manifest = owner / "Cargo.toml"
                if not (owner / "src").is_dir():
                    continue
                relative = str(owner.relative_to(root))
                if relative in members:
                    continue
                if not manifest.exists():
                    contract = next((owner / "api").glob("*.rs"))
                    manifest.write_text(
                        f'[package]\nname = "audit-{owner.name}"\nversion = "0.0.0"\n'
                        f'[lib]\npath = "{contract.relative_to(owner)}"\n')
                else:
                    manifest.write_text(manifest.read_text().replace("[workspace]", ""))
                members.append(relative)
        excluded = [path for path in workspace["exclude"] if path not in members and path != "platform/modules"]
        lines = source.splitlines(keepends=True)
        for index, line in enumerate(lines):
            if line.startswith("members = "):
                lines[index] = "members = " + json.dumps(members) + "\n"
            elif line.startswith("exclude = "):
                lines[index] = "exclude = " + json.dumps(excluded) + "\n"
        (root / "Cargo.toml").write_text("".join(lines))
        shutil.copyfile(ROOT / "Cargo.lock", root / "Cargo.lock")
        result = subprocess.run(["cargo", "run", "--manifest-path", str(ROOT / "tools/architecture/Cargo.toml"),
                                 "--locked", "--offline", "--", str(root), "--json"])
        return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
