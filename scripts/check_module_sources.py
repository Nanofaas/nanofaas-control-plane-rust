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
        for folder in ("crates", "platform", "xtask", "tools/containerd-transport-probe"):
            shutil.copytree(ROOT / folder, root / folder, ignore=shutil.ignore_patterns("target", ".git"))
        source = (ROOT / "Cargo.toml").read_text()
        workspace = tomllib.loads(source)["workspace"]
        modules = sorted(str(path.parent.relative_to(root))
                         for path in (root / "platform/modules").glob("*/Cargo.toml"))
        members = workspace["members"] + modules
        excluded = [path for path in workspace["exclude"] if path not in modules and path != "platform/modules"]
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
