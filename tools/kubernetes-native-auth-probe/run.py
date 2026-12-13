#!/usr/bin/env python3
"""Compile a disposable Cargo example proving the pinned native auth API."""
from pathlib import Path
import subprocess
import tempfile


def main():
    bundle = Path(__file__).resolve().parent
    root = bundle.parent.parent
    examples = root / "platform/control-plane/app/examples"
    created = not examples.exists()
    examples.mkdir(exist_ok=True)
    source = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=examples, prefix="native_auth_probe_", suffix=".rs", delete=False
        ) as output:
            source = Path(output.name)
            output.write((bundle / "probe.rs").read_bytes())
        subprocess.run(
            ["cargo", "run", "-p", "nanofaas-control-plane", "--locked", "--offline",
             "--example", source.stem],
            cwd=root, check=True, timeout=300,
        )
    finally:
        if source is not None:
            source.unlink(missing_ok=True)
        if created:
            try:
                examples.rmdir()
            except OSError:
                pass  # Another process may have added an example; leave it alone.


if __name__ == "__main__":
    main()
