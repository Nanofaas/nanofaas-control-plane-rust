#!/usr/bin/env python3
"""Probe Tokio process lifecycle locally, including an intentional blocking control."""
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
            dir=examples, prefix="exec_process_probe_", suffix=".rs", delete=False
        ) as output:
            source = Path(output.name)
            output.write((bundle / "probe.rs").read_bytes())
        command = ["cargo", "run", "-p", "nanofaas-control-plane", "--locked", "--offline",
                   "--features", "tokio/process", "--example", source.stem]
        subprocess.run(command, cwd=root, check=True, timeout=300)
        control = subprocess.run(command + ["--", "--blocking-control"], cwd=root,
                                 capture_output=True, timeout=30)
        assert control.returncode != 0, "blocking control unexpectedly passed"
        assert b"blocking process prevented runtime progress" in control.stderr, control.stderr
        print("intentional blocking control failed at the expected progress assertion")
    finally:
        if source is not None:
            source.unlink(missing_ok=True)
        if created:
            try:
                examples.rmdir()
            except OSError:
                pass


if __name__ == "__main__":
    main()
