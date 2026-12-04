#!/usr/bin/env python3
"""Replay original Fabric8 exec credential outcomes with synthetic local exec."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess


def digest(data):
    return hashlib.sha256(data).hexdigest()


SANITIZED_ENV = (
    "JAVA_TOOL_OPTIONS",
    "_JAVA_OPTIONS",
    "JDK_JAVA_OPTIONS",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
)


def safe_env():
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.upper().startswith("KUBERNETES") and key != "KUBECONFIG"
    }
    for key in SANITIZED_ENV:
        env.pop(key, None)
    # Keep the parent-PATH lookup control reproducible without touching the
    # caller's global environment. Java resolves the exec command against this
    # child process PATH before applying exec.env overrides.
    env["PATH"] = "/usr/bin:/bin"
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--jar-dir", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    for name, key in [
        ("ExecOutcomesProbe.java", "driver_sha256"),
        ("results.jsonl", "results_sha256"),
    ]:
        assert digest((bundle / name).read_bytes()) == provenance[key], name

    jars = []
    for item in provenance["external_jars"]:
        candidates = [folder / item["name"] for folder in args.jar_dir]
        jar = next(
            (
                path
                for path in candidates
                if path.exists() and digest(path.read_bytes()) == item["sha256"]
            ),
            None,
        )
        assert jar is not None, "Missing or different JAR: " + item["name"]
        jars.append(str(jar.resolve()))

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    files = [str(bundle / "ExecOutcomesProbe.java")]

    classes = output / "classes"
    classes.mkdir()
    classpath = ":".join(jars)
    env = safe_env()
    with (output / "compile.log").open("w") as log:
        subprocess.run(
            [
                str(args.jdk.resolve() / "bin/javac"),
                "-sourcepath",
                "",
                "-cp",
                classpath,
                "-d",
                str(classes),
                *files,
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=60,
            env=env,
        )

    result = subprocess.run(
        [
            str(args.jdk.resolve() / "bin/java"),
            "-cp",
            str(classes) + ":" + classpath,
            "it.unimib.datai.nanofaas.modules.k8s.config.ExecOutcomesProbe",
        ],
        capture_output=True,
        check=True,
        timeout=120,
        env=env,
    )
    canonical = "".join(
        json.dumps(json.loads(line), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        + "\n"
        for line in result.stdout.decode().splitlines()
    ).encode()
    (output / "results.jsonl").write_bytes(canonical)
    (output / "runtime.log").write_bytes(result.stderr)
    assert canonical == (bundle / "results.jsonl").read_bytes(), "Original outcome differs"

    log_lines = result.stderr.decode().splitlines()
    nonzero_log_lines = [line for line in log_lines if "synthetic-nonzero-token" in line]
    stderr_parse_log_lines = [line for line in log_lines if "synthetic-stderr-token" in line]
    raw_credential_log_lines = nonzero_log_lines + stderr_parse_log_lines
    shell_diagnostic_log_lines = [line for line in log_lines if "sh: 1:" in line]
    assert len(nonzero_log_lines) == provenance["nonzero_exit_log_lines"], (
        "Nonzero-exit raw-output logging differs",
        len(nonzero_log_lines),
    )
    assert len(stderr_parse_log_lines) == provenance["stderr_parse_log_lines"], (
        "Parse-error raw-output logging differs",
        len(stderr_parse_log_lines),
    )
    assert len(raw_credential_log_lines) == provenance["raw_credential_log_lines"], (
        "Raw credential logging differs",
        len(raw_credential_log_lines),
    )
    assert all(
        "synthetic-nonzero-token" in line or "synthetic-stderr-token" in line
        for line in raw_credential_log_lines
    )
    assert len(shell_diagnostic_log_lines) == provenance["shell_diagnostic_log_lines"], (
        "Shell diagnostic logging differs",
        len(shell_diagnostic_log_lines),
    )

    print(
        json.dumps(
            {
                "observations": len(canonical.splitlines()),
                "sha256": digest(canonical),
                "original_sources": len(provenance["original_sources"]),
                "external_jars": len(jars),
                "raw_credential_log_lines": len(raw_credential_log_lines),
                "nonzero_exit_log_lines": len(nonzero_log_lines),
                "stderr_parse_log_lines": len(stderr_parse_log_lines),
                "shell_diagnostic_log_lines": len(shell_diagnostic_log_lines),
            }
        )
    )


if __name__ == "__main__":
    main()
