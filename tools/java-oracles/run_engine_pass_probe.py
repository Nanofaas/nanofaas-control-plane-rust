#!/usr/bin/env python3
"""Compile the pinned engine probe in a caller-selected empty scratch directory."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-repo", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    manifest = json.loads((root / "engine-pass-provenance.json").read_text())
    args.output.mkdir(parents=True, exist_ok=True)
    if any(args.output.iterdir()):
        parser.error("--output must be an empty directory")
    sources = args.output / "sources"
    classes = args.output / "classes"
    sources.mkdir()
    classes.mkdir()
    for source in manifest["sources"]:
        data = subprocess.check_output([
            "git", "-C", str(args.java_repo), "show",
            manifest["sourceCommit"] + ":" + source["path"],
        ])
        if hashlib.sha256(data).hexdigest() != source["sha256"]:
            raise RuntimeError("source hash mismatch: " + source["path"])
        (sources / Path(source["path"]).name).write_bytes(data)
    inputs = manifest["fixtures"] + [{
        "path": manifest["generator"], "sha256": manifest["generatorSha256"],
    }]
    for item in inputs:
        data = (root / item["path"]).read_bytes()
        if hashlib.sha256(data).hexdigest() != item["sha256"]:
            raise RuntimeError("probe hash mismatch: " + item["path"])
        (sources / Path(item["path"]).name).write_bytes(data)
    subprocess.run([
        str(args.jdk / "bin/javac"), "-J-Xmx128m", "-J-XX:ActiveProcessorCount=2",
        "-sourcepath", "", "-d", str(classes),
        *map(str, sorted(sources.glob("*.java"))),
    ], check=True)
    result = subprocess.check_output([
        str(args.jdk / "bin/java"), "-Xmx32m", "-XX:ActiveProcessorCount=2",
        "-cp", str(classes), "it.unimib.datai.nanofaas.execution.EnginePassProbe",
    ])
    (args.output / "results.tsv").write_bytes(result)
    if result != (root / manifest["results"]).read_bytes():
        raise RuntimeError("probe output differs from tracked observations")
    print("28 observations reproduced (24 ordinary, 4 deadline diagnostics)")


if __name__ == "__main__":
    main()
