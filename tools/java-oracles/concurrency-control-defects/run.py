#!/usr/bin/env python3
"""Replay original resolver/governor defect scenarios with explicit collaborators."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def checked(path, expected):
    data = path.read_bytes()
    assert hashlib.sha256(data).hexdigest() == expected, str(path)
    return data


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--java-repo", type=Path, required=True)
    p.add_argument("--jdk", type=Path, required=True)
    p.add_argument("--dependency-cache", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    expected = checked(bundle / "results.txt", provenance["results_sha256"])
    jars = []
    for item in provenance["jars"]:
        path = args.dependency_cache.resolve() / item["path"]
        checked(path, item["sha256"])
        jars.append(str(path))
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    sources = []
    for item in provenance["original_sources"]:
        data = subprocess.check_output(["git", "-C", str(args.java_repo.resolve()), "show",
                                        provenance["baseline"] + ":" + item["path"]])
        assert hashlib.sha256(data).hexdigest() == item["sha256"], item["path"]
        path = output / "src" / item["output"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        sources.append(str(path))
    for item in provenance["fixtures"]:
        path = bundle / item["path"]
        checked(path, item["sha256"])
        sources.append(str(path))
    classes = output / "classes"
    classes.mkdir()
    jdk = args.jdk.resolve() / "bin"
    classpath = ":".join(jars)
    subprocess.run([str(jdk / "javac"), "-sourcepath", "", "-cp", classpath,
                    "-d", str(classes), *sources], check=True)
    result = subprocess.run([str(jdk / "java"), "-cp", str(classes) + ":" + classpath,
                             "it.unimib.datai.nanofaas.modules.concurrencycontrol.DefectProbe"],
                            check=True, capture_output=True)
    (output / "results.txt").write_bytes(result.stdout)
    (output / "stderr.txt").write_bytes(result.stderr)
    assert not result.stderr, result.stderr.decode(errors="replace")
    assert result.stdout == expected, "Results differ from checked fixture"
    print(json.dumps({"original_sources": len(provenance["original_sources"]),
                      "scenarios": sum(row.startswith(b"RUN ") for row in result.stdout.splitlines()),
                      "sha256": hashlib.sha256(result.stdout).hexdigest()}))


if __name__ == "__main__":
    main()
