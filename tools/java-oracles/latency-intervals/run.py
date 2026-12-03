#!/usr/bin/env python3
"""Replay the original Java latency-interval calculation in a fresh directory."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--java-repo", type=Path, required=True)
    p.add_argument("--jdk", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    for name, field in (("LatencyProbe.java", "driver_sha256"), ("results.tsv", "results_sha256")):
        assert digest((bundle / name).read_bytes()) == provenance[field], name
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    sources = []
    for source in provenance["original_sources"]:
        data = subprocess.check_output(["git", "-C", str(args.java_repo.resolve()), "show",
                                        provenance["baseline"] + ":" + source["path"]])
        assert digest(data) == source["sha256"], source["path"]
        path = output / Path(source["path"]).name
        path.write_bytes(data)
        sources.append(str(path))
    classes = output / "classes"
    classes.mkdir()
    jdk = args.jdk.resolve() / "bin"
    subprocess.run([str(jdk / "javac"), "-sourcepath", "", "-d", str(classes),
                    *sources, str(bundle / "LatencyProbe.java")], check=True)
    result = subprocess.check_output([str(jdk / "java"), "-cp", str(classes), "it.unimib.datai.nanofaas.modules.concurrencycontrol.LatencyProbe"])
    (output / "results.tsv").write_bytes(result)
    assert result == (bundle / "results.tsv").read_bytes(), "Results differ from checked fixture"
    print(json.dumps({"observations": len(result.splitlines()), "sha256": digest(result)}))


if __name__ == "__main__":
    main()
