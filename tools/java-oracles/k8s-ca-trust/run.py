#!/usr/bin/env python3
"""Replay original Java explicit CA trust configuration locally without HTTP."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import os


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-repo", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--jar-dir", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    for name, key in [("CaTrustProbe.java", "driver_sha256"), ("results.jsonl", "results_sha256")]:
        assert digest((bundle / name).read_bytes()) == provenance[key], name
    assert digest((bundle / "fixture-ca.pem").read_bytes()) == provenance["fixture_ca_sha256"]
    jars = []
    for item in provenance["external_jars"]:
        candidates = [folder / item["name"] for folder in args.jar_dir]
        jar = next((p for p in candidates if p.exists() and digest(p.read_bytes()) == item["sha256"]), None)
        assert jar is not None, "Missing or different JAR: " + item["name"]
        jars.append(str(jar.resolve()))
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    source = output / "src"
    source.mkdir()
    files = []
    for item in provenance["original_sources"]:
        data = subprocess.check_output(["git", "-C", str(args.java_repo.resolve()), "show", provenance["baseline"] + ":" + item["path"]])
        assert digest(data) == item["sha256"], item["path"]
        path = source / Path(item["path"]).name
        path.write_bytes(data)
        files.append(str(path))
    for item in provenance["standins"]:
        path = bundle / item["path"]
        assert digest(path.read_bytes()) == item["sha256"], item["path"]
        files.append(str(path))
    files.append(str(bundle / "CaTrustProbe.java"))
    classes = output / "classes"
    classes.mkdir()
    classpath = ":".join(jars)
    with (output / "compile.log").open("w") as log:
        subprocess.run([str(args.jdk.resolve() / "bin/javac"), "-sourcepath", "", "-cp", classpath, "-d", str(classes), *files], stdout=log, stderr=subprocess.STDOUT, check=True, timeout=60)
    result = subprocess.run([str(args.jdk.resolve() / "bin/java"), "-cp", str(classes) + ":" + classpath, "it.unimib.datai.nanofaas.modules.k8s.config.CaTrustProbe", str(bundle / "fixture-ca.pem")], capture_output=True, check=True, timeout=45, env={k: v for k, v in os.environ.items() if not k.startswith("KUBERNETES") and k != "KUBECONFIG"})
    canonical = "".join(json.dumps(json.loads(line), sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n" for line in result.stdout.decode().splitlines()).encode()
    (output / "results.jsonl").write_bytes(canonical)
    (output / "runtime.log").write_bytes(result.stderr)
    assert canonical == (bundle / "results.jsonl").read_bytes(), "Original outcome differs"
    print(json.dumps({"observations": 5, "sha256": digest(canonical), "original_sources": len(provenance["original_sources"]), "standins": len(provenance["standins"])}))


if __name__ == "__main__":
    main()
