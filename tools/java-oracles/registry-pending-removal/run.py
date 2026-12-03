#!/usr/bin/env python3
"""Replay original registry/catalog pending-removal persistence, locally."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-repo", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--jar-dir", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    driver = bundle / "PendingRemovalReloadProbe.java"
    assert digest(driver) == provenance["driver_sha256"]
    assert digest(bundle / "results.json") == provenance["results_sha256"]
    jars = []
    for item in provenance["external_jars"]:
        found = next((p.resolve() for folder in args.jar_dir
                      if (p := folder / item["name"]).exists()
                      and digest(p) == item["sha256"]), None)
        assert found is not None, "Missing or different JAR: " + item["name"]
        jars.append(str(found))
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    source, classes = output / "src", output / "classes"
    source.mkdir()
    classes.mkdir()
    files = []
    for item in provenance["original_sources"]:
        data = subprocess.check_output(["git", "-C", str(args.java_repo.resolve()), "show",
                                        provenance["reference"] + ":" + item["path"]])
        assert hashlib.sha256(data).hexdigest() == item["sha256"], item["path"]
        path = source / Path(item["path"]).name
        path.write_bytes(data)
        files.append(str(path))
    cp = ":".join(jars)
    jdk = args.jdk.resolve() / "bin"
    with (output / "compile.log").open("w") as log:
        subprocess.run([str(jdk / "javac"), "-sourcepath", "", "-cp", cp,
                        "-d", str(classes), *files, str(driver)],
                       stdout=log, stderr=subprocess.STDOUT, check=True, timeout=60)
    result = subprocess.run([str(jdk / "java"), "-cp", str(classes) + ":" + cp,
                             "it.unimib.datai.nanofaas.controlplane.registry.PendingRemovalReloadProbe",
                             str(output / "catalog/functions.json")],
                            capture_output=True, check=True, timeout=30)
    (output / "results.json").write_bytes(result.stdout)
    (output / "runtime.log").write_bytes(result.stderr)
    assert result.stdout == (bundle / "results.json").read_bytes(), "Observation differs"
    print(json.dumps({"original_sources": len(files), "validation_stub": True,
                      "result_sha256": digest(output / "results.json")}))


if __name__ == "__main__":
    main()
