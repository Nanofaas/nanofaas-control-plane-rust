#!/usr/bin/env python3
"""Replay the bounded original Java SLO/SOJOURN/properties oracle in a fresh directory."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--java-repo", type=Path, required=True)
    p.add_argument("--jdk", type=Path, required=True)
    p.add_argument("--dependency-cache", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    for name, field in (("SloSojournProbe.java", "drivers"), ("PropertiesProbe.java", "drivers")):
        entry = next(driver for driver in provenance[field] if driver["path"] == name)
        assert digest((bundle / name).read_bytes()) == entry["sha256"], name
    assert digest((bundle / "results.tsv").read_bytes()) == provenance["results_sha256"], "results.tsv"
    for standin in provenance["standins"]:
        assert digest((bundle / standin["path"]).read_bytes()) == standin["sha256"], standin["path"]
    jars = []
    for jar in provenance["external_jars"]:
        path = (args.dependency_cache.resolve() / jar["path"])
        assert digest(path.read_bytes()) == jar["sha256"], jar["path"]
        jars.append(str(path))
    cp = ":".join(jars)

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    src = output / "src"
    src.mkdir()
    sources = []
    for source in provenance["original_sources"]:
        data = subprocess.check_output(["git", "-C", str(args.java_repo.resolve()), "show",
                                        provenance["baseline"] + ":" + source["path"]])
        assert digest(data) == source["sha256"], source["path"]
        path = src / Path(source["output"]).name
        path.write_bytes(data)
        sources.append(str(path))
    stub = bundle / provenance["standins"][0]["path"]
    stub_path = src / "JsonIgnore.java"
    shutil.copyfile(stub, stub_path)
    sources.append(str(stub_path))
    sources.append(str(bundle / "SloSojournProbe.java"))
    sources.append(str(bundle / "PropertiesProbe.java"))

    classes = output / "classes"
    classes.mkdir()
    jdk = args.jdk.resolve() / "bin"
    subprocess.run([str(jdk / "javac"), "-sourcepath", "", "-d", str(classes),
                    "-cp", cp, *sources], check=True)
    slo = subprocess.check_output([
        str(jdk / "java"), "-cp", str(classes) + ":" + cp,
        "it.unimib.datai.nanofaas.modules.concurrencycontrol.SloSojournProbe"])
    properties = subprocess.run([
        str(jdk / "java"), "-cp", str(classes) + ":" + cp,
        "it.unimib.datai.nanofaas.modules.concurrencycontrol.PropertiesProbe"],
        check=True, capture_output=True)
    result = slo + properties.stdout
    (output / "results.tsv").write_bytes(result)
    assert result == (bundle / "results.tsv").read_bytes(), "Results differ from checked fixture"
    host = properties.stderr.decode()
    assert "availableProcessors=" in host, host
    assert "Exception" not in host, host
    (output / "host.txt").write_text(host)
    print(json.dumps({"observations": len(result.splitlines()), "sha256": digest(result)}))


if __name__ == "__main__":
    main()
