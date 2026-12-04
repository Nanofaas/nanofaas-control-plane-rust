#!/usr/bin/env python3
"""Replay original Fabric8 credential precedence with synthetic loopback inputs."""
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
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-repo", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--jar-dir", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / "provenance.json").read_text())
    for name, key in [
        ("CredentialPrecedenceProbe.java", "driver_sha256"),
        ("results.jsonl", "results_sha256"),
    ]:
        assert digest((bundle / name).read_bytes()) == provenance[key], name

    jars = []
    for item in provenance["external_jars"]:
        candidates = [folder / item["name"] for folder in args.jar_dir]
        jar = next(
            (p for p in candidates if p.exists() and digest(p.read_bytes()) == item["sha256"]),
            None,
        )
        assert jar is not None, "Missing or different JAR: " + item["name"]
        jars.append(str(jar.resolve()))

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    source = output / "src"
    source.mkdir()
    files = []
    for item in provenance["original_sources"]:
        data = subprocess.check_output(
            ["git", "-C", str(args.java_repo.resolve()), "show", provenance["baseline"] + ":" + item["path"]]
        )
        assert digest(data) == item["sha256"], item["path"]
        path = source / Path(item["path"]).name
        path.write_bytes(data)
        files.append(str(path))
    files.append(str(bundle / "CredentialPrecedenceProbe.java"))

    classes = output / "classes"
    classes.mkdir()
    classpath = ":".join(jars)
    env = safe_env()
    with (output / "compile.log").open("w") as log:
        subprocess.run(
            [str(args.jdk.resolve() / "bin/javac"), "-sourcepath", "", "-cp", classpath, "-d", str(classes), *files],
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
            "it.unimib.datai.nanofaas.modules.k8s.config.CredentialPrecedenceProbe",
        ],
        capture_output=True,
        check=True,
        timeout=45,
        env=env,
    )
    canonical = "".join(
        json.dumps(json.loads(line), sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
        for line in result.stdout.decode().splitlines()
    ).encode()
    (output / "results.jsonl").write_bytes(canonical)
    (output / "runtime.log").write_bytes(result.stderr)
    assert canonical == (bundle / "results.jsonl").read_bytes(), "Original outcome differs"
    print(
        json.dumps(
            {
                "observations": len(canonical.splitlines()),
                "sha256": digest(canonical),
                "original_sources": len(provenance["original_sources"]),
                "external_jars": len(jars),
            }
        )
    )


if __name__ == "__main__":
    main()
