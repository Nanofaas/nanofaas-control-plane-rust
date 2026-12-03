#!/usr/bin/env python3
"""Replay the unchanged original Java Kubernetes resource-builder oracle.

Extracts the exact sources at the pinned reference with `git show`, verifies SHA-256 hashes,
compiles them with `javac -sourcepath ''` against explicit binary JARs, runs the original
builder, and writes canonicalized JSON rows. No source is patched or reimplemented.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    """Sort JSON object keys only; preserve array order, numbers, and strings."""
    if isinstance(value, dict):
        return {key: canonical(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [canonical(item) for item in value]
    return value


def load_json(path):
    return json.loads(path.read_text())


def check_input_env(input_obj, label):
    if "envEntries" not in input_obj:
        raise AssertionError(f"{label}: missing envEntries")
    env = input_obj.get("env")
    entries = input_obj["envEntries"]
    if env is None:
        if entries is not None:
            raise AssertionError(f"{label}: envEntries must be null when env is null")
        return
    if not isinstance(entries, list):
        raise AssertionError(f"{label}: envEntries must be an ordered list")
    mapping = {}
    for entry in entries:
        mapping[entry["key"]] = entry["value"]
    if mapping != env:
        raise AssertionError(f"{label}: envEntries do not match env")
    if len(mapping) != len(entries):
        raise AssertionError(f"{label}: duplicate envEntries keys")


def assert_env_order(rows):
    expected_orders = {
        "env-order": ["B", "A", "C"],
        "reserved-env-filtered": ["FUNCTION_NAME", "WARM", "TIMEOUT_MS", "EXECUTION_MODE",
                                  "WATCHDOG_CMD", "CALLBACK_URL", "CUSTOM"],
    }
    binding_orders = {
        "binding-env-order": ["Z_BASE", "A_USE"],
        "binding-env-order-reversed": ["A_USE", "Z_BASE"],
    }
    for row in rows:
        ident = row["id"]
        if ident.startswith("binding-"):
            input_obj = row["input"]
            raw_order = input_obj["rawEnvOrder"]
            if raw_order != binding_orders[ident]:
                raise AssertionError(f"{ident}: unexpected rawEnvOrder {raw_order}")
            raw_json = input_obj["rawJson"]
            positions = [raw_json.find('"' + key + '"') for key in raw_order]
            if any(position < 0 for position in positions) or positions != sorted(positions):
                raise AssertionError(f"{ident}: raw JSON does not contain keys in rawEnvOrder")
            entries = input_obj["boundEnvEntries"]
            if entries is None:
                if row.get("exception") is None:
                    raise AssertionError(f"{ident}: missing boundEnvEntries without exception")
                continue
            if [entry["key"] for entry in entries] != raw_order:
                raise AssertionError(
                    f"{ident}: bound env order {[entry['key'] for entry in entries]} "
                    f"!= raw order {raw_order}")
            continue
        if ident == "timeout-change-before-after":
            check_input_env(row["input"]["before"], ident + ".before")
            check_input_env(row["input"]["after"], ident + ".after")
        else:
            check_input_env(row["input"], ident)
        if ident in expected_orders:
            entries = row["input"]["envEntries"]
            order = [entry["key"] for entry in entries]
            if order != expected_orders[ident]:
                raise AssertionError(f"{ident}: env order {order} != {expected_orders[ident]}")


def verify(path, expected, label):
    actual = digest(path.read_bytes())
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected}, got {actual}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-repo", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--deps", type=Path, default=None)
    parser.add_argument("--spring-boot-jar", type=Path, default=None)
    parser.add_argument("--spring-core-jar", type=Path, default=None)
    parser.add_argument("--jakarta-validation-jar", type=Path, default=None)
    parser.add_argument("--expected", type=Path, default=None,
                        help="optional checked results.jsonl to compare byte-for-byte")
    args = parser.parse_args()

    bundle = Path(__file__).resolve().parent
    provenance = load_json(bundle / "provenance.json")
    verify(bundle / provenance["driver"]["path"], provenance["driver"]["sha256"], "driver")

    deps = (args.deps or bundle / "deps").resolve()
    java_probes = bundle.parent / "java-probes"
    spring_boot = (args.spring_boot_jar or java_probes / "spring-boot-4.2.0.jar").resolve()
    spring_core = (args.spring_core_jar or java_probes / "spring-core-7.1.0.jar").resolve()
    jakarta = (args.jakarta_validation_jar or
               java_probes / "jakarta.validation-api-3.1.1.jar").resolve()

    jars = []
    for entry in provenance["jars"]:
        path = deps / entry["name"]
        verify(path, entry["sha256"], entry["coordinate"])
        jars.append(path)
    for entry in provenance["external_jars"]:
        path = {"spring-boot-4.2.0.jar": spring_boot,
                "spring-core-7.1.0.jar": spring_core,
                "jakarta.validation-api-3.1.1.jar": jakarta}[entry["name"]]
        verify(path, entry["sha256"], entry["coordinate"])
        jars.append(path)

    output = args.output.resolve()
    if output.exists():
        raise SystemExit(f"output directory already exists: {output}")
    output.mkdir(parents=True)
    src = output / "src"
    src.mkdir()
    classes = output / "classes"
    classes.mkdir()

    sources = []
    for entry in provenance["original_sources"]:
        data = subprocess.check_output([
            "git", "-C", str(args.java_repo.resolve()), "show",
            provenance["reference"] + ":" + entry["path"]
        ])
        if digest(data) != entry["sha256"]:
            raise AssertionError(f"source hash mismatch: {entry['path']}")
        path = src / Path(entry["path"]).name
        path.write_bytes(data)
        sources.append(str(path))

    driver = bundle / provenance["driver"]["path"]
    classpath = os.pathsep.join(str(path) for path in jars)
    jdk_bin = args.jdk.resolve() / "bin"
    javac = subprocess.run([
        str(jdk_bin / "javac"), "-sourcepath", "", "-encoding", "UTF-8",
        "-d", str(classes), "-cp", classpath, *sources, str(driver)
    ], capture_output=True, text=True, timeout=60)
    (output / "javac.stdout").write_text(javac.stdout)
    (output / "javac.stderr").write_text(javac.stderr)
    if javac.returncode != 0:
        raise SystemExit(f"javac failed ({javac.returncode}); see {output / 'javac.stderr'}")

    java = subprocess.run([
        str(jdk_bin / "java"), "-cp", str(classes) + os.pathsep + classpath,
        "it.unimib.datai.nanofaas.modules.k8s.dispatch.ResourceBuilderOracle"
    ], capture_output=True, text=True, timeout=120)
    (output / "java.stdout").write_text(java.stdout)
    (output / "java.stderr").write_text(java.stderr)
    if java.returncode != 0:
        raise SystemExit(f"java failed ({java.returncode}); see {output / 'java.stderr'}")

    rows = []
    for line_number, line in enumerate(java.stdout.splitlines(), 1):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError as error:
            raise SystemExit(f"non-JSON stdout line {line_number}: {line!r}: {error}")
    if not rows:
        raise SystemExit("no rows emitted")

    canonical_rows = [canonical(row) for row in rows]
    assert_env_order(canonical_rows)
    results_jsonl = "".join(
        json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n"
        for row in canonical_rows
    ).encode("utf-8")
    (output / "results.jsonl").write_bytes(results_jsonl)

    metadata = {
        "reference": provenance["reference"],
        "driver_sha256": provenance["driver"]["sha256"],
        "source_sha256": [{"path": e["path"], "sha256": e["sha256"]}
                          for e in provenance["original_sources"]],
        "jar_sha256": [{"name": e["name"], "sha256": e["sha256"]}
                       for e in provenance["jars"] + provenance["external_jars"]],
        "row_count": len(canonical_rows),
        "javac_exit_code": javac.returncode,
        "java_exit_code": java.returncode,
        "java_stderr_bytes": len(java.stderr.encode("utf-8")),
        "java_stderr_sha256": digest(java.stderr.encode("utf-8")),
        "results_jsonl_sha256": digest(results_jsonl),
    }
    results = canonical({"metadata": metadata, "rows": canonical_rows})
    (output / "results.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    )

    if args.expected is not None:
        expected = args.expected.resolve().read_bytes()
        if results_jsonl != expected:
            raise SystemExit(f"results differ from expected fixture: {args.expected}")

    print(json.dumps({
        "rows": len(canonical_rows),
        "results_jsonl_sha256": digest(results_jsonl),
        "javac_exit_code": javac.returncode,
        "java_exit_code": java.returncode,
        "output": str(output),
    }, sort_keys=True))


if __name__ == "__main__":
    main()
