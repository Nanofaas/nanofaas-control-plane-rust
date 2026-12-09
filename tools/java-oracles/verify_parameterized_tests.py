#!/usr/bin/env python3
"""Run the parameterized methods of the pinned Java test inventory offline."""

import argparse
import csv
import json
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory


LISTENER = r"""
allprojects { project ->
    project.tasks.withType(Test).configureEach {
        afterTest { descriptor, result ->
            logger.lifecycle('NANOFAAS_TEST\t' + [project.path, descriptor.className, descriptor.name, result.resultType].join('\t'))
        }
    }
}
"""


def project_for(module):
    if module == "clients/cli":
        return ":nanofaas-cli"
    if module == "tools/build-tests":
        return ":"
    if module.startswith("platform/modules/"):
        return ":control-plane-modules:" + module.rsplit("/", 1)[-1]
    if module.startswith("platform/"):
        return ":" + module.rsplit("/", 1)[-1]
    return ":" + module.replace("/", ":")


def main():
    matrix = Path(__file__).resolve().parents[2] / "docs/testing/java-test-port/java-cases.tsv"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path, help="temporary pinned Java checkout")
    parser.add_argument("output", type=Path, help="JUnit invocation logs and summary location")
    args = parser.parse_args()
    reference = args.reference.resolve()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)

    methods = defaultdict(set)
    expected = set()
    with matrix.open(encoding="utf-8", newline="") as inventory:
        for case in csv.DictReader(inventory, delimiter="\t"):
            if case["annotation"] != "ParameterizedTest":
                continue
            module, source = case["source"].split("/src/test/java/", 1)
            package = source.rsplit("/", 1)[0].replace("/", ".")
            name, method = case["method"].rsplit(".", 1)
            project = project_for(module)
            qualified = f"{package}.{name.replace('.', '$')}"
            methods[project].add(f"{qualified}.{method}")
            expected.add((project, qualified, method))

    observed = defaultdict(Counter)
    gradle_status = {}
    with TemporaryDirectory(prefix="nanofaas-junit-listener-") as temporary:
        listener = Path(temporary) / "listener.gradle"
        listener.write_text(LISTENER, encoding="utf-8")
        for label, working_directory, projects in (
            ("main", reference, sorted(set(methods) - {":"})),
            ("build-tests", reference / "tools/build-tests", [":"]),
        ):
            command = [str(reference / "gradlew"), "--offline", "--console=plain", "--continue",
                       "-PjavaVersion=25", "--init-script", str(listener)]
            for project in projects:
                command.extend((f"{project.rstrip(':')}:test", "--rerun"))
                for method in sorted(methods[project]):
                    command.extend(("--tests", method))
            log = output / f"{label}.log"
            with log.open("w", encoding="utf-8") as stream:
                gradle_status[label] = subprocess.run(command, cwd=working_directory, stdout=stream,
                                                      stderr=subprocess.STDOUT).returncode
            for line in log.read_text(encoding="utf-8").splitlines():
                if line.startswith("NANOFAAS_TEST\t"):
                    _, project, qualified, name, outcome = line.split("\t")
                    observed[(project, qualified, name.split("(", 1)[0])][outcome] += 1

    rows = [{"project": project, "class": qualified, "method": method,
             "outcomes": dict(observed[(project, qualified, method)])}
            for project, qualified, method in sorted(expected)]
    unexpected = [list(key) for key in sorted(observed.keys() - expected)]
    (output / "summary.json").write_text(json.dumps({"gradle": gradle_status, "methods": rows,
                                                    "unexpected": unexpected}, indent=2) + "\n", encoding="utf-8")
    successful = sum(row["outcomes"].get("SUCCESS", 0) > 0 for row in rows)
    print(f"{successful}/{len(rows)} methods with successful invocations; {output / 'summary.json'}")
    return int(any(gradle_status.values()) or bool(unexpected) or successful != len(rows)
               or any(set(row["outcomes"]) != {"SUCCESS"} for row in rows))


if __name__ == "__main__":
    raise SystemExit(main())
