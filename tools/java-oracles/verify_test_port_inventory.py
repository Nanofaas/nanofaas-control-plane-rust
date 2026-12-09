#!/usr/bin/env python3
"""Check nominal Java test references in the port matrix, without inferring parity."""

import argparse
from collections import Counter
import csv
from pathlib import Path
import re


def main():
    default_matrix = Path(__file__).resolve().parents[2] / "docs/testing/java-test-port"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("matrix", type=Path, nargs="?", default=default_matrix)
    matrix = parser.parse_args().matrix

    with (matrix / "java-cases.tsv").open(encoding="utf-8", newline="") as inventory:
        cases = list(csv.DictReader(inventory, delimiter="\t"))
    identities = {(case["source"], case["method"]) for case in cases}
    if not cases or len(identities) != len(cases):
        parser.exit(1, "Expected a nonempty inventory with unique source and method pairs.\n")

    references = set()
    for sheet in matrix.glob("*.md"):
        if sheet.name == "README.md":
            continue
        for span in re.findall(r"`([^`\n]+)`", sheet.read_text(encoding="utf-8")):
            references.update(re.findall(r"[A-Za-z_$][\w$]*(?:[./-][\w$-]+)*", span))
    qualified = {reference.rsplit("/", 1)[-1] for reference in references}
    names = {reference.rsplit(".", 1)[-1] for reference in qualified}
    simple_counts = Counter(case["method"].rsplit(".", 1)[-1] for case in cases)
    qualified_counts = Counter(case["method"] for case in cases)

    for case in cases:
        method = case["method"]
        name = method.rsplit(".", 1)[-1]
        if qualified_counts[method] > 1:
            module = case["source"].split("/src/test/", 1)[0]
            expected, scope = f"{module}/{method}", references
        elif simple_counts[name] > 1:
            expected, scope = method, qualified
        else:
            expected, scope = name, names
        if expected not in scope:
            parser.exit(1, f"Missing reference {expected} for {case['source']}:{case['line']}\n")

    annotations = Counter(case["annotation"] for case in cases)
    print(f"{len(cases)} cases with nominal references, {len(identities)} unique source and method pairs.")
    for annotation, count in sorted(annotations.items()):
        print(f"{annotation}: {count}")


if __name__ == "__main__":
    main()
