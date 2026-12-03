#!/usr/bin/env python3
"""Check nullable imagePullSecrets through CLI JSON/YAML, catalog and restart."""
import argparse
import json
from pathlib import Path
import tempfile

from check_environment_order_local import apply, get, server


def check(server_binary, cli_binary):
    mixed = [None, "", "  secret  ", "secret", "secret", None]
    cases = {"mixed-json": mixed, "mixed-yaml": mixed, "null-list": None,
             "empty-list": [], "all-null": [None, None]}
    with tempfile.TemporaryDirectory(prefix="nanofaas-pull-secrets-review-") as temporary:
        root = Path(temporary)
        specs = []
        for name, secrets in cases.items():
            spec = {"name": name, "image": "unused", "executionMode": "EXTERNAL",
                    "endpointUrl": "http://127.0.0.1:1/", "maxRetries": 0,
                    "imagePullSecrets": secrets}
            if name == "mixed-yaml":
                path = root / (name + ".yaml")
                # JSON literals in a YAML flow sequence preserve null and quoted whitespace.
                path.write_text("\n".join(key + ": " + json.dumps(value)
                                           for key, value in spec.items()) + "\n")
            else:
                path = root / (name + ".json")
                path.write_text(json.dumps(spec))
            specs.append(path)
        with server(server_binary, root) as endpoint:
            for path in specs:
                apply(cli_binary, root, endpoint, path)
            for name, expected in cases.items():
                assert get(cli_binary, root, endpoint, name).get("imagePullSecrets") == expected, name
            # Reapply must treat the same nullable list as unchanged.
            before = (root / "state/functions.json").read_bytes()
            for path in specs:
                apply(cli_binary, root, endpoint, path)
            assert (root / "state/functions.json").read_bytes() == before
        catalog = json.loads((root / "state/functions.json").read_text())
        saved = {entry["spec"]["name"]: entry["spec"].get("imagePullSecrets")
                 for entry in catalog["functions"]}
        assert saved == cases, saved
        with server(server_binary, root) as endpoint:
            for name, expected in cases.items():
                assert get(cli_binary, root, endpoint, name).get("imagePullSecrets") == expected, name
    print(json.dumps({"status": "PASS", "cases": len(cases), "cli_formats": ["JSON", "YAML"],
                      "catalog_preserved": True, "restart_preserved": True,
                      "unchanged_reapply_preserved_catalog": True}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-binary", default="target/debug/nanofaas-control-plane")
    parser.add_argument("--cli-binary", default="target/debug/nanofaas")
    args = parser.parse_args()
    check(Path(args.server_binary).resolve(strict=True), Path(args.cli_binary).resolve(strict=True))
