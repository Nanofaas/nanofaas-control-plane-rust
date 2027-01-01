#!/usr/bin/env python3
"""Run the Java CLI OpenAPI probe matrix against Rust recipe binaries."""

from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import shlex
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

JAVA_COMMIT = "e0cb0c633e58bdab25f05b6bcb441650e0c22026"


def verify_reference(actual: str, expected: str) -> None:
    if actual != expected:
        raise RuntimeError(f"Java reference SHA mismatch: expected {expected}; found {actual}")


def load_oracle(java_root: Path, expected_java_sha: str):
    revision = subprocess.run(["git", "-C", str(java_root), "rev-parse", "HEAD"],
                              check=True, capture_output=True, text=True).stdout.strip()
    verify_reference(revision, expected_java_sha)
    status = subprocess.run(["git", "-C", str(java_root), "status", "--porcelain"],
                            check=True, capture_output=True, text=True).stdout
    if status:
        raise RuntimeError(f"Java CLI reference checkout is dirty: {java_root}")
    print(f"Java CLI reference: {revision}", flush=True)

    script = java_root / "scripts" / "verify-cli-api.py"
    if not script.is_file():
        raise RuntimeError(f"Incompatible Java CLI reference: probe script is missing at {script}")
    spec = importlib.util.spec_from_file_location("java_cli_api_oracle", script)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Incompatible Java CLI reference: cannot load {script}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    except (ImportError, OSError, SyntaxError) as error:
        raise RuntimeError(f"Incompatible Java CLI reference: cannot import {script}: {error}") from error
    return module


def launcher(bin_root: Path, recipe: str) -> Path:
    path = bin_root / recipe / "nanofaas"
    if not path.is_file():
        raise FileNotFoundError(f"missing Rust {recipe} executable: {path}")
    return path.resolve()


def verify_unavailable_offline(core: Path, folder: Path) -> None:
    unavailable = {
        "replicas": ["fn", "replicas", "get", "echo"],
        "resources": ["fn", "resources", "get", "echo"],
        "p2p": ["p2p", "state", "get"],
        "offload status": ["offload", "status"],
        "enqueue": ["enqueue", "echo", "-d", "{}"],
        "runtime config": ["control-plane", "config", "get"],
        "forecast trace": ["forecast", "trace", "get"],
        "build metadata": ["build-metadata"],
        "routing flag": ["invoke", "echo", "-d", "{}", "--show-routing"],
    }
    for label, command in unavailable.items():
        result = subprocess.run([str(core), *command], cwd=folder, capture_output=True,
                                text=True, timeout=30)
        if result.returncode != 2:
            raise AssertionError(f"core {label} must exit 2 offline; got {result.returncode}: {result.stderr}")
        print(f"verified core {label} is unavailable offline")

    root_help = subprocess.run([str(core), "--help"], cwd=folder, capture_output=True,
                               text=True, timeout=30, check=True).stdout
    absent_from_root = ("p2p", "offload", "forecast", "build-metadata", "enqueue")
    present = [command for command in absent_from_root if command in root_help]
    if present:
        raise AssertionError(f"core help advertises unavailable commands: {present}")
    fn_help = subprocess.run([str(core), "fn", "--help"], cwd=folder, capture_output=True,
                             text=True, timeout=30, check=True).stdout
    if "replicas" in fn_help or "resources" in fn_help:
        raise AssertionError("core fn help advertises managed deployment commands")
    invoke_help = subprocess.run([str(core), "invoke", "--help"], cwd=folder,
                                 capture_output=True, text=True, timeout=30, check=True).stdout
    if "--show-routing" in invoke_help:
        raise AssertionError("core invoke help advertises unavailable --show-routing option")
    print("verified unavailable commands are absent from core help")


def rust_response(response):
    """Complete Java's sparse function mock with FunctionResponse defaults."""
    def complete(value):
        if isinstance(value, dict) and {"name", "image", "requestedExecutionMode",
                                        "effectiveExecutionMode"} <= value.keys():
            value = dict(value)
            value.setdefault("command", [])
            value.setdefault("env", {})
            value.setdefault("timeoutMs", 30_000)
            value.setdefault("concurrency", 4)
            value.setdefault("queueSize", 100)
            value.setdefault("maxRetries", 3)
        return value

    if isinstance(response, list):
        return [complete(value) for value in response]
    return complete(response)


def route_documents(root: Path, modules: set[str]) -> dict[str, dict]:
    source = root / "platform/control-plane/core/http/api"
    paths = [source / "openapi/core.json"]
    provider = root / "platform/modules/managed-deployment/openapi/managed-deployment-provider.json"
    if any(module.split("--", 1)[0].endswith("-deployment-provider") for module in modules):
        if provider.is_file():
            paths.append(provider)
    for module in sorted(modules):
        paths.extend(sorted((root / "platform/modules" / module / "openapi").glob("*.json")))
    fragments = {}
    for path in paths:
        if path.stem in fragments:
            raise AssertionError(f"Duplicate OpenAPI fragment: {path}")
        fragments[path.stem] = json.loads(path.read_text())
    return fragments


def routes_for_recipe(root: Path, modules: set[str]) -> set[tuple[str, str]]:
    methods = {"get", "post", "put", "patch", "delete", "head", "options", "trace"}
    return {(method.upper(), path) for document in route_documents(root, modules).values()
            for path, path_item in document.get("paths", {}).items()
            for method in path_item if method.lower() in methods}


def verify_routes(recipe: str, java_routes: set[tuple[str, str]], rust_routes: set[tuple[str, str]]) -> None:
    if java_routes != rust_routes:
        missing_in_java = ", ".join(f"{method} {path}" for method, path in sorted(rust_routes - java_routes))
        missing_in_rust = ", ".join(f"{method} {path}" for method, path in sorted(java_routes - rust_routes))
        raise AssertionError(
            f"{recipe}: OpenAPI drift: Java is missing [{missing_in_java}]; Rust is missing [{missing_in_rust}]"
        )


# The Java contract is authoritative. Each entry is one place where the Rust server
# differs on purpose; anything else that differs fails.
_HEADER_CASE = "Rust lowercases header names (decision D10)"
_RUST_BUILD = "describes the Rust build"
_METADATA = "/components/schemas/BuildMetadataResponse/properties"
RUST_DIFFERENCES = {
    "core": {
        "/components/schemas/InvocationResponse/properties/headers/description": _HEADER_CASE,
        "/components/schemas/ExecutionStatus/properties/headers/description": _HEADER_CASE,
    },
    "build-metadata": {
        "/paths/~1modules~1build-metadata/get/description": _RUST_BUILD,
        f"{_METADATA}/runtime/description": _RUST_BUILD,
        **{f"{_METADATA}/build/properties/{name}/description": _RUST_BUILD
           for name in ("type", "variant", "optimization", "baseImages")},
        **{f"{_METADATA}/runtime/properties/{name}/description": _RUST_BUILD
           for name in ("architecture", "kernelVersion", "javaVersion", "vm", "garbageCollectors")},
    },
    "offload-one-shot": {
        "/x-nanofaas-overlays/0/patch/responses/408":
            "Java also sends the execution node on 408 but does not document it",
    },
}
JAVA_FRAGMENTS = {"managed-deployment-provider": "deployment-provider", "offload-one-shot": "offload",
                  "ordinary-offload": "offload"}
_ABSENT = object()


def document_differences(java, rust, path: str = "") -> dict[str, tuple]:
    """Every JSON pointer whose type, value or presence differs."""
    if isinstance(java, dict) and isinstance(rust, dict):
        java = {str(key): value for key, value in java.items()}
        found = {}
        for key in [*java, *(key for key in rust if key not in java)]:
            pointer = f"{path}/{key.replace('~', '~0').replace('/', '~1')}"
            found |= document_differences(java.get(key, _ABSENT), rust.get(key, _ABSENT), pointer)
        return found
    if isinstance(java, list) and isinstance(rust, list) and len(java) == len(rust):
        found = {}
        for index, pair in enumerate(zip(java, rust)):
            found |= document_differences(*pair, f"{path}/{index}")
        return found
    return {} if type(java) is type(rust) and java == rust else {path: (java, rust)}


def forwarding_only(fragment: dict) -> dict:
    """The filter in Java's offload/build.gradle for builds without one-shot."""
    fragment = copy.deepcopy(fragment)
    fragment["paths"] = {path: item for path, item in fragment["paths"].items()
                         if not path.startswith("/v1/admin/offload/one-shot/")}
    if not fragment["paths"]:
        del fragment["paths"]
    schemas = fragment["components"]["schemas"]
    for name in [name for name in schemas if name.startswith("OneShot")]:
        del schemas[name]
    for overlay in fragment["x-nanofaas-overlays"]:
        if overlay["patch"].get("description", "").startswith("With one-shot routing,"):
            del overlay["patch"]["description"]
    return fragment


def verify_document(name: str, java: dict, rust: dict) -> None:
    found, allowed = document_differences(java, rust), RUST_DIFFERENCES.get(name, {})
    for pointer in found:
        print(f"OpenAPI {name}{pointer}: {allowed.get(pointer, 'UNEXPECTED')}")
    for pointer in found.keys() - allowed.keys():
        values = ["<absent>" if value is _ABSENT else repr(value)[:300] for value in found[pointer]]
        raise AssertionError(f"{name}: OpenAPI drift at {pointer}: Java {values[0]}; Rust {values[1]}")
    if stale := allowed.keys() - found.keys():
        raise AssertionError(f"{name}: these no longer differ from Java, remove them: {sorted(stale)}")


def verify_documents(java: dict[str, dict], rust: dict[str, dict]) -> None:
    for name, document in rust.items():
        source = java[JAVA_FRAGMENTS.get(name, name)]
        verify_document(name, forwarding_only(source) if name == "ordinary-offload" else source, document)
    if missing := java.keys() - {JAVA_FRAGMENTS.get(name, name) for name in rust}:
        raise AssertionError(f"Rust has no OpenAPI fragment for {sorted(missing)}")
    print(f"verified {len(rust)} OpenAPI fragments against Java")


def run(args: argparse.Namespace) -> None:
    oracle = load_oracle(args.java_root.resolve(), args.expected_java_sha)
    try:
        documents = oracle.load_documents()
        java_routes = oracle.route_keys(documents)
        java_profile_routes = {
            recipe: oracle.route_keys(oracle.selected_documents(recipe, documents))
            for recipe in oracle.MODULES
        }
        selected = set().union(*oracle.MODULES.values())
    except (AttributeError, KeyError, OSError, TypeError, ValueError) as error:
        raise RuntimeError(f"Incompatible Java CLI reference: cannot read the OpenAPI contract: {error}") from error
    root = Path(__file__).resolve().parents[1]
    for recipe, modules in oracle.MODULES.items():
        verify_routes(recipe, java_profile_routes[recipe], routes_for_recipe(root, modules))
    fragments = route_documents(root, selected)
    verify_routes("all profiles", java_routes, oracle.route_keys(fragments))
    verify_documents(documents, fragments)
    try:
        oracle.verify_route_matrix(documents)
    except (AssertionError, AttributeError, KeyError, TypeError, ValueError) as error:
        raise RuntimeError(f"Incompatible Java CLI reference: invalid probe matrix: {error}") from error
    request = fragments["core"]["components"]["schemas"]["InvocationRequest"]
    if "input" not in request["required"] or {"type": "null"} in request["properties"]["input"]["oneOf"]:
        raise AssertionError("The invocation input must be present and non-null")
    with tempfile.TemporaryDirectory(prefix="rust-cli-api-probe-") as temp_name:
        folder = Path(temp_name)
        oracle.fixtures(folder)
        launchers = {recipe: launcher(args.bin_root.resolve(), recipe) for recipe in oracle.MODULES}
        for recipe, binary in launchers.items():
            manifest = json.loads((binary.parent / "artifact-manifest.json").read_text())
            if set(manifest["modules"]) != oracle.MODULES[recipe]:
                raise AssertionError(f"{recipe}: CLI modules differ from the pinned Java selection")
        server = oracle.ProbeServer()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_port}/gateway/"
        try:
            for probe in oracle.PROBES:
                server.openapi = oracle.capability_document(probe.recipe, documents)
                server.response, server.status = rust_response(probe.response), probe.status
                server.response_headers = probe.headers
                server.requests.clear()
                result = subprocess.run([str(launchers[probe.recipe]), "--endpoint", url,
                                         *shlex.split(probe.command)], cwd=folder,
                                        capture_output=True, text=True, timeout=30)
                calls = [(m, p) for m, p, _, _ in server.requests]
                if result.returncode != 0 or len(server.requests) != 1:
                    raise AssertionError(f"{probe.recipe} {probe.command}: exit={result.returncode}, calls={calls}\n"
                                         f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}")
                oracle.verify_request(probe, server.requests[0], result, folder)
                print(f"verified {probe.recipe}: {probe.method} {probe.path}")
            oracle.verify_enqueue_overload(server, launchers["cli-admin"], url, folder)
            print("verified enqueue overload Retry-After")
            for command, status, response, diagnostic in [
                (["offload", "status"], 404, {}, "unavailable"),
                (["offload", "drain-and-release"], 200, False, ""),
                (["offload", "session", "activate", "s", "7"], 200, {"status": "FAILED"}, ""),
                (["offload", "config", "--revision", "0", "-f", "config.json"], 409,
                 {"error": "ONE_SHOT_CONFLICT"}, "ONE_SHOT_CONFLICT"),
            ]:
                server.requests.clear()
                server.status, server.response, server.response_headers = status, response, ()
                result = subprocess.run([str(launchers["cli-offload"]), "--endpoint", url, *command],
                                        cwd=folder, capture_output=True, text=True, timeout=30)
                if result.returncode != 1 or len(server.requests) != 1 or diagnostic not in result.stderr:
                    raise AssertionError(f"{command} failure or retry mismatch: {result}")
                if status == 200 and json.loads(result.stdout) != response:
                    raise AssertionError(f"{command} lost response: {result}")
        except (AssertionError, ValueError, subprocess.TimeoutExpired) as error:
            raise AssertionError(f"Rust CLI behavior differs from the Java probe: {error}") from error
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
        try:
            verify_unavailable_offline(launchers["cli-core"], folder)
        except (AssertionError, subprocess.SubprocessError) as error:
            raise AssertionError(f"Unexpected Rust CLI behavior in cli-core: {error}") from error
    print(f"verified {len(oracle.PROBES)} operations, module overlays, routing and headers")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-root", type=Path, required=True,
                        help="read-only Java checkout at the expected reference commit")
    parser.add_argument("--expected-java-sha", default=JAVA_COMMIT,
                        help="expected full Java commit SHA (default: %(default)s)")
    parser.add_argument("--bin-root", type=Path, required=True,
                        help="Rust build root containing cli-{core,admin,offload}/nanofaas")
    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()
