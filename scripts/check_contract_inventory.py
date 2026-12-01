#!/usr/bin/env python3
"""Fail-closed validator for the frozen contract fixture inventory.

The manifest pins a source checkout commit and the SHA-256 of every consulted
file.  A mismatch, a duplicate key, an escaping path or a case whose cited Java
test does not exist makes the command fail with a non-zero exit status before a
fixture can be used by a harness.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
VALIDATORS = {"uuid", "timestamp", "nonempty-string"}
STAGES = {"M1", "M2"}
HTTP_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}

MANIFEST_KEYS = {"schemaVersion", "sourceCommit", "sources", "cases"}
CASE_KEYS = {
    "id",
    "sourcePath",
    "sourceTest",
    "stage",
    "setup",
    "request",
    "expected",
    "deviation",
    "decision",
}
SETUP_KEYS = {"functions", "upstream"}
UPSTREAM_KEYS = {"status", "headers", "bodyBase64", "delayMs"}
REQUEST_KEYS = {"method", "path", "headers", "json", "bodyBase64"}
EXPECTED_KEYS = {
    "status",
    "requiredHeaders",
    "forbiddenHeaders",
    "jsonSubset",
    "absentJsonPointers",
    "bodyBase64",
    "dynamicFields",
}
DEVIATION_KEYS = {"reason", "expectedForM1", "untilMilestone"}
DECISION_KEYS = {"reason", "chosenBehavior", "sourceReferences"}
SOURCE_TEST_KEYS = {"path", "name"}
FUNCTION_KEYS = {
    "name",
    "image",
    "command",
    "env",
    "resources",
    "timeoutMs",
    "concurrency",
    "queueSize",
    "maxRetries",
    "endpointUrl",
    "executionMode",
    "runtimeMode",
    "runtimeCommand",
    "scalingConfig",
    "imagePullSecrets",
    "offload",
}
EXECUTION_MODES = {"LOCAL", "EXTERNAL", "DEPLOYMENT"}

HASH_RE = re.compile(r"^[0-9a-f]{64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
TEST_DECLARATION_RE = re.compile(r"^\s*void\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*\(", re.MULTILINE)


class ContractError(Exception):
    """A manifest or fixture violates the frozen inventory contract."""


def _repository_root() -> Path:
    return Path(__file__).resolve().parents[1]


def default_manifest_path() -> Path:
    return _repository_root() / "tests" / "contracts" / "manifest.json"


def _no_duplicate_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ContractError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _reject_nonfinite_constant(value: str) -> Any:
    # json.loads accepts NaN/Infinity/-Infinity by default; a Rust consumer
    # parsing strict JSON must never be handed one of these.
    raise ValueError(f"non-finite JSON constant {value!r} is not allowed")


def _load_json(path: Path, label: str) -> Any:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ContractError(f"{label} is missing or unreadable: {path} ({exc})") from exc
    try:
        return json.loads(
            text,
            object_pairs_hook=_no_duplicate_pairs,
            parse_constant=_reject_nonfinite_constant,
        )
    except ContractError:
        raise
    except ValueError as exc:  # json.JSONDecodeError is a ValueError
        raise ContractError(f"{label} is not valid JSON: {path} ({exc})") from exc


def _require_object(value: Any, label: str, keys: set[str]) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ContractError(f"{label} must be a JSON object")
    unknown = sorted(set(value) - keys)
    if unknown:
        raise ContractError(f"{label} has unknown field(s): {unknown}")
    missing = sorted(keys - set(value))
    if missing:
        raise ContractError(f"{label} is missing field(s): {missing}")
    return value


def _require_string(value: Any, label: str, *, non_empty: bool = True) -> str:
    if not isinstance(value, str):
        raise ContractError(f"{label} must be a string")
    if non_empty and not value:
        raise ContractError(f"{label} must not be empty")
    return value


def _require_int(value: Any, label: str, *, minimum: int | None = None, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ContractError(f"{label} must be an integer")
    if minimum is not None and value < minimum:
        raise ContractError(f"{label} must be at least {minimum}")
    if maximum is not None and value > maximum:
        raise ContractError(f"{label} must be at most {maximum}")
    return value


def _require_list(value: Any, label: str) -> list[Any]:
    if not isinstance(value, list):
        raise ContractError(f"{label} must be an array")
    return value


def _resolve_inside(root: Path, relative: str, label: str) -> Path:
    _require_string(relative, label)
    candidate = Path(relative)
    if candidate.is_absolute():
        raise ContractError(f"{label} must be relative, not absolute: {relative}")
    if any(part == ".." for part in candidate.parts):
        raise ContractError(f"{label} must not contain '..': {relative}")
    root_resolved = root.resolve()
    target = (root_resolved / candidate).resolve()
    try:
        target.relative_to(root_resolved)
    except ValueError as exc:
        raise ContractError(f"{label} escapes its root: {relative}") from exc
    return target


def _validate_headers(value: Any, label: str) -> None:
    pairs = _require_list(value, label)
    for index, pair in enumerate(pairs):
        item_label = f"{label}[{index}]"
        if not isinstance(pair, list) or len(pair) != 2:
            raise ContractError(f"{item_label} must be a two-element array")
        _require_string(pair[0], f"{item_label}[0]", non_empty=True)
        _require_string(pair[1], f"{item_label}[1]", non_empty=False)


def _validate_base64(value: Any, label: str, *, nullable: bool) -> None:
    if value is None:
        if nullable:
            return
        raise ContractError(f"{label} must be a base64 string")
    _require_string(value, label, non_empty=False)
    try:
        base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as exc:
        raise ContractError(f"{label} is not valid base64") from exc


def _validate_pointer(value: Any, label: str) -> None:
    _require_string(value, label)
    if not value.startswith("/"):
        raise ContractError(f"{label} must be a JSON Pointer starting with '/'")


def _validate_required_headers(value: Any, label: str) -> None:
    if not isinstance(value, dict):
        raise ContractError(f"{label} must be a JSON object")
    for name, expectation in value.items():
        _require_string(name, f"{label} header name")
        if isinstance(expectation, str):
            continue
        if not isinstance(expectation, dict):
            raise ContractError(f"{label}.{name} must be a string or a validator object")
        _require_object(expectation, f"{label}.{name}", {"validator"})
        validator = _require_string(
            expectation["validator"], f"{label}.{name}.validator"
        )
        if validator not in VALIDATORS:
            raise ContractError(
                f"{label}.{name} has unknown validator {validator!r}; "
                f"expected one of {sorted(VALIDATORS)}"
            )


def _validate_expected(value: Any, label: str) -> None:
    expected = _require_object(value, label, EXPECTED_KEYS)
    _require_int(expected["status"], f"{label}.status", minimum=100, maximum=599)
    _validate_required_headers(expected["requiredHeaders"], f"{label}.requiredHeaders")
    forbidden = _require_list(expected["forbiddenHeaders"], f"{label}.forbiddenHeaders")
    for index, name in enumerate(forbidden):
        _require_string(name, f"{label}.forbiddenHeaders[{index}]")
    absent = _require_list(expected["absentJsonPointers"], f"{label}.absentJsonPointers")
    for index, pointer in enumerate(absent):
        _validate_pointer(pointer, f"{label}.absentJsonPointers[{index}]")
    dynamic = expected["dynamicFields"]
    if not isinstance(dynamic, dict):
        raise ContractError(f"{label}.dynamicFields must be a JSON object")
    for pointer, validator in dynamic.items():
        _validate_pointer(pointer, f"{label}.dynamicFields key")
        validator = _require_string(validator, f"{label}.dynamicFields.{pointer}")
        if validator not in VALIDATORS:
            raise ContractError(
                f"{label}.dynamicFields.{pointer} has unknown validator {validator!r}; "
                f"expected one of {sorted(VALIDATORS)}"
            )
    _validate_base64(expected["bodyBase64"], f"{label}.bodyBase64", nullable=True)
    json_subset = expected["jsonSubset"]
    body = expected["bodyBase64"]
    if json_subset is not None and body is not None:
        raise ContractError(
            f"{label} cannot set both jsonSubset and bodyBase64; "
            "use jsonSubset with bodyBase64 null, or bodyBase64 with jsonSubset null"
        )
    if json_subset is None and body is None:
        raise ContractError(
            f"{label} has no body expectation; use jsonSubset or bodyBase64 "
            "(an empty string means an empty body)"
        )


def _validate_function(value: Any, label: str) -> None:
    if not isinstance(value, dict):
        raise ContractError(f"{label} must be a JSON object")
    unknown = sorted(set(value) - FUNCTION_KEYS)
    if unknown:
        raise ContractError(f"{label} has unknown field(s): {unknown}")
    for required in ("name", "image"):
        if required not in value:
            raise ContractError(f"{label} is missing field {required!r}")
    _require_string(value["name"], f"{label}.name")
    _require_string(value["image"], f"{label}.image")
    if value.get("executionMode") is not None:
        execution_mode = _require_string(
            value["executionMode"], f"{label}.executionMode"
        )
        if execution_mode not in EXECUTION_MODES:
            raise ContractError(
                f"{label}.executionMode must be one of {sorted(EXECUTION_MODES)}"
            )
    if value.get("endpointUrl") is not None:
        _require_string(value["endpointUrl"], f"{label}.endpointUrl", non_empty=False)
    for field, minimum in (
        ("timeoutMs", 1),
        ("concurrency", 1),
        ("queueSize", 1),
        ("maxRetries", 0),
    ):
        if value.get(field) is not None:
            _require_int(value[field], f"{label}.{field}", minimum=minimum)


def _validate_setup(value: Any, label: str) -> None:
    setup = _require_object(value, label, SETUP_KEYS)
    functions = _require_list(setup["functions"], f"{label}.functions")
    for index, function in enumerate(functions):
        _validate_function(function, f"{label}.functions[{index}]")
    upstream = setup["upstream"]
    if upstream is None:
        return
    upstream = _require_object(upstream, f"{label}.upstream", UPSTREAM_KEYS)
    # An upstream may emit any three-digit status, including a deliberately
    # out-of-contract one such as 999 that the dispatcher must not pass through.
    _require_int(upstream["status"], f"{label}.upstream.status", minimum=100, maximum=999)
    _validate_headers(upstream["headers"], f"{label}.upstream.headers")
    _validate_base64(upstream["bodyBase64"], f"{label}.upstream.bodyBase64", nullable=False)
    _require_int(upstream["delayMs"], f"{label}.upstream.delayMs", minimum=0)


def _validate_request(value: Any, label: str) -> None:
    request = _require_object(value, label, REQUEST_KEYS)
    method = _require_string(request["method"], f"{label}.method")
    if method not in HTTP_METHODS:
        raise ContractError(f"{label}.method must be one of {sorted(HTTP_METHODS)}")
    path = _require_string(request["path"], f"{label}.path")
    if not path.startswith("/"):
        raise ContractError(f"{label}.path must start with '/'")
    _validate_headers(request["headers"], f"{label}.headers")
    _validate_base64(request["bodyBase64"], f"{label}.bodyBase64", nullable=True)
    if request["json"] is not None and request["bodyBase64"] is not None:
        raise ContractError(
            f"{label} body fields json and bodyBase64 are mutually exclusive"
        )


def _validate_decision(value: Any, label: str, sources: set[str]) -> None:
    decision = _require_object(value, label, DECISION_KEYS)
    _require_string(decision["reason"], f"{label}.reason")
    _require_string(decision["chosenBehavior"], f"{label}.chosenBehavior")
    references = _require_list(decision["sourceReferences"], f"{label}.sourceReferences")
    if not references:
        raise ContractError(f"{label}.sourceReferences must not be empty")
    for index, reference in enumerate(references):
        reference_label = f"{label}.sourceReferences[{index}]"
        reference = _require_string(reference, reference_label)
        path_part = reference
        if ":" in reference:
            base, suffix = reference.rsplit(":", 1)
            if suffix.isdigit():
                path_part = base
        if path_part not in sources:
            raise ContractError(
                f"{reference_label} {reference!r} is not declared in sources"
            )


def _validate_source_test(value: Any, label: str, sources: dict[str, Path]) -> None:
    source_test = _require_object(value, label, SOURCE_TEST_KEYS)
    path = _require_string(source_test["path"], f"{label}.path")
    name = _require_string(source_test["name"], f"{label}.name")
    if path not in sources:
        raise ContractError(f"{label}.path {path!r} is not declared in sources")
    try:
        text = sources[path].read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ContractError(
            f"{label}.path {path!r} is not readable UTF-8: {exc}"
        ) from exc
    declared = {match.group(1) for match in TEST_DECLARATION_RE.finditer(text)}
    if name not in declared:
        raise ContractError(
            f"{label} name {name!r} is not a declared test method in {path}"
        )


def _validate_case(
    value: Any,
    index: int,
    sources: dict[str, Path],
    seen_ids: set[str],
) -> None:
    label = f"case[{index}]"
    case = _require_object(value, label, CASE_KEYS)
    case_id = _require_string(case["id"], f"{label}.id")
    if case_id in seen_ids:
        raise ContractError(f"duplicate case id: {case_id}")
    seen_ids.add(case_id)
    label = f"case {case_id!r}"

    source_path = _require_string(case["sourcePath"], f"{label}.sourcePath")
    if source_path not in sources:
        raise ContractError(
            f"{label}.sourcePath {source_path!r} is not declared in sources"
        )

    stage = _require_string(case["stage"], f"{label}.stage")
    if stage not in STAGES:
        raise ContractError(f"{label}.stage must be one of {sorted(STAGES)}")

    _validate_setup(case["setup"], f"{label}.setup")
    _validate_request(case["request"], f"{label}.request")
    _validate_expected(case["expected"], f"{label}.expected")

    source_test = case["sourceTest"]
    decision = case["decision"]
    if source_test is None:
        if decision is None:
            raise ContractError(
                f"{label} has sourceTest null but no decision documenting the derivation"
            )
    else:
        _validate_source_test(source_test, f"{label}.sourceTest", sources)

    if decision is not None:
        _validate_decision(decision, f"{label}.decision", set(sources))

    deviation = case["deviation"]
    if deviation is not None:
        deviation = _require_object(deviation, f"{label}.deviation", DEVIATION_KEYS)
        _require_string(deviation["reason"], f"{label}.deviation.reason")
        _validate_expected(deviation["expectedForM1"], f"{label}.deviation.expectedForM1")
        if deviation["untilMilestone"] != "M2":
            raise ContractError(
                f"{label}.deviation.untilMilestone must be 'M2'"
            )
        if stage != "M1":
            raise ContractError(
                f"{label}.deviation is only meaningful for an M1 case"
            )


def _git_blob_sha256(source: Path, commit: str, relative: str) -> str:
    """SHA-256 of ``relative`` as committed at ``commit``, not of the working tree.

    ``git show`` is invoked with an argument list (no shell) so a manifest path
    cannot inject options. A path that is untracked at the pinned commit fails:
    the manifest is a statement about the baseline, not about local files.
    """
    try:
        result = subprocess.run(
            ["git", "-C", str(source), "show", f"{commit}:{relative}"],
            capture_output=True,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ContractError(
            f"cannot read {relative!r} at pinned commit {commit}: {exc}"
        ) from exc
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", "replace").strip() or "git show failed"
        raise ContractError(
            f"source file {relative!r} is not tracked at pinned commit {commit}: {detail}"
        )
    return hashlib.sha256(result.stdout).hexdigest()


def _git_head(source: Path) -> str:
    try:
        result = subprocess.run(
            ["git", "-C", str(source), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ContractError(f"cannot inspect source checkout git HEAD: {exc}") from exc
    if result.returncode != 0:
        raise ContractError(
            "source checkout is not a readable git repository: "
            + (result.stderr.strip() or result.stdout.strip() or "git rev-parse failed")
        )
    head = result.stdout.strip()
    if not COMMIT_RE.fullmatch(head):
        raise ContractError(f"source checkout HEAD is not a 40-character git SHA: {head!r}")
    return head


def _validate_manifest(manifest_path: Path, source: Path) -> int:
    if not source.exists():
        raise ContractError(f"source checkout is missing: {source}")
    if not source.is_dir():
        raise ContractError(f"source checkout is not a directory: {source}")
    if not manifest_path.is_file():
        raise ContractError(f"manifest is missing: {manifest_path}")

    manifest = _load_json(manifest_path, "manifest")
    manifest = _require_object(manifest, "manifest", MANIFEST_KEYS)

    version = _require_int(manifest["schemaVersion"], "manifest.schemaVersion")
    if version != SCHEMA_VERSION:
        raise ContractError(
            f"unsupported schema version {version!r}; this checker understands "
            f"schemaVersion {SCHEMA_VERSION}"
        )

    source_commit = _require_string(manifest["sourceCommit"], "manifest.sourceCommit")
    if not COMMIT_RE.fullmatch(source_commit):
        raise ContractError(
            f"manifest.sourceCommit is not a 40-character git SHA: {source_commit!r}"
        )

    actual_head = _git_head(source)
    if actual_head != source_commit:
        raise ContractError(
            "source baseline mismatch: checkout HEAD "
            f"{actual_head} != manifest sourceCommit {source_commit}"
        )

    raw_sources = manifest["sources"]
    if not isinstance(raw_sources, dict) or not raw_sources:
        raise ContractError("manifest.sources must be a non-empty JSON object")
    sources: dict[str, Path] = {}
    for relative, digest in raw_sources.items():
        _require_string(relative, "manifest.sources key")
        if not isinstance(digest, str) or not HASH_RE.fullmatch(digest):
            raise ContractError(
                f"manifest.sources[{relative!r}] has an invalid SHA-256 hash: {digest!r}"
            )
        path = _resolve_inside(source, relative, f"source path {relative!r}")
        if not path.is_file():
            raise ContractError(f"source file is missing: {relative}")
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual != digest:
            raise ContractError(
                f"hash mismatch for {relative}: manifest {digest} != actual {actual}"
            )
        # The working file alone is not provenance: a dirty checkout with a
        # refreshed manifest hash would otherwise masquerade as the baseline.
        blob = _git_blob_sha256(source, source_commit, relative)
        if blob != digest:
            raise ContractError(
                f"pinned baseline mismatch for {relative}: manifest {digest} != "
                f"git blob at sourceCommit {blob}"
            )
        sources[relative] = path

    cases_name = _require_string(manifest["cases"], "manifest.cases")
    cases_path = _resolve_inside(manifest_path.parent, cases_name, "cases file")
    if not cases_path.is_file():
        raise ContractError(f"cases file is missing: {cases_name}")
    cases = _load_json(cases_path, "cases file")
    if not isinstance(cases, list):
        raise ContractError(f"cases file must be a JSON array: {cases_name}")
    if not cases:
        raise ContractError(
            f"cases file is empty; a partial manifest is not a success: {cases_name}"
        )

    seen_ids: set[str] = set()
    for index, case in enumerate(cases):
        _validate_case(case, index, sources, seen_ids)
    return len(cases)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate the frozen contract fixture inventory."
    )
    parser.add_argument(
        "--source",
        required=True,
        type=Path,
        help="path to the pinned Java source checkout (read-only)",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help=(
            "manifest path; defaults to tests/contracts/manifest.json "
            "relative to this repository, not the current directory"
        ),
    )
    args = parser.parse_args(argv)

    manifest_path = (
        args.manifest.resolve() if args.manifest is not None else default_manifest_path()
    )
    try:
        count = _validate_manifest(manifest_path, args.source)
    except ContractError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"verified {count} contract case(s) from {manifest_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
