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
import math
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
SCENARIO_SCHEMA_VERSION = 1
VALIDATORS = {"uuid", "timestamp", "nonempty-string"}
STAGES = {"M1", "M2"}
HTTP_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}

MANIFEST_REQUIRED_KEYS = {"schemaVersion", "sourceCommit", "sources", "cases"}
MANIFEST_KEYS = MANIFEST_REQUIRED_KEYS | {"scenarios"}
SCENARIO_FILE_KEYS = {
    "schemaVersion",
    "sourceCommit",
    "scenarios",
    "configuration",
    "precedence",
}
SCENARIO_KEYS = {
    "id",
    "stage",
    "area",
    "sources",
    "preconditions",
    "steps",
    "observations",
    "decision",
}
SCENARIO_SOURCE_KEYS = {"path", "sha256", "testMethods"}
SCENARIO_STEP_KEYS = {"description", "request", "expected"}
OBSERVATION_KEYS = {"name", "value"}
CONFIGURATION_KEYS = {
    "property",
    "env",
    "default",
    "status",
    "rustM1",
    "source",
    "module",
    "diagnostic",
}
SCENARIO_AREAS = {
    "callback",
    "retry",
    "idempotency",
    "catalog",
    "configuration",
    "lifecycle",
    "sdk",
}
CONFIGURATION_STATUSES = {"supported", "module-gated", "unsupported", "semantic-only"}
RUST_STATUSES = {"constant", "flag", "not-read", "rejected", "implemented"}
CONFIGURATION_PRECEDENCE = [
    "command-line",
    "java-system-properties",
    "environment",
    "application.yml",
    "property-class-defaults",
]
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
PROPERTY_RE = re.compile(r"^[a-z][a-z0-9.-]*$")
ENV_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")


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


def _canonical_environment_name(property_name: str) -> str:
    """Spring Boot's canonical environment spelling for a lower-case kebab property."""
    return property_name.upper().replace(".", "_").replace("-", "")


def _validate_scalar(value: Any, label: str) -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ContractError(f"{label} must be a finite JSON number")
        return
    raise ContractError(f"{label} must be a JSON scalar")


def _validate_scenario_source(
    value: Any,
    label: str,
    sources: dict[str, Path],
    hashes: dict[str, str],
) -> None:
    source = _require_object(value, label, SCENARIO_SOURCE_KEYS)
    path = _require_string(source["path"], f"{label}.path")
    if path not in sources:
        raise ContractError(f"{label}.path {path!r} is not declared in sources")
    digest = _require_string(source["sha256"], f"{label}.sha256")
    if not HASH_RE.fullmatch(digest):
        raise ContractError(f"{label}.sha256 has an invalid SHA-256 hash: {digest!r}")
    if hashes[path] != digest:
        raise ContractError(
            f"{label}.sha256 hash mismatch for {path}: "
            f"scenario {digest} != manifest {hashes[path]}"
        )
    methods = _require_list(source["testMethods"], f"{label}.testMethods")
    try:
        text = sources[path].read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ContractError(f"{label}.path {path!r} is not readable UTF-8: {exc}") from exc
    declared = {match.group(1) for match in TEST_DECLARATION_RE.finditer(text)}
    for index, method in enumerate(methods):
        method_label = f"{label}.testMethods[{index}]"
        method = _require_string(method, method_label)
        if method not in declared:
            raise ContractError(
                f"{method_label} {method!r} is not a declared test method in {path}"
            )


def _validate_scenario(
    value: Any,
    index: int,
    sources: dict[str, Path],
    hashes: dict[str, str],
    seen_ids: set[str],
) -> None:
    label = f"scenario[{index}]"
    scenario = _require_object(value, label, SCENARIO_KEYS)
    scenario_id = _require_string(scenario["id"], f"{label}.id")
    if scenario_id in seen_ids:
        raise ContractError(f"duplicate scenario id: {scenario_id}")
    seen_ids.add(scenario_id)
    label = f"scenario {scenario_id!r}"

    stage = _require_string(scenario["stage"], f"{label}.stage")
    if stage != "M2":
        raise ContractError(f"{label}.stage must be 'M2'")
    area = _require_string(scenario["area"], f"{label}.area")
    if area not in SCENARIO_AREAS:
        raise ContractError(f"{label}.area must be one of {sorted(SCENARIO_AREAS)}")

    raw_sources = _require_list(scenario["sources"], f"{label}.sources")
    if not raw_sources:
        raise ContractError(f"{label}.sources must not be empty")
    for source_index, source in enumerate(raw_sources):
        _validate_scenario_source(
            source, f"{label}.sources[{source_index}]", sources, hashes
        )

    preconditions = _require_list(scenario["preconditions"], f"{label}.preconditions")
    for precondition_index, precondition in enumerate(preconditions):
        _require_string(
            precondition, f"{label}.preconditions[{precondition_index}]"
        )

    steps = _require_list(scenario["steps"], f"{label}.steps")
    for step_index, step in enumerate(steps):
        step_label = f"{label}.steps[{step_index}]"
        step = _require_object(step, step_label, SCENARIO_STEP_KEYS)
        _require_string(step["description"], f"{step_label}.description")
        _validate_request(step["request"], f"{step_label}.request")
        _validate_expected(step["expected"], f"{step_label}.expected")

    observations = _require_list(scenario["observations"], f"{label}.observations")
    for observation_index, observation in enumerate(observations):
        observation_label = f"{label}.observations[{observation_index}]"
        observation = _require_object(observation, observation_label, OBSERVATION_KEYS)
        _require_string(observation["name"], f"{observation_label}.name")
        _validate_scalar(observation["value"], f"{observation_label}.value")

    if len(steps) + len(observations) < 2:
        raise ContractError(
            f"{label} must be multistep: at least two steps or observations; "
            "a single-request fixture would misrepresent this contract"
        )

    decision = scenario["decision"]
    if decision is None:
        raise ContractError(f"{label}.decision is required for a frozen M2 scenario")
    _validate_decision(decision, f"{label}.decision", set(sources))


def _validate_configuration_entry(
    value: Any,
    index: int,
    sources: dict[str, Path],
    seen_properties: set[str],
) -> None:
    label = f"configuration[{index}]"
    entry = _require_object(value, label, CONFIGURATION_KEYS)
    property_name = _require_string(entry["property"], f"{label}.property")
    if not PROPERTY_RE.fullmatch(property_name):
        raise ContractError(
            f"{label}.property {property_name!r} is not a canonical lower-case "
            "kebab-case property name"
        )
    if property_name in seen_properties:
        raise ContractError(f"duplicate configuration property: {property_name}")
    seen_properties.add(property_name)

    env_name = _require_string(entry["env"], f"{label}.env")
    if not ENV_RE.fullmatch(env_name):
        raise ContractError(
            f"{label}.env {env_name!r} is not an upper-case environment name"
        )
    canonical = _canonical_environment_name(property_name)
    if env_name != canonical:
        raise ContractError(
            f"{label}.env {env_name!r} is not the canonical environment spelling "
            f"{canonical!r} for {property_name!r}"
        )

    _validate_scalar(entry["default"], f"{label}.default")
    status = _require_string(entry["status"], f"{label}.status")
    if status not in CONFIGURATION_STATUSES:
        raise ContractError(
            f"{label}.status must be one of {sorted(CONFIGURATION_STATUSES)}"
        )
    rust_status = _require_string(entry["rustM1"], f"{label}.rustM1")
    if rust_status not in RUST_STATUSES:
        raise ContractError(
            f"{label}.rustM1 must be one of {sorted(RUST_STATUSES)}"
        )
    source = _require_string(entry["source"], f"{label}.source")
    if source not in sources:
        raise ContractError(f"{label}.source {source!r} is not declared in sources")

    module = entry["module"]
    if module is not None:
        _require_string(module, f"{label}.module")
    diagnostic = entry["diagnostic"]
    if diagnostic is not None:
        _require_string(diagnostic, f"{label}.diagnostic")
    if status == "module-gated" and module is None:
        raise ContractError(
            f"{label}.module is required when status is 'module-gated'"
        )
    if status in {"unsupported", "semantic-only"} and diagnostic is None:
        raise ContractError(
            f"{label}.diagnostic is required when status is {status!r}; "
            "unsupported settings must be diagnosed, not silently ignored"
        )


def _validate_scenarios_file(
    path: Path,
    manifest_source_commit: str,
    sources: dict[str, Path],
    hashes: dict[str, str],
) -> tuple[int, int]:
    payload = _load_json(path, "scenarios file")
    payload = _require_object(payload, "scenarios file", SCENARIO_FILE_KEYS)

    version = _require_int(payload["schemaVersion"], "scenarios.schemaVersion")
    if version != SCENARIO_SCHEMA_VERSION:
        raise ContractError(
            f"unsupported scenario schema version {version!r}; this checker understands "
            f"schemaVersion {SCENARIO_SCHEMA_VERSION}"
        )
    source_commit = _require_string(
        payload["sourceCommit"], "scenarios.sourceCommit"
    )
    if not COMMIT_RE.fullmatch(source_commit):
        raise ContractError(
            "scenarios.sourceCommit is not a 40-character git SHA: "
            f"{source_commit!r}"
        )
    if source_commit != manifest_source_commit:
        raise ContractError(
            "scenarios sourceCommit mismatch: "
            f"{source_commit} != manifest {manifest_source_commit}"
        )

    precedence = _require_list(payload["precedence"], "scenarios.precedence")
    if precedence != CONFIGURATION_PRECEDENCE:
        raise ContractError(
            f"scenarios.precedence must be exactly {CONFIGURATION_PRECEDENCE}; "
            f"got {precedence!r}"
        )

    raw_scenarios = _require_list(payload["scenarios"], "scenarios.scenarios")
    if not raw_scenarios:
        raise ContractError("scenarios.scenarios must not be empty")
    seen_ids: set[str] = set()
    for index, scenario in enumerate(raw_scenarios):
        _validate_scenario(scenario, index, sources, hashes, seen_ids)

    raw_configuration = _require_list(
        payload["configuration"], "scenarios.configuration"
    )
    if not raw_configuration:
        raise ContractError(
            "scenarios.configuration must not be empty: the M2 configuration "
            "inventory is part of the frozen contract"
        )
    seen_properties: set[str] = set()
    for index, entry in enumerate(raw_configuration):
        _validate_configuration_entry(entry, index, sources, seen_properties)

    return len(raw_scenarios), len(raw_configuration)


def _validate_manifest(manifest_path: Path, source: Path) -> tuple[int, int, int]:
    if not source.exists():
        raise ContractError(f"source checkout is missing: {source}")
    if not source.is_dir():
        raise ContractError(f"source checkout is not a directory: {source}")
    if not manifest_path.is_file():
        raise ContractError(f"manifest is missing: {manifest_path}")

    manifest = _load_json(manifest_path, "manifest")
    if not isinstance(manifest, dict):
        raise ContractError("manifest must be a JSON object")
    unknown = sorted(set(manifest) - MANIFEST_KEYS)
    if unknown:
        raise ContractError(f"manifest has unknown field(s): {unknown}")
    missing = sorted(MANIFEST_REQUIRED_KEYS - set(manifest))
    if missing:
        raise ContractError(f"manifest is missing field(s): {missing}")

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

    scenario_count = 0
    configuration_count = 0
    if "scenarios" in manifest:
        # An explicit null must not silently disable the M2 inventory.
        scenarios_name = _require_string(
            manifest["scenarios"], "manifest.scenarios"
        )
        scenarios_path = _resolve_inside(
            manifest_path.parent, scenarios_name, "scenarios file"
        )
        if not scenarios_path.is_file():
            raise ContractError(f"scenarios file is missing: {scenarios_name}")
        scenario_count, configuration_count = _validate_scenarios_file(
            scenarios_path, source_commit, sources, raw_sources
        )

    return len(cases), scenario_count, configuration_count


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
        cases, scenarios, configuration = _validate_manifest(
            manifest_path, args.source
        )
    except ContractError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(
        f"verified {cases} contract case(s), {scenarios} M2 scenario(s), "
        f"{configuration} configuration key(s) from {manifest_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
