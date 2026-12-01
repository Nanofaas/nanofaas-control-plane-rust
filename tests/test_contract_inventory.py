"""Mutation tests for scripts/check_contract_inventory.py.

The checker is exercised against real temporary Git repositories and real file
hashes.  No validation function is mocked.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "check_contract_inventory.py"
SOURCE_JAVA = "src/main/java/example/Main.java"
SOURCE_TEST = "src/test/java/example/MainTest.java"
SOURCE_TEST_BODY = """\
package example;

class MainTest {
    @org.junit.jupiter.api.Test
    void testMethod() {
    }
}
"""
SOURCE_JAVA_BODY = """\
package example;

class Main {
}
"""


def _run_git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )


def _make_source_repo(root: Path, files: dict[str, str] | None = None) -> tuple[Path, str]:
    repo = root / "source"
    repo.mkdir()
    _run_git(repo, "init", "-q")
    _run_git(repo, "config", "user.email", "contract-tests@example.invalid")
    _run_git(repo, "config", "user.name", "Contract Tests")
    payload = files or {SOURCE_JAVA: SOURCE_JAVA_BODY, SOURCE_TEST: SOURCE_TEST_BODY}
    for relative, text in payload.items():
        path = repo / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    _run_git(repo, "add", "-A")
    _run_git(repo, "commit", "-q", "-m", "baseline")
    head = _run_git(repo, "rev-parse", "HEAD").stdout.strip()
    return repo, head


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


_UNSET = object()


def _case(
    *,
    case_id: str = "case-1",
    source_path: str = SOURCE_JAVA,
    source_test: dict[str, str] | None | object = _UNSET,
    decision: dict[str, object] | None = None,
    expected: dict[str, object] | None = None,
    request: dict[str, object] | None = None,
) -> dict[str, object]:
    return {
        "id": case_id,
        "sourcePath": source_path,
        "sourceTest": (
            {"path": SOURCE_TEST, "name": "testMethod"}
            if source_test is _UNSET
            else source_test
        ),
        "stage": "M1",
        "setup": {"functions": [], "upstream": None},
        "request": request if request is not None else {
            "method": "GET",
            "path": "/v1/functions",
            "headers": [],
            "json": None,
            "bodyBase64": None,
        },
        "expected": expected if expected is not None else {
            "status": 200,
            "requiredHeaders": {},
            "forbiddenHeaders": [],
            "jsonSubset": {"status": "success"},
            "absentJsonPointers": [],
            "bodyBase64": None,
            "dynamicFields": {},
        },
        "deviation": None,
        "decision": decision,
    }


def _write_manifest(
    root: Path,
    *,
    source_repo: Path,
    head: str,
    sources: dict[str, str],
    cases: list[dict[str, object]] | None = None,
    cases_file: str = "core-external.json",
    manifest_extra: dict[str, object] | None = None,
    case_text: str | None = None,
    scenario_text: str | None = None,
    scenarios_file: str = "m2-scenarios.json",
) -> Path:
    contracts = root / "contracts"
    contracts.mkdir(exist_ok=True)
    if case_text is None:
        case_text = json.dumps(cases if cases is not None else [_case()], indent=2)
    (contracts / cases_file).write_text(case_text, encoding="utf-8")
    manifest: dict[str, object] = {
        "schemaVersion": 1,
        "sourceCommit": head,
        "sources": sources,
        "cases": cases_file,
    }
    if scenario_text is not None:
        (contracts / scenarios_file).write_text(scenario_text, encoding="utf-8")
        manifest["scenarios"] = scenarios_file
    if manifest_extra:
        manifest.update(manifest_extra)
    manifest_path = contracts / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest_path


PRECEDENCE = [
    "command-line",
    "java-system-properties",
    "environment",
    "application.yml",
    "property-class-defaults",
]


def _scenario(
    *,
    scenario_id: str = "m2-scenario",
    sources: list[dict[str, object]] | None = None,
    steps: list[dict[str, object]] | None = None,
    observations: list[dict[str, object]] | None = None,
    decision: dict[str, object] | None = None,
    area: str = "retry",
) -> dict[str, object]:
    if sources is None:
        sources = [
            {"path": SOURCE_TEST, "sha256": "0" * 64, "testMethods": ["testMethod"]}
        ]
    if steps is None:
        steps = [
            {
                "description": "first request",
                "request": {
                    "method": "GET",
                    "path": "/v1/functions",
                    "headers": [],
                    "json": None,
                    "bodyBase64": None,
                },
                "expected": {
                    "status": 200,
                    "requiredHeaders": {},
                    "forbiddenHeaders": [],
                    "jsonSubset": {"status": "success"},
                    "absentJsonPointers": [],
                    "bodyBase64": None,
                    "dynamicFields": {},
                },
            },
            {
                "description": "second request",
                "request": {
                    "method": "GET",
                    "path": "/v1/functions",
                    "headers": [],
                    "json": None,
                    "bodyBase64": None,
                },
                "expected": {
                    "status": 200,
                    "requiredHeaders": {},
                    "forbiddenHeaders": [],
                    "jsonSubset": {"status": "success"},
                    "absentJsonPointers": [],
                    "bodyBase64": None,
                    "dynamicFields": {},
                },
            },
        ]
    if observations is None:
        observations = []
    if decision is None:
        decision = {
            "reason": "frozen M2 behaviour",
            "chosenBehavior": "documented",
            "sourceReferences": [SOURCE_TEST],
        }
    return {
        "id": scenario_id,
        "stage": "M2",
        "area": area,
        "sources": sources,
        "preconditions": ["a fresh process"],
        "steps": steps,
        "observations": observations,
        "decision": decision,
    }


def _configuration(
    *,
    property_name: str = "nanofaas.retry.initial-backoff",
    env: str = "NANOFAAS_RETRY_INITIALBACKOFF",
    default: object = "100ms",
    status: str = "supported",
    rust_m1: str = "not-read",
    source: str = SOURCE_JAVA,
    module: object = None,
    diagnostic: object = None,
) -> dict[str, object]:
    return {
        "property": property_name,
        "env": env,
        "default": default,
        "status": status,
        "rustM1": rust_m1,
        "source": source,
        "module": module,
        "diagnostic": diagnostic,
    }


def _scenario_document(
    *,
    head: str,
    scenarios: list[dict[str, object]],
    configuration: list[dict[str, object]] | None = None,
    precedence: list[str] | None = None,
) -> str:
    return json.dumps(
        {
            "schemaVersion": 1,
            "sourceCommit": head,
            "precedence": precedence if precedence is not None else PRECEDENCE,
            "scenarios": scenarios,
            "configuration": configuration
            if configuration is not None
            else [_configuration()],
        },
        indent=2,
    )


def _source_hashes(repo: Path, files: list[str]) -> dict[str, str]:
    return {relative: _sha256(repo / relative) for relative in files}


def _run_checker(
    source: Path,
    manifest: Path | None = None,
    *,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    args = [sys.executable, "-I", str(SCRIPT), "--source", str(source)]
    if manifest is not None:
        args.extend(["--manifest", str(manifest)])
    return subprocess.run(
        args,
        cwd=str(cwd if cwd is not None else source.parent),
        capture_output=True,
        text=True,
        timeout=30,
    )


class ContractInventoryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="contract-inventory-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.source, self.head = _make_source_repo(self.tmp)
        self.sources = _source_hashes(self.source, [SOURCE_JAVA, SOURCE_TEST])

    def assert_fails(self, result: subprocess.CompletedProcess[str], needle: str) -> None:
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(needle, result.stderr.lower())

    def test_valid_manifest_passes(self) -> None:
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=self.sources
        )
        result = _run_checker(self.source, manifest)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("verified 1", result.stdout)

    def test_manifest_option_is_used_from_an_unrelated_cwd(self) -> None:
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=self.sources
        )
        elsewhere = self.tmp / "elsewhere"
        elsewhere.mkdir()
        result = _run_checker(self.source, manifest, cwd=elsewhere)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_default_manifest_is_repository_relative_not_cwd(self) -> None:
        spec = importlib.util.spec_from_file_location("check_contract_inventory", SCRIPT)
        self.assertIsNotNone(spec)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)  # type: ignore[union-attr]
        original = Path.cwd()
        try:
            os.chdir(self.tmp)
            self.assertEqual(
                module.default_manifest_path(),
                REPO_ROOT / "tests" / "contracts" / "manifest.json",
            )
        finally:
            os.chdir(original)

    def test_duplicate_case_ids_fail(self) -> None:
        cases = [_case(case_id="same"), _case(case_id="same")]
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=self.sources, cases=cases
        )
        self.assert_fails(_run_checker(self.source, manifest), "duplicate")

    def test_duplicate_json_keys_fail(self) -> None:
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=self.sources
        )
        text = manifest.read_text(encoding="utf-8")
        manifest.write_text(
            text.replace('"schemaVersion": 1,', '"schemaVersion": 1, "schemaVersion": 1,'),
            encoding="utf-8",
        )
        self.assert_fails(_run_checker(self.source, manifest), "duplicate")

    def test_duplicate_keys_in_case_file_fail(self) -> None:
        case_text = (
            '[{"id":"a","id":"b","sourcePath":"%s","sourceTest":null,"stage":"M1",'
            '"setup":{"functions":[],"upstream":null},'
            '"request":{"method":"GET","path":"/v1/functions","headers":[],"json":null,"bodyBase64":null},'
            '"expected":{"status":200,"requiredHeaders":{},"forbiddenHeaders":[],"jsonSubset":{},"absentJsonPointers":[],"bodyBase64":null,"dynamicFields":{}},'
            '"deviation":null,"decision":{"reason":"x","chosenBehavior":"y","sourceReferences":["%s"]}}]'
            % (SOURCE_JAVA, SOURCE_JAVA)
        )
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            case_text=case_text,
        )
        self.assert_fails(_run_checker(self.source, manifest), "duplicate")

    def test_missing_source_file_fails(self) -> None:
        sources = dict(self.sources)
        sources["src/main/java/example/Missing.java"] = "0" * 64
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "missing")

    def test_hash_mismatch_fails(self) -> None:
        sources = dict(self.sources)
        sources[SOURCE_JAVA] = "0" * 64
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "hash")

    def test_dirty_referenced_source_with_refreshed_hash_fails(self) -> None:
        # A dirty working tree must not be able to masquerade as the pinned
        # baseline by updating the manifest hash to the local bytes.
        java_path = self.source / SOURCE_JAVA
        java_path.write_text(SOURCE_JAVA_BODY + "// uncommitted edit\n", encoding="utf-8")
        sources = _source_hashes(self.source, [SOURCE_JAVA, SOURCE_TEST])
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "pinned baseline")

    def test_referenced_source_untracked_at_pinned_commit_fails(self) -> None:
        untracked_relative = "src/main/java/example/Untracked.java"
        untracked = self.source / untracked_relative
        untracked.parent.mkdir(parents=True, exist_ok=True)
        untracked.write_text("class Untracked {}\n", encoding="utf-8")
        sources = dict(self.sources)
        sources[untracked_relative] = _sha256(untracked)
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "pinned commit")

    def test_invalid_hash_fails(self) -> None:
        sources = dict(self.sources)
        sources[SOURCE_JAVA] = "not-a-sha256"
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "hash")

    def test_unknown_schema_version_fails(self) -> None:
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            manifest_extra={"schemaVersion": 2},
        )
        self.assert_fails(_run_checker(self.source, manifest), "schema")

    def test_float_schema_version_fails(self) -> None:
        # 1.0 == 1 in Python; a strict consumer requires an actual integer.
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            manifest_extra={"schemaVersion": 1.0},
        )
        self.assert_fails(_run_checker(self.source, manifest), "schema")

    def test_nonfinite_json_constants_fail(self) -> None:
        for constant in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(constant=constant):
                manifest = _write_manifest(
                    self.tmp,
                    source_repo=self.source,
                    head=self.head,
                    sources=self.sources,
                )
                text = manifest.read_text(encoding="utf-8")
                manifest.write_text(
                    text.replace(
                        '"schemaVersion": 1', f'"schemaVersion": {constant}', 1
                    ),
                    encoding="utf-8",
                )
                self.assert_fails(_run_checker(self.source, manifest), "non-finite")

    def test_source_commit_mismatch_fails(self) -> None:
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head="0" * 40,
            sources=self.sources,
        )
        self.assert_fails(_run_checker(self.source, manifest), "commit")

    def test_case_file_escaping_manifest_directory_fails(self) -> None:
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases_file="../outside.json",
        )
        (self.tmp / "outside.json").write_text("[]", encoding="utf-8")
        self.assert_fails(_run_checker(self.source, manifest), "cases")

    def test_source_path_escaping_source_checkout_fails(self) -> None:
        outside = self.tmp / "outside.java"
        outside.write_text("class Outside {}", encoding="utf-8")
        sources = dict(self.sources)
        sources["../outside.java"] = _sha256(outside)
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "source")

    def test_missing_source_test_name_fails(self) -> None:
        case = _case(source_test={"path": SOURCE_TEST, "name": "doesNotExist"})
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "test")

    def test_source_test_name_in_comment_is_not_a_declaration(self) -> None:
        test_path = self.source / SOURCE_TEST
        test_path.write_text(
            SOURCE_TEST_BODY + "\n// void testMethod() {}\n", encoding="utf-8"
        )
        _run_git(self.source, "add", "-A")
        _run_git(self.source, "commit", "-q", "-m", "comment only")
        head = _run_git(self.source, "rev-parse", "HEAD").stdout.strip()
        sources = _source_hashes(self.source, [SOURCE_JAVA, SOURCE_TEST])
        case = _case(source_test={"path": SOURCE_TEST, "name": "testMethod"})
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=head,
            sources=sources,
            cases=[case],
        )
        # The real declaration is still present, so this case passes.
        result = _run_checker(self.source, manifest)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        test_path.write_text("// void testMethod() {}\n", encoding="utf-8")
        _run_git(self.source, "add", "-A")
        _run_git(self.source, "commit", "-q", "-m", "remove declaration")
        head = _run_git(self.source, "rev-parse", "HEAD").stdout.strip()
        sources = _source_hashes(self.source, [SOURCE_JAVA, SOURCE_TEST])
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=head,
            sources=sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "test")

    def test_source_test_path_must_be_in_sources(self) -> None:
        case = _case(source_test={"path": "src/test/java/example/OtherTest.java", "name": "x"})
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "source")

    def test_case_without_expectations_fails(self) -> None:
        case = _case(
            expected={
                "status": 200,
                "requiredHeaders": {},
                "forbiddenHeaders": [],
                "jsonSubset": None,
                "absentJsonPointers": [],
                "bodyBase64": None,
                "dynamicFields": {},
            }
        )
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "expect")

    def test_request_body_mutual_exclusion_fails(self) -> None:
        case = _case(
            request={
                "method": "POST",
                "path": "/v1/functions",
                "headers": [],
                "json": {"name": "fn"},
                "bodyBase64": "e30=",
            }
        )
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "body")

    def test_source_test_null_requires_decision(self) -> None:
        case = _case(source_test=None, decision=None)
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "decision")

    def test_decision_source_reference_must_be_in_sources(self) -> None:
        case = _case(
            source_test=None,
            decision={
                "reason": "no Java test",
                "chosenBehavior": "derived from source",
                "sourceReferences": ["src/main/java/example/NotInSources.java"],
            },
        )
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "source")

    def test_null_source_test_with_decision_passes(self) -> None:
        case = _case(
            source_test=None,
            decision={
                "reason": "no Java test",
                "chosenBehavior": "derived from source",
                "sourceReferences": [SOURCE_JAVA],
            },
        )
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        result = _run_checker(self.source, manifest)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_unknown_case_field_fails(self) -> None:
        case = _case()
        case["extra"] = True
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "unknown")

    def test_unknown_manifest_field_fails(self) -> None:
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            manifest_extra={"extra": True},
        )
        self.assert_fails(_run_checker(self.source, manifest), "unknown")

    def test_absolute_source_path_fails(self) -> None:
        sources = dict(self.sources)
        sources["/etc/passwd"] = "0" * 64
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=sources
        )
        self.assert_fails(_run_checker(self.source, manifest), "source")

    def test_empty_cases_fails(self) -> None:
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[],
        )
        self.assert_fails(_run_checker(self.source, manifest), "empty")

    def test_non_string_required_header_validator_fails(self) -> None:
        case = _case()
        case["expected"]["requiredHeaders"] = {"X-Execution-Id": {"validator": []}}
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "validator")

    def test_non_string_execution_mode_fails(self) -> None:
        case = _case()
        case["setup"]["functions"] = [
            {"name": "fn", "image": "img", "executionMode": []}
        ]
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            cases=[case],
        )
        self.assert_fails(_run_checker(self.source, manifest), "executionmode")

    def test_absent_source_checkout_fails(self) -> None:
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=self.sources
        )
        self.assert_fails(_run_checker(self.tmp / "absent", manifest), "missing")

    def test_non_git_source_checkout_fails(self) -> None:
        not_git = self.tmp / "not-git"
        not_git.mkdir()
        manifest = _write_manifest(
            self.tmp, source_repo=self.source, head=self.head, sources=self.sources
        )
        self.assert_fails(_run_checker(not_git, manifest), "git")

    # ── M2 scenario inventory ────────────────────────────────────────────────

    def scenario_source(self) -> dict[str, object]:
        return {
            "path": SOURCE_TEST,
            "sha256": self.sources[SOURCE_TEST],
            "testMethods": ["testMethod"],
        }

    def scenario_manifest(
        self,
        *,
        scenarios: list[dict[str, object]] | None = None,
        configuration: list[dict[str, object]] | None = None,
        precedence: list[str] | None = None,
        scenario_text: str | None = None,
    ) -> Path:
        if scenario_text is None:
            scenario_text = _scenario_document(
                head=self.head,
                scenarios=scenarios if scenarios is not None else [_scenario(sources=[self.scenario_source()])],
                configuration=configuration,
                precedence=precedence,
            )
        return _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            scenario_text=scenario_text,
        )

    def test_valid_scenario_inventory_passes(self) -> None:
        manifest = self.scenario_manifest()
        result = _run_checker(self.source, manifest)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("1 M2 scenario", result.stdout)
        self.assertIn("1 configuration key", result.stdout)

    def test_scenario_source_hash_mismatch_fails(self) -> None:
        scenario = _scenario(
            sources=[
                {
                    "path": SOURCE_TEST,
                    "sha256": "0" * 64,
                    "testMethods": ["testMethod"],
                }
            ]
        )
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "hash")

    def test_scenario_test_method_missing_fails(self) -> None:
        scenario = _scenario(
            sources=[
                {
                    "path": SOURCE_TEST,
                    "sha256": self.sources[SOURCE_TEST],
                    "testMethods": ["doesNotExist"],
                }
            ]
        )
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "test")

    def test_scenario_source_not_in_manifest_fails(self) -> None:
        scenario = _scenario(
            sources=[
                {
                    "path": "src/test/java/example/OtherTest.java",
                    "sha256": "0" * 64,
                    "testMethods": [],
                }
            ]
        )
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "source")

    def test_single_step_scenario_fails(self) -> None:
        scenario = _scenario(
            sources=[self.scenario_source()],
            steps=[_scenario()["steps"][0]],
            observations=[],
        )
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "multistep")

    def test_duplicate_scenario_ids_fail(self) -> None:
        scenarios = [
            _scenario(sources=[self.scenario_source()]),
            _scenario(sources=[self.scenario_source()]),
        ]
        manifest = self.scenario_manifest(scenarios=scenarios)
        self.assert_fails(_run_checker(self.source, manifest), "duplicate")

    def test_unknown_scenario_field_fails(self) -> None:
        scenario = _scenario(sources=[self.scenario_source()])
        scenario["extra"] = True
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "unknown")

    def test_scenario_without_decision_fails(self) -> None:
        scenario = _scenario(sources=[self.scenario_source()], decision=None)
        scenario["decision"] = None
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "decision")

    def test_nonfinite_scenario_observation_fails(self) -> None:
        scenario = _scenario(
            sources=[self.scenario_source()],
            observations=[{"name": "sample", "value": float("nan")}],
        )
        manifest = self.scenario_manifest(scenarios=[scenario])
        self.assert_fails(_run_checker(self.source, manifest), "non-finite")

    def test_scenario_source_commit_mismatch_fails(self) -> None:
        scenario_text = _scenario_document(
            head="0" * 40,
            scenarios=[_scenario(sources=[self.scenario_source()])],
        )
        manifest = self.scenario_manifest(scenario_text=scenario_text)
        self.assert_fails(_run_checker(self.source, manifest), "commit")

    def test_scenario_precedence_mismatch_fails(self) -> None:
        manifest = self.scenario_manifest(precedence=["environment", "application.yml"])
        self.assert_fails(_run_checker(self.source, manifest), "precedence")

    def test_empty_configuration_inventory_fails(self) -> None:
        manifest = self.scenario_manifest(configuration=[])
        self.assert_fails(_run_checker(self.source, manifest), "configuration")

    def test_duplicate_configuration_property_fails(self) -> None:
        manifest = self.scenario_manifest(configuration=[_configuration(), _configuration()])
        self.assert_fails(_run_checker(self.source, manifest), "duplicate")

    def test_configuration_env_mismatch_fails(self) -> None:
        manifest = self.scenario_manifest(
            configuration=[_configuration(env="WRONG_ENV_NAME")]
        )
        self.assert_fails(_run_checker(self.source, manifest), "environment")

    def test_unsupported_configuration_requires_diagnostic(self) -> None:
        manifest = self.scenario_manifest(
            configuration=[
                _configuration(
                    property_name="spring.autoconfigure.exclude",
                    env="SPRING_AUTOCONFIGURE_EXCLUDE",
                    default="",
                    status="unsupported",
                    diagnostic=None,
                )
            ]
        )
        self.assert_fails(_run_checker(self.source, manifest), "diagnostic")

    def test_module_gated_configuration_requires_module(self) -> None:
        manifest = self.scenario_manifest(
            configuration=[
                _configuration(
                    property_name="nanofaas.p2p.share-functions",
                    env="NANOFAAS_P2P_SHAREFUNCTIONS",
                    default=False,
                    status="module-gated",
                    module=None,
                )
            ]
        )
        self.assert_fails(_run_checker(self.source, manifest), "module")

    def test_configuration_source_not_in_manifest_fails(self) -> None:
        manifest = self.scenario_manifest(
            configuration=[
                _configuration(
                    source="src/main/java/example/NotInSources.java"
                )
            ]
        )
        self.assert_fails(_run_checker(self.source, manifest), "source")

    def test_explicit_null_scenarios_is_not_silently_disabled(self) -> None:
        manifest = _write_manifest(
            self.tmp,
            source_repo=self.source,
            head=self.head,
            sources=self.sources,
            manifest_extra={"scenarios": None},
        )
        self.assert_fails(_run_checker(self.source, manifest), "scenarios")


if __name__ == "__main__":
    unittest.main()
