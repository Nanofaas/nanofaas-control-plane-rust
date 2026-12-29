#!/usr/bin/env python3
"""Check resolved Cargo boundaries. Offline, all legal features, explicit host target."""
import hashlib
import argparse
import itertools
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "tools/architecture-dependencies.json"


def run(args):
    return subprocess.check_output(args, text=True, stderr=subprocess.PIPE)


def metadata(root):
    return json.loads(run([
        "cargo", "metadata", "--manifest-path", str(root / "Cargo.toml"),
        "--format-version", "1", "--no-deps", "--locked", "--offline",
    ]))


def normal_packages(root, package, target, features=()):
    command = [
        "cargo", "tree", "--manifest-path", str(root / "Cargo.toml"),
        "--package", package, "--no-default-features", "--edges", "normal,build",
        "--prefix", "none", "--format", "{p}", "--target", target,
        "--locked", "--offline",
    ]
    if features:
        command.extend(["--features", ",".join(features)])
    packages = sorted({line.split()[0] for line in run(command).splitlines() if line.strip()})
    if package not in packages:
        raise RuntimeError("Cargo tree did not report the requested root package")
    return packages


def provider_allowed(policy, features):
    allowed = set()
    for feature in features:
        allowed.update(policy.get("provider_packages", {}).get(feature, ()))
    return allowed


def forbidden(packages, policy, features=()):
    allowed = provider_allowed(policy, features)
    return sorted(set(packages) & set(policy["forbidden_core_packages"]) - allowed)


def declarations(data, policy):
    packages = {p["name"]: p for p in data["packages"] if p["id"] in data["workspace_members"]}
    errors = []
    if set(packages) != set(policy["workspace_edges"]):
        errors.append("workspace members differ from the reviewed boundary contract")
    for name, package in packages.items():
        allowed = policy["workspace_edges"].get(name, [])
        for dependency in package["dependencies"]:
            # Cargo also builds a real child binary for integration tests.
            # Only the host's dev graph may request the test echo transport.
            if (name == policy["core_package"] and dependency["name"] == name
                    and dependency["kind"] == "dev" and dependency.get("features") == ["test-echo"]):
                continue
            if "test-echo" in dependency.get("features", []):
                errors.append(f"test echo transport leaks through {name} -> {dependency['name']}")
            if dependency["name"] in packages and dependency["name"] not in allowed:
                errors.append(f"forbidden workspace dependency: {name} -> {dependency['name']} ({dependency['kind'] or 'normal'})")
    core = packages.get(policy["core_package"])
    if core is None:
        errors.append("core package absent")
    else:
        if core["features"].get("default", []):
            errors.append("core must have no default optional modules")
        reviewed_features = set(policy["known_features"]) | set(policy["standalone_features"])
        features = core["features"]
        if features.get("test-echo") != ["nanofaas-protocol/test-echo"]:
            errors.append("unexpected test echo dependencies")
        if any(f.split("/")[-1] == "test-echo" for key, values in features.items()
               if key != "test-echo" for f in values):
            errors.append("test echo enabled by a product feature")
        if set(features) - {"default", "test-echo"} != reviewed_features:
            errors.append("core feature inventory differs from the reviewed matrix")
    return errors


def module_directory(root, name):
    return root / "platform/modules" / name


def feature_matrix(policy, descriptors):
    names = policy["known_features"]
    constraints = {key: {} for key in ("conflicts", "requires.strong")}
    for name in names:
        descriptor = module_directory(descriptors, name) / "module.properties"
        lines = descriptor.read_text().splitlines()
        for key, values in constraints.items():
            prefix = key + "="
            entries = [line.removeprefix(prefix) for line in lines if line.startswith(prefix)]
            if len(entries) != 1:
                raise RuntimeError(f"{descriptor} must declare exactly one {key} field")
            values[name] = set(entries[0].split(",")) - {""}
    for size in range(len(names) + 1):
        for selected in itertools.combinations(names, size):
            enabled = set(selected)
            if (all(not (enabled & constraints["conflicts"][name])
                        and constraints["requires.strong"][name] <= enabled
                        for name in selected)
                    and all(key not in enabled or enabled & set(required)
                            for key, required in policy["requires_any"].items())):
                yield selected
    for name in policy["standalone_features"]:
        yield (name,)


def host_target():
    return next(line.split(": ", 1)[1] for line in run(["rustc", "-vV"]).splitlines()
                if line.startswith("host: "))


def check(root, policy, target, selection=None):
    errors = declarations(metadata(root), policy)
    profiles = []
    matrix = feature_matrix(policy, root) if selection is None else [selection]
    for features in matrix:
        packages = normal_packages(root, policy["core_package"], target, features)
        banned = forbidden(packages, policy, features)
        profiles.append({"features": list(features), "package_count": len(packages), "forbidden": banned})
        if banned:
            errors.append(f"core profile {list(features)} includes {banned}")
    return {
        "status": "failed" if errors else "passed", "target": target,
        "scope": "resolved normal+build dependencies; dev dependencies excluded; declared workspace edges include every dependency kind",
        "profiles": profiles, "errors": errors,
    }


class ViolationFixtures(unittest.TestCase):
    """Real Cargo resolution, not fabricated tree output."""

    def test_module_ownership(self):
        import tomllib
        features = set(tomllib.loads((ROOT / "clients/cli/Cargo.toml").read_text())["features"])
        features -= {"default", "recipe"}
        upstream = json.loads((ROOT / "tests/composition/source.json").read_text())["sources"]
        owners = {}
        roots = [ROOT / "platform/control-plane/app", ROOT / "platform/modules"]
        for descriptor in itertools.chain.from_iterable(r.rglob("module.properties") for r in roots):
            fields = dict(line.split("=", 1) for line in descriptor.read_text().splitlines()
                          if line and not line.startswith("#"))
            name = fields["id"]
            # Only the last line is Rust-specific. Preserve the Java selection rules byte for byte.
            java, flag = descriptor.read_bytes().rsplit(b"cli=", 1)
            self.assertEqual(flag, (fields["cli"] + "\n").encode())
            reference = upstream[f"descriptors/{name}/module.properties"]
            self.assertEqual(hashlib.sha256(java).hexdigest(), reference["sha256"], name)
            self.assertNotIn(name, owners)
            owner = descriptor.parent
            owners[name] = owner
            self.assertEqual(owner, module_directory(ROOT, name))
            self.assertEqual(fields["cli"], str(name in features).lower())
            self.assertEqual((owner / "cli").is_dir(), (owner / "Cargo.toml").exists() or name in features)
            if name in features:
                self.assertTrue(any((owner / "cli").glob("*.rs")), name)
                self.assertTrue(any((owner / "openapi").glob("*.json")), name)
        self.assertEqual(set(owners), set(json.loads(POLICY.read_text())["known_features"]))

    def test_module_layout(self):
        from check_components import check
        check(ROOT)
        for owner in (ROOT / "platform/modules").glob("*"):
            if not (owner / "module.properties").exists():
                continue
            with self.subTest(module=owner.name):
                for source in ("src/lib.rs", "api/mod.rs", "tests/api.rs", "tests/server.rs"):
                    self.assertTrue((owner / source).is_file(), f"{owner}: {source}")
                enabled = "cli=true" in (owner / "module.properties").read_text().splitlines()
                self.assertEqual((owner / "cli/mod.rs").is_file(), enabled)
                self.assertEqual((owner / "tests/cli.rs").is_file(), enabled)

    def test_concurrency_control_includes_forecasting(self):
        policy = json.loads(POLICY.read_text())
        core = policy["core_package"]
        requested = ("async-queue", "concurrency-control")
        effective = (*requested, "forecasting")
        profiles = list(feature_matrix(policy, ROOT))
        self.assertNotIn(requested, profiles)
        self.assertIn(effective, profiles)
        packages = normal_packages(ROOT, core, host_target(), requested)
        self.assertIn("jiff", packages)
        self.assertNotIn("wasmi", packages)
        self.assertFalse(forbidden(packages, policy, effective))

    def test_private_previews_confine_their_dependencies(self):
        policy = json.loads(POLICY.read_text())
        target = host_target()
        core_packages = set(normal_packages(ROOT, policy["core_package"], target))
        for feature in ("offload-profile-api", "ordinary-offload-preview", "p2p-membership-preview"):
            profile = (feature,)
            with self.subTest(profile=profile):
                self.assertIn(profile, feature_matrix(policy, ROOT))
                packages = set(normal_packages(ROOT, policy["core_package"], target, profile))
                self.assertFalse(forbidden(packages, policy, profile))
                if feature != "p2p-membership-preview":
                    self.assertEqual(packages, core_packages)
                else:
                    self.assertTrue({"serde-saphyr", "jiff"} <= packages - core_packages)
                    core = next(p for p in metadata(ROOT)["packages"] if p["name"] == policy["core_package"])
                    self.assertEqual(
                        core["features"]["p2p-membership-preview"],
                        ["dep:serde-saphyr", "dep:jiff", "dep:nanofaas-scalecube-wire"],
                    )

    def test_scalecube_library_fixtures_match_the_pinned_captures(self):
        fixtures = ROOT / "platform/libs/scalecube-wire/fixtures"
        for entry in (fixtures / "source.sha256").read_text().splitlines():
            digest, source = entry.split(maxsplit=1)
            with self.subTest(source=source):
                original = (ROOT / source).read_bytes()
                self.assertEqual(hashlib.sha256(original).hexdigest(), digest)
                self.assertEqual((fixtures / Path(source).name).read_bytes(), original)

    def test_scalecube_wire_is_optional_and_has_no_reverse_workspace_edge(self):
        policy = json.loads(POLICY.read_text())
        data = metadata(ROOT)
        wire = next(p for p in data["packages"] if p["name"] == "nanofaas-scalecube-wire")
        core = policy["core_package"]
        self.assertNotIn(wire["name"], normal_packages(ROOT, core, host_target()))
        self.assertIn(wire["name"], normal_packages(ROOT, core, host_target(), ("p2p-discovery",)))
        wire["dependencies"].append({"name": core, "kind": None})
        self.assertIn(
            f"forbidden workspace dependency: {wire['name']} -> {core} (normal)",
            declarations(data, policy),
        )

    def test_offload_composes_without_provider_leakage(self):
        policy = json.loads(POLICY.read_text())
        target = host_target()
        core = policy["core_package"]
        profiles = (
            ((), ("offload",)),
            (("k8s-deployment-provider",), ("offload", "k8s-deployment-provider")),
            (("offload-runtime-preview",),
             ("container-deployment-provider", "forecasting", "offload", "p2p-discovery")),
        )
        for baseline, selected in profiles:
            with self.subTest(selected=selected):
                resolved = normal_packages(ROOT, core, target, selected)
                self.assertEqual(resolved, normal_packages(ROOT, core, target, baseline))
                self.assertFalse(forbidden(resolved, policy, selected))

    def test_public_p2p_reuses_the_private_runtime_graph_without_new_grants(self):
        policy = json.loads(POLICY.read_text())
        target = host_target()
        core = policy["core_package"]
        public = ("p2p-discovery",)
        private = ("p2p-membership-preview",)
        self.assertIn(public, feature_matrix(policy, ROOT))
        public_packages = normal_packages(ROOT, core, target, public)
        self.assertEqual(public_packages, normal_packages(ROOT, core, target, private))
        self.assertEqual(provider_allowed(policy, public), provider_allowed(policy, private))
        disallowed = ["bollard", "kube", "reqwest", "wasmi"]
        self.assertEqual(forbidden(disallowed + ["serde-saphyr"], policy, public), disallowed)
        self.assertEqual(forbidden(["serde-saphyr"], policy), ["serde-saphyr"])
        self.assertNotIn("nanofaas-cli", public_packages)
        root_package = next(p for p in metadata(ROOT)["packages"] if p["name"] == core)
        self.assertEqual(root_package["features"][public[0]], [private[0]])

    def test_dependency_kinds_aliases_and_transitivity(self):
        policy = json.loads(POLICY.read_text())
        target = host_target()
        cases = {
            "allowed": ("", False),
            "normal": ('[dependencies]\nkube={path="kube"}', True),
            "renamed": ('[dependencies]\nrenamed={package="kube",path="kube"}', True),
            "build": ('[build-dependencies]\nkube={path="kube"}', True),
            "p2p_yaml": ('[dependencies]\nyaml={package="serde-saphyr",path="serde-saphyr"}', True),
            "dev_only": ('[dev-dependencies]\nkube={path="kube"}', False),
            "transitive": ('[dependencies]\nbridge={path="bridge"}', True),
            "containerd_transitive": ('[dependencies]\nnative={path="native"}', True),
        }
        for name, (dependencies, should_fail) in cases.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix="nanofaas-architecture-") as temporary:
                root = Path(temporary)
                for package, extra in [
                    ("kube", ""),
                    ("serde-saphyr", ""),
                    ("bridge", '[dependencies]\nkube={path="../kube"}'),
                    ("containerd-client", ""),
                    ("native", '[dependencies]\nwire={package="containerd-client",path="../containerd-client"}'),
                ]:
                    folder = root / package
                    (folder / "src").mkdir(parents=True)
                    (folder / "src/lib.rs").write_text("pub struct Marker;\n")
                    (folder / "Cargo.toml").write_text(f'[package]\nname="{package}"\nversion="0.1.0"\nedition="2024"\n{extra}\n')
                (root / "src").mkdir()
                (root / "src/lib.rs").write_text("pub struct Root;\n")
                (root / "Cargo.toml").write_text('[package]\nname="app"\nversion="0.1.0"\nedition="2024"\n[workspace]\n' + dependencies + '\n')
                run(["cargo", "generate-lockfile", "--manifest-path", str(root / "Cargo.toml"), "--offline"])
                self.assertEqual(bool(forbidden(normal_packages(root, "app", target), policy)), should_fail)

    def test_provider_feature_allows_only_reviewed_provider_packages(self):
        policy = json.loads(POLICY.read_text())
        packages = {"kube", "kube-client", "kube-runtime", "k8s-openapi"}
        self.assertEqual(forbidden(packages, policy), sorted(packages))
        self.assertEqual(
            forbidden(packages, policy, ("k8s-deployment-provider",)), []
        )
        mixed = packages | {"bollard"}
        self.assertEqual(
            forbidden(mixed, policy, ("k8s-deployment-provider",)), ["bollard"]
        )

    def test_composition_descriptors_exclude_conflicting_provider_profiles(self):
        policy = json.loads(POLICY.read_text())
        docker = "container-deployment-provider"
        kubernetes = "k8s-deployment-provider"
        profiles = list(feature_matrix(policy, ROOT))
        self.assertIn((docker,), profiles)
        self.assertIn((kubernetes,), profiles)
        self.assertFalse(any({docker, kubernetes} <= set(profile) for profile in profiles))
        self.assertEqual(forbidden(["kube", "docker-api"], policy, (docker,)), ["docker-api", "kube"])
        self.assertEqual(forbidden(["reqwest"], policy, (docker,)), [])
        self.assertEqual(forbidden(["reqwest"], policy), ["reqwest"])

    def test_private_containerd_allows_readiness_without_opening_other_graphs(self):
        policy = json.loads(POLICY.read_text())
        provider = ("containerd-backend",)
        packages = ["containerd-client", "reqwest"]
        self.assertIn(provider[0], policy["standalone_features"])
        self.assertNotIn(provider[0], policy["known_features"])
        self.assertEqual(forbidden(packages, policy, provider), [])
        self.assertEqual(forbidden(packages + ["kube"], policy, provider), ["kube"])
        self.assertEqual(forbidden(packages, policy), packages)
        self.assertEqual(forbidden(packages, policy, ("k8s-deployment-provider",)), packages)

    def test_public_containerd_requires_its_exact_provider_selection(self):
        policy = json.loads(POLICY.read_text())
        provider = "containerd-deployment-provider"
        docker = "container-deployment-provider"
        kubernetes = "k8s-deployment-provider"
        profiles = list(feature_matrix(policy, ROOT))
        self.assertIn((provider,), profiles)
        self.assertFalse(any(provider in profile and {docker, kubernetes}.intersection(profile) for profile in profiles))
        packages = ["containerd-client", "nanofaas-containerd", "reqwest"]
        self.assertEqual(forbidden(packages, policy, (provider,)), [])
        self.assertEqual(forbidden(packages, policy, (docker,)), sorted(packages[:2]))
        self.assertEqual(forbidden(packages, policy, (kubernetes,)), sorted(packages))
        self.assertEqual(forbidden(["kube", "bollard"], policy, (provider,)), ["bollard", "kube"])

    def test_forecasting_wasm_requires_forecasting_and_owns_its_runtime_graph(self):
        policy = json.loads(POLICY.read_text())
        wasm = "forecasting-wasm"
        forecasting = "forecasting"
        profiles = list(feature_matrix(policy, ROOT))
        self.assertIn((forecasting, wasm), profiles)
        self.assertFalse(any(wasm in profile and forecasting not in profile for profile in profiles))
        packages = ["wasmi", "wasmparser"]
        self.assertEqual(forbidden(packages, policy, (forecasting,)), packages)
        self.assertEqual(forbidden(packages, policy, (forecasting, wasm)), [])

    def test_autoscaler_requires_a_queue_and_does_not_authorize_provider_dependencies(self):
        policy = json.loads(POLICY.read_text())
        profiles = list(feature_matrix(policy, ROOT))
        self.assertIn(("async-queue", "autoscaler"), profiles)
        self.assertIn(("autoscaler", "sync-queue"), profiles)
        self.assertFalse(any(
            "autoscaler" in profile and not {"async-queue", "sync-queue"}.intersection(profile)
            for profile in profiles
        ))
        self.assertEqual(forbidden(["kube", "reqwest"], policy, ("async-queue", "autoscaler")), ["kube", "reqwest"])

    def test_inventory_and_default_module_violations(self):
        policy = json.loads(POLICY.read_text())
        baseline = metadata(ROOT)
        self.assertEqual(declarations(baseline, policy), [])
        for violation in ("default", "feature", "workspace_edge", "echo_dependency", "echo_feature"):
            with self.subTest(violation=violation):
                data = json.loads(json.dumps(baseline))
                packages = {p["name"]: p for p in data["packages"]}
                core = packages[policy["core_package"]]
                if violation == "default":
                    core["features"]["default"] = ["async-queue"]
                elif violation == "echo_dependency":
                    next(d for d in core["dependencies"] if d["name"] == core["name"])["kind"] = None
                elif violation == "echo_feature":
                    core["features"]["async-queue"].append("test-echo")
                elif violation == "feature":
                    core["features"]["unreviewed"] = []
                else:
                    packages["nanofaas-protocol"]["dependencies"].append({"name": policy["core_package"], "kind": None})
                self.assertTrue(declarations(data, policy))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--target")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--selected", nargs="*", help="one validated recipe, empty for core")
    args = parser.parse_args()
    if args.self_test:
        result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(ViolationFixtures))
        return 0 if result.wasSuccessful() else 1
    result = check(args.root.resolve(), json.loads(POLICY.read_text()), args.target or host_target(), args.selected)
    text = json.dumps(result, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text)
    print(text, end="")
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"Cargo/tool invocation failed (not a passed check): {error.stderr}")
