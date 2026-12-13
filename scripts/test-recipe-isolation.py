"""Reproduce the Gradle selector on a checkout containing only selected modules."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def verify_failures(checkout, env):
    package = checkout / "platform/modules/async-queue"
    def commit():
        subprocess.run(["git", "add", "-A"], cwd=checkout, check=True)
        subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                        "commit", "-qm", "selected fixture"], cwd=checkout, check=True)

    subprocess.run(["git", "init", "-q"], cwd=checkout, check=True)
    (checkout / ".gitignore").write_text("target/\n__pycache__/\n")
    (checkout / "selected.yaml").write_text(
        "schemaVersion: 1\nkind: nanofaas-rust\nname: selected\n"
        "controlPlane: {modules: [async-queue], profile: dev, cli: true}\n")
    # Exercise a valid composed artifact with a malformed omitted module.
    omitted = checkout / "platform/modules/sync-queue"
    omitted.mkdir()
    (omitted / "Cargo.toml").write_text("deliberately invalid")
    (omitted / "module.properties").write_text("deliberately invalid")
    commit()
    subprocess.run(
        ["cargo", "run", "--offline", "--locked", "-p", "xtask", "--",
         "recipe", "assemble", "--recipe", "selected.yaml", "--output", "target/accepted"],
        cwd=checkout, env=env, check=True)
    assert (checkout / "target/accepted/control-plane/nanofaas-control-plane").is_file()
    assert (checkout / "target/accepted/cli/nanofaas").is_file()

    def reject(expected):
        commit()
        for args in (["build", "--verify", "--modules", "async-queue", "--profile", "dev"],
                     ["recipe", "assemble", "--recipe", "selected.yaml"]):
            result = subprocess.run(
                ["cargo", "run", "--offline", "--locked", "-p", "xtask", "--",
                 *args, "--output", "target/rejected"],
                env=env, cwd=checkout, text=True, capture_output=True)
            assert result.returncode and expected in result.stderr, result.stderr[-2000:]
            assert not (checkout / "target/rejected").exists()

    for relative, replacement, expected in (
        ("Cargo.toml", None, "selected modules have no standalone Cargo crate: async-queue"),
        ("api/mod.rs", None, "async-queue: missing api/mod.rs"),
        ("tests/server.rs", "", "no tests executed for server"),
        ("tests/server.rs", '#[test] fn failure() { panic!("selected failure") }', "selected failure"),
        ("src/strategy.rs", "", "server tests failed"),
        ("cli/mod.rs", "use crate::server;", "CLI layer imports server"),
    ):
        file = package / relative
        original = file.read_bytes()
        try:
            if replacement is None:
                file.unlink()
            else:
                file.write_text(replacement)
            reject(expected)
        finally:
            file.write_bytes(original)
            commit()
    print("Selected module defects rejected before artifact creation", flush=True)


def verify(selected):
    with tempfile.TemporaryDirectory(prefix="nanofaas-selected-") as directory:
        checkout = Path(directory)
        def ignore(parent, names):
            parent = Path(parent)
            return [n for n in names if n in {"target", ".git", ".local"} or (
                (parent / n / "module.properties").is_file()
                and n.replace("_", "-") not in selected
            )]

        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
            shutil.copyfile(ROOT / name, checkout / name)
        for name in ("crates", "xtask", "platform", "tools", "scripts", "tests", "recipes"):
            if (ROOT / name).is_dir():
                shutil.copytree(ROOT / name, checkout / name, ignore=ignore)
        ids = sorted(p.parent.name.replace("_", "-")
                     for p in (checkout / "crates").rglob("module.properties"))
        ids += sorted(p.parent.name for p in (checkout / "platform").rglob("module.properties"))
        assert sorted(ids) == selected, ids
        env = dict(os.environ, CARGO_TARGET_DIR=str(ROOT / "target/isolation"), CARGO_NET_OFFLINE="true")
        def cargo(*args, check=True):
            return subprocess.run(["cargo", *args], cwd=checkout, env=env, check=check)

        selector = ["--modules", ",".join(selected)] if selected else ["--preset", "core"]
        xtask = ["run", "--offline", "--locked", "-p", "xtask", "--", "modules", "validate"]
        cargo(*xtask, *selector)
        for path in sorted((ROOT / "platform/modules").glob("*/module.properties")):
            if path.parent.name not in selected:
                rejected = cargo(*xtask, "--modules", path.parent.name, check=False)
                assert rejected.returncode != 0, "accepted a missing selected module"
                break
        if selected == ["async-queue"]:
            verify_failures(checkout, env)
        if not selected:
            # Even an existing but malformed unselected crate is out of scope.
            broken = checkout / "platform/modules/async-queue"
            broken.mkdir(parents=True, exist_ok=True)
            for name in ("Cargo.toml", "module.properties"):
                (broken / name).write_text("deliberately invalid")
            cargo(*xtask, *selector)
        subprocess.run(["python3", "scripts/check_selected_crates.py", "--selected", *selected],
                       cwd=checkout, env=env, check=True)
        graph = subprocess.check_output(
            ["cargo", "tree", "--locked", "--offline", "--edges", "normal,build",
             "-p", "nanofaas-control-plane", "--no-default-features",
             *(["--features", ",".join(selected)] if selected else [])],
            cwd=checkout, env=env, text=True)
        assert ("nanofaas-scheduler " in graph) == bool({"async-queue", "sync-queue"} & set(selected)), graph
        for package in ("nanofaas-control-plane", "nanofaas-cli"):
            features = selected if package.endswith("plane") else [
                "recipe", *(name for name in selected if name in {"async-queue","sync-queue","runtime-config","forecasting","build-metadata"})
            ]
            cargo("check", "--locked", "--offline", "-p", package, "--no-default-features",
                  *(["--features", ",".join(features)] if features else []))


if __name__ == "__main__":
    verify([])
    verify(["runtime-config"])
    verify(["async-queue"])
    verify(["sync-queue"])
    verify(["async-queue", "sync-queue"])
