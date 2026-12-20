"""Run the same Docker checks with and without the invocation queue."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

import yaml


def check_profile(recipe, root):
    modules = recipe["controlPlane"]["modules"]
    features = ",".join(modules)
    print(f"Docker epoch test features: {features}", flush=True)
    tests = subprocess.run([
        "cargo", "test", "--locked", "-p", "nanofaas-control-plane", "--no-default-features",
        "--features", features, "--lib", "--", "docker_one_shot_prepares_and_activates_from_http",
        "docker_one_shot_arms_activates_and_disarms_scheduled_v2", "--test-threads=1",
    ], stdout=subprocess.PIPE, text=True)
    print(tests.stdout, flush=True)
    tests.check_returncode()
    if "test result: ok. 2 passed;" not in tests.stdout:
        raise RuntimeError("Both manual and scheduled one-shot tests must pass")

    path = root / (recipe["name"] + ".yaml")
    path.write_text(yaml.safe_dump(recipe))
    output = root / recipe["name"]
    subprocess.run(["./gradlew", "assembleRecipe", f"-Precipe={path}", f"-PrecipeOutput={output}"],
                   check=True)
    distribution = json.loads((output / "distribution.json").read_text())
    server, = (output / c["artifact"] for c in distribution["components"] if c["kind"] == "control-plane")
    manifest = json.loads((server / "artifact-manifest.json").read_text())
    effective = manifest["effectiveModules"]
    print(f"Docker server {recipe['name']} effective modules: {effective}", flush=True)
    if sorted(effective) != sorted(modules):
        raise RuntimeError(f"Expected {modules}, got {effective}")
    binary = server / "nanofaas-control-plane"
    with binary.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != manifest["binarySha256"]:
            raise RuntimeError(f"Manifest digest mismatch for {binary}")
    subprocess.run(["sh", "scripts/test-docker-native.sh", "/var/run/docker.sock", binary], check=True)


def main():
    recipe = yaml.safe_load(Path("recipes/docker-one-shot.yaml").read_text())
    recipe["controlPlane"]["modules"].remove("sync-queue")
    recipe["name"] += "-minimal"
    with tempfile.TemporaryDirectory() as work:
        check_profile(recipe, Path(work))
        recipe["name"] = "docker-one-shot-sync-queue"
        recipe["controlPlane"]["modules"].append("sync-queue")
        check_profile(recipe, Path(work))


if __name__ == "__main__":
    main()
