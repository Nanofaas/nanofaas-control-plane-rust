#!/usr/bin/env python3
"""Assemble the original local-demo's three locally built Docker archives."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile


CONTROL_ARCHIVE = "nanofaas-control-plane-image.tar"
RECIPE_COMMIT = "8a681ff4a83badd28f8350f68f227737e8cb5ce8"
FUNCTIONS = (
    ("java", "word-stats-java-image.tar", "nanofaas-port/word-stats-lite:local"),
    ("python", "word-stats-python-image.tar", "nanofaas-port/word-stats-python:local"),
)


def docker_image(path, expected_tag=None):
    """Read the image's manifest and immutable config digest without extracting."""
    with tarfile.open(path, "r:*") as archive:
        members = archive.getmembers()
        manifest = archive.extractfile(regular_member(members, "manifest.json"))
        with manifest:
            entries = json.load(manifest)
        if not isinstance(entries, list) or len(entries) != 1 or not isinstance(entries[0], dict):
            raise ValueError(f"{path.name} must contain exactly one Docker image")
        image = entries[0]
        if expected_tag and expected_tag not in (image.get("RepoTags") or []):
            raise ValueError(f"{path.name} is missing the local tag {expected_tag}")
        layers = image["Layers"]
        if not isinstance(layers, list) or not layers:
            raise ValueError(f"{path.name} must contain an image layer")
        for layer in layers:
            regular_member(members, layer)
        config = archive.extractfile(regular_member(members, image["Config"]))
        with config:
            image_id = "sha256:" + hashlib.file_digest(config, "sha256").hexdigest()
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "imageId": image_id,
        "archive": {
            "file": path.name,
            "format": "docker-save",
            "bytes": path.stat().st_size,
            "sha256": digest,
        },
    }


def regular_member(members, name):
    matches = [member for member in members if member.name == name]
    if len(matches) != 1 or not matches[0].isfile():
        raise ValueError(f"expected exactly one regular archive member named {name}")
    return matches[0]


def assemble(control_package, java, python, output):
    if output.exists() or output.is_symlink():
        raise FileExistsError(f"destination already exists: {output}")
    report = json.loads((control_package / "package-report.json").read_text())
    if report["schemaVersion"] != 1 or report["packageType"] != "control-plane-image":
        raise ValueError("unsupported control-plane package report")

    # Stage beside the destination so publication is a single directory rename.
    with tempfile.TemporaryDirectory(prefix=".local-demo-", dir=output.parent) as temp:
        staging = Path(temp)
        core = docker_image(Path(shutil.copyfile(
            control_package / CONTROL_ARCHIVE, staging / CONTROL_ARCHIVE
        )))
        if core["archive"] != report["archive"] or core["imageId"] != report["image"]["id"]:
            raise ValueError("control-plane archive does not match the package report")
        core["artifact"] = report["artifact"]

        functions = []
        for source, (sdk, filename, tag) in zip((java, python), FUNCTIONS, strict=True):
            staged = Path(shutil.copyfile(source, staging / filename))
            function = docker_image(staged, tag)
            functions.append({"name": "word-stats", "sdk": sdk, "tag": tag, **function})

        bundle = {
            "schemaVersion": 1,
            "recipe": "local-demo",
            "recipeSourceCommit": RECIPE_COMMIT,
            "controlPlane": core,
            "functions": functions,
        }
        (staging / "bundle-report.json").write_text(json.dumps(bundle, indent=2) + "\n")
        subprocess.run(["mv", "-nT", "--", str(staging), str(output)], check=True)
        if staging.exists():
            raise FileExistsError(f"destination already exists: {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control_package", type=Path, help="directory from the control-plane packager")
    parser.add_argument("java_archive", type=Path, help="original Java Lite word-stats Docker archive")
    parser.add_argument("python_archive", type=Path, help="original Python word-stats Docker archive")
    parser.add_argument("output", type=Path, help="new directory for the assembled bundle")
    args = parser.parse_args()
    try:
        assemble(args.control_package, args.java_archive, args.python_archive, args.output)
    except (OSError, KeyError, TypeError, ValueError, tarfile.TarError, subprocess.SubprocessError) as error:
        parser.exit(1, f"error: {error}\n")


if __name__ == "__main__":
    main()
