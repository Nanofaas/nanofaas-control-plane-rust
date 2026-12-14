"""Print GitHub Actions matrix outputs. Missing base or shared inputs select all cases."""
import json
import os
import subprocess

RECIPES = {
    "core": "",
    "async": "async-queue",
    "sync": "sync-queue",
    "config": "runtime-config",
    "combined": "async-queue,sync-queue,autoscaler,concurrency-control,forecasting,forecasting-wasm,runtime-config,build-metadata",
    "offload": "offload",
    "peers": "p2p-discovery,offload",
    "docker": "container-deployment-provider",
    "kubernetes": "k8s-deployment-provider",
    "containerd": "containerd-deployment-provider",
    "external": "external",
}
PROVIDERS = [
    {
        "provider": "Docker",
        "recipe": "docker-one-shot",
        "features": "build-metadata,runtime-config,async-queue,sync-queue,concurrency-control,autoscaler,p2p-discovery,container-deployment-provider,forecasting,forecasting-wasm,offload",
    },
    {
        "provider": "Kubernetes",
        "recipe": "kubernetes-autoscaler",
        "features": "k8s-deployment-provider,async-queue,sync-queue,concurrency-control,forecasting",
        "test_filter": "kubernetes",
    },
    {
        "provider": "containerd",
        "recipe": "containerd",
        "features": "containerd-deployment-provider,async-queue,sync-queue,concurrency-control,forecasting",
        "test_filter": "containerd",
    },
]
MODULES = {module for name, modules in RECIPES.items() if name not in ("external", "core")
           for module in modules.split(",")}


def changed_paths(base, cwd="."):
    if not base:
        return None
    diff = subprocess.run(
        ["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD", "--"],
        cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if diff.returncode:
        return None
    return [os.fsdecode(name) for name in diff.stdout.split(b"\0") if name]


def changed_modules(paths):
    if not paths:
        return None
    changed = set()
    for path in paths:
        if path == "README.md" or (path.startswith("docs/") and path.endswith(".md")):
            continue
        if not path.startswith("platform/modules/") or path.endswith("/module.properties"):
            return None
        relative = path.removeprefix("platform/modules/")
        directory, _, _ = relative.partition("/")
        if directory not in MODULES:
            return None
        changed.add(directory)
    return changed


def plan(paths):
    changed = changed_modules(paths)
    recipes = [{"name": name, "modules": modules} for name, modules in RECIPES.items()
               if changed is None or changed.intersection(modules.split(","))]
    providers = []
    for provider in PROVIDERS:
        tested = set(provider["features"].split(","))
        # The release recipe also selects autoscaler, beyond the K8s library test.
        if provider["recipe"] == "kubernetes-autoscaler":
            tested.add("autoscaler")
        if changed is None or changed & tested:
            providers.append(provider)
    return {"recipes": recipes, "providers": providers}


if __name__ == "__main__":
    paths = changed_paths(os.environ.get("PR_BASE"))
    for name, entries in plan(paths).items():
        print(f"{name}={json.dumps(entries, separators=(',', ':'))}")
