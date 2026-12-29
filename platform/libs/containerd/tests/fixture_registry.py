"""A read-only registry for the native containerd fixtures."""

import gzip
import hashlib
import io
import json
import os
import platform
import sys
import tarfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


def digest(body):
    return "sha256:" + hashlib.sha256(body).hexdigest()


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode()


def descriptor(media_type, body):
    return {"mediaType": media_type, "digest": digest(body), "size": len(body)}


directory = Path(sys.argv[1])
architecture = {"x86_64": "amd64", "aarch64": "arm64"}[platform.machine()]
busybox = os.environ.get("NANOFAAS_NATIVE_BUSYBOX")
# The control-plane fixture lets Rust create the namespace, so the CNI plugin
# directory is the stable signal that the task reaches the registry through the
# CNI gateway.
cni = os.environ.get("NANOFAAS_NATIVE_NETNS") or os.environ.get("NANOFAAS_NATIVE_CNI")
uncompressed = io.BytesIO()
with tarfile.open(fileobj=uncompressed, mode="w") as archive:
    marker = tarfile.TarInfo("fixture.txt")
    marker.size = 7
    marker.mode = 0o644
    archive.addfile(marker, io.BytesIO(b"fixture"))
    if busybox:
        archive.add(busybox, arcname="bin/busybox")
        for path in ("app", "app/cgi-bin", "bin", "dev", "etc", "proc", "sys"):
            item = tarfile.TarInfo(path)
            item.type = tarfile.DIRTYPE
            item.mode = 0o755
            archive.addfile(item)
        files = {
            "etc/passwd": b"task:x:0:0::/app:/bin/sh\napp:x:1000:1001::/app:/bin/sh\n",
            "etc/group": b"root:x:0:\nprimary:x:1001:app\nstaff:x:1002:app\n",
            "app/health": b"ready\n",
            "app/cgi-bin/echo": (
                b"#!/bin/busybox sh\n"
                b"printf 'Content-Type: text/plain\\r\\n\\r\\nnanofaas-task-http\\n'\n"
                b"/bin/busybox touch /app/dispatch-complete\n"
            ),
        }
        for path, data in files.items():
            item = tarfile.TarInfo(path)
            item.size = len(data)
            item.mode = 0o755 if path.startswith("app/cgi-bin/") else 0o644
            archive.addfile(item, io.BytesIO(data))
layer = gzip.compress(uncompressed.getvalue(), mtime=0)
diff_id = digest(uncompressed.getvalue())
config_type = "application/vnd.oci.image.config.v1+json"
layer_type = "application/vnd.oci.image.layer.v1.tar+gzip"
manifest_type = "application/vnd.oci.image.manifest.v1+json"
index_type = "application/vnd.oci.image.index.v1+json"
base = "/v2/nanofaas/probe"
objects = {
    "/v2/": ("application/json", b"{}"),
    base + "/blobs/" + digest(layer): (layer_type, layer),
}


def image(arch, process=None, overlay=None):
    target = {"architecture": arch, "os": "linux"}
    if arch == "arm64":
        target["variant"] = "v8"
    diff_ids = [diff_id]
    layers = [descriptor(layer_type, layer)]
    if overlay is not None:
        content = io.BytesIO()
        with tarfile.open(fileobj=content, mode="w", dereference=True) as archive:
            for entry in sorted(overlay.iterdir()):
                archive.add(entry, arcname=entry.name)
        raw = content.getvalue()
        compressed = gzip.compress(raw, mtime=0)
        diff_ids.append(digest(raw))
        overlay_layer = descriptor(layer_type, compressed)
        objects[base + "/blobs/" + overlay_layer["digest"]] = (layer_type, compressed)
        layers.append(overlay_layer)
    config = encode({
        **target,
        "rootfs": {"type": "layers", "diff_ids": diff_ids},
        "config": process if process is not None else {
            "Entrypoint": ["/fixture"], "Cmd": [arch],
            "Env": ["MODE=fixture"], "WorkingDir": "/app", "User": "1000:1000",
        },
    })
    config_descriptor = descriptor(config_type, config)
    manifest = encode({
        "schemaVersion": 2,
        "config": config_descriptor,
        "layers": layers,
    })
    objects[base + "/blobs/" + digest(config)] = (config_type, config)
    objects[base + "/manifests/" + digest(manifest)] = (manifest_type, manifest)
    return {**descriptor(manifest_type, manifest), "platform": target}, digest(config)


foreign, foreign_digest = image("arm64" if architecture == "amd64" else "amd64")
native, native_digest = image(architecture)
index = encode({"schemaVersion": 2, "mediaType": index_type, "manifests": [foreign, native]})
objects[base + "/manifests/fixture"] = (index_type, index)
objects[base + "/manifests/" + digest(index)] = (index_type, index)
objects[base + "/manifests/single"] = objects[base + "/manifests/" + native["digest"]]
if busybox:
    command = 'test "$MODE" = fixture && test "$PWD" = /app'
    user = "task"
    if os.environ.get("NANOFAAS_NATIVE_SUBUIDS") == "1":
        user = "app"
        command += ' && test "$(/bin/busybox id -u)" = 1000 && test "$(/bin/busybox id -g)" = 1001'
        command += ' && case " $(/bin/busybox id -G) " in *" 1002 "*) true;; *) false;; esac'
    if cni:
        command += ' && /bin/busybox wget -q -O /dev/null http://10.90.10.1:5284/v2/'
    stop_mode = os.environ.get("NANOFAAS_NATIVE_STOP")
    if stop_mode:
        on_term = "" if stop_mode == "kill" else "exit 43"
        command = (
            f"{command} || exit 1; trap '{on_term}' TERM; "
            "/bin/busybox touch /app/task-ready; while :; do /bin/busybox sleep 1; done"
        )
    elif os.environ.get("NANOFAAS_NATIVE_CNI_INGRESS") == "1":
        command = (
            f"{command} || exit 1; /bin/busybox httpd -p 8080 -h /app || exit 2; "
            "/bin/busybox touch /app/task-ready; "
            "while ! test -f /app/dispatch-complete; do /bin/busybox sleep 0.1; done; exit 42"
        )
    else:
        command += " && exit 42"
    task, _ = image(architecture, {
        "Entrypoint": ["/bin/busybox"],
        "Cmd": ["sh", "-c", command],
        "Env": ["MODE=fixture"], "WorkingDir": "/app", "User": user,
    })
    objects[base + "/manifests/task"] = objects[base + "/manifests/" + task["digest"]]
    if sdk_rootfs := os.environ.get("NANOFAAS_NATIVE_ONE_SHOT_ROOTFS"):
        rootfs = Path(sdk_rootfs)
        if not (rootfs / "bin/fixture").is_file():
            raise ValueError("the SDK fixture needs bin/fixture in its rootfs")
        sdk, _ = image(architecture, {
            "Entrypoint": ["/bin/fixture"], "WorkingDir": "/app", "User": user,
            "Env": ["PORT=8080", "NANOFAAS_ONE_SHOT_PROFILE=true",
                    "NANOFAAS_MAX_CONCURRENT_HANDLERS=1"],
        }, rootfs)
        objects[base + "/manifests/sdk"] = objects[base + "/manifests/" + sdk["digest"]]
directory.joinpath("config-digest").write_text(native_digest)
directory.joinpath("foreign-config-digest").write_text(foreign_digest)
directory.joinpath("diff-id").write_text(diff_id)


class Registry(BaseHTTPRequestHandler):
    def respond(self, send_body):
        entry = objects.get(self.path.split("?", 1)[0])
        if entry is None:
            self.send_error(404)
            return
        media_type, body = entry
        self.send_response(200)
        self.send_header("Content-Type", media_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Docker-Content-Digest", digest(body))
        self.end_headers()
        if send_body:
            self.wfile.write(body)

    def do_GET(self):
        self.respond(True)

    def do_HEAD(self):
        self.respond(False)


with HTTPServer(("0.0.0.0" if cni else "127.0.0.1", 5284), Registry) as server:
    directory.joinpath("registry-ready").touch()
    server.serve_forever()
