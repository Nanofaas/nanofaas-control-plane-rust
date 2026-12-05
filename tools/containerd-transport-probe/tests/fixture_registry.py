"""A read-only OCI registry with one synthetic layer and no credentials."""

import gzip
import hashlib
import io
import json
import platform
import sys
import tarfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


def digest(body):
    return "sha256:" + hashlib.sha256(body).hexdigest()


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode()


directory = Path(sys.argv[1])
architecture = {"x86_64": "amd64", "aarch64": "arm64"}[platform.machine()]
uncompressed = io.BytesIO()
with tarfile.open(fileobj=uncompressed, mode="w") as archive:
    marker = tarfile.TarInfo("fixture.txt")
    marker.size = 7
    marker.mode = 0o644
    archive.addfile(marker, io.BytesIO(b"fixture"))
layer = gzip.compress(uncompressed.getvalue(), mtime=0)
diff_id = digest(uncompressed.getvalue())
config = encode(
    {"architecture": architecture, "os": "linux",
     "rootfs": {"type": "layers", "diff_ids": [diff_id]}, "config": {}}
)
config_type = "application/vnd.oci.image.config.v1+json"
layer_type = "application/vnd.oci.image.layer.v1.tar+gzip"
manifest_type = "application/vnd.oci.image.manifest.v1+json"
manifest = encode(
    {"schemaVersion": 2, "mediaType": manifest_type,
     "config": {"mediaType": config_type, "digest": digest(config), "size": len(config)},
     "layers": [{"mediaType": layer_type, "digest": digest(layer), "size": len(layer)}]}
)
directory.joinpath("config-digest").write_text(digest(config))
directory.joinpath("diff-id").write_text(diff_id)
objects = {
    "/v2/": ("application/json", b"{}"),
    "/v2/nanofaas/probe/manifests/fixture": (manifest_type, manifest),
    "/v2/nanofaas/probe/manifests/" + digest(manifest): (manifest_type, manifest),
    "/v2/nanofaas/probe/blobs/" + digest(config): (config_type, config),
    "/v2/nanofaas/probe/blobs/" + digest(layer): (layer_type, layer),
}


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


with HTTPServer(("127.0.0.1", 5284), Registry) as server:
    directory.joinpath("registry-ready").touch()
    server.serve_forever()
