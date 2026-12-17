"""Serve the bundled Alpine image and locally imported Docker images, read only."""

import gzip
import hashlib
import json
import os
import platform
import re
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

BASE = Path(__file__).resolve().parents[1]
ROOT = BASE / "client/registry"
HOST = "10.79.0.10:5443"
OCI = "application/vnd.oci.image."
ARCH = {"aarch64": "arm64", "x86_64": "amd64"}[platform.machine()]
NAME = r"[a-z0-9][a-z0-9_-]{0,62}"


def store(stream, kind):
    digest = hashlib.sha256()
    with tempfile.NamedTemporaryFile(dir=ROOT, delete=False) as file:
        for part in iter(lambda: stream.read(1024 * 1024), b""):
            file.write(part)
            digest.update(part)
        size = file.tell()
    key = "sha256:" + digest.hexdigest()
    Path(file.name).replace(ROOT / key)
    return {"mediaType": OCI + kind, "digest": key, "size": size}


def encoded(value, kind):
    import io

    return store(io.BytesIO(json.dumps(value, separators=(",", ":")).encode()), kind)


def publish(name, config, layers):
    manifest = encoded(
        {
            "schemaVersion": 2,
            "mediaType": OCI + "manifest.v1+json",
            "config": config,
            "layers": layers,
        },
        "manifest.v1+json",
    )
    descriptor = dict(manifest, platform={"os": "linux", "architecture": ARCH})
    index = encoded(
        {
            "schemaVersion": 2,
            "mediaType": OCI + "index.v1+json",
            "manifests": [descriptor],
        },
        "index.v1+json",
    )
    tag = ROOT / name
    with tempfile.NamedTemporaryFile(dir=ROOT, delete=False) as tmp:
        tmp.write(index["digest"].encode())
    Path(tmp.name).replace(tag)
    return f"{HOST}/local/{name}:latest"


def alpine():
    with (BASE / "alpine.tar.gz").open("rb") as f:
        layer = store(f, "layer.v1.tar+gzip")
    with gzip.open(BASE / "alpine.tar.gz") as f:
        diff = "sha256:" + hashlib.file_digest(f, "sha256").hexdigest()
    config = encoded(
        {
            "architecture": ARCH,
            "os": "linux",
            "config": {
                "Env": [
                    "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
                ],
                "Cmd": [
                    "/bin/sh",
                    "-c",
                    'trap "exit 0" TERM INT; while :; do sleep 86400 & wait $!; done',
                ],
            },
            "rootfs": {"type": "layers", "diff_ids": [diff]},
        },
        "config.v1+json",
    )
    return publish("alpine", config, [layer])


def import_image(name, image):
    if name == "alpine" or not re.fullmatch(NAME, name):
        raise SystemExit("Choose a short lowercase name other than the bundled alpine.")
    # Read only regular archive members, without extracting paths on the host.
    with tempfile.TemporaryDirectory(dir=ROOT) as work:
        path = Path(work) / "image.tar"
        subprocess.run(
            ["docker", "image", "save", "-o", str(path), "--", image], check=True
        )
        with tarfile.open(path) as archive:

            def member(key):
                obj = archive.getmember(key)
                if not obj.isfile():
                    raise ValueError(f"{key} is not a regular file")
                return archive.extractfile(obj)

            [entry] = json.load(member("manifest.json"))
            config = json.load(member(entry["Config"]))
            if (config["os"], config["architecture"]) != ("linux", ARCH):
                raise SystemExit(f"This cluster needs a linux/{ARCH} image.")
            layers = []
            for key in entry["Layers"]:
                file = member(key)
                kind = "layer.v1.tar"
                if file.peek(2).startswith(b"\x1f\x8b"):
                    kind += "+gzip"
                elif file.peek(4).startswith(b"\x28\xb5\x2f\xfd"):
                    kind += "+zstd"
                layers.append(store(file, kind))
            print(
                publish(name, store(member(entry["Config"]), "config.v1+json"), layers)
            )


class Registry(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/v2/":
            self.send_response(200)
            self.send_header("Docker-Distribution-Api-Version", "registry/2.0")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        found = re.fullmatch(
            rf"/v2/local/({NAME})/(manifests|blobs)/(latest|sha256:[a-f0-9]{{64}})",
            path,
        )
        if not found:
            return self.send_error(404)
        name, kind, key = found.groups()
        try:
            if key == "latest":
                key = (ROOT / name).read_text()
            if not re.fullmatch("sha256:[a-f0-9]{64}", key):
                return self.send_error(404)
            file = (ROOT / key).open("rb")
        except FileNotFoundError:
            return self.send_error(404)
        with file:
            mime = "application/octet-stream"
            if kind == "manifests":
                mime = json.load(file)["mediaType"]
                file.seek(0)
            self.send_response(200)
            self.send_header("Content-Length", str(os.fstat(file.fileno()).st_size))
            self.send_header("Content-Type", mime)
            self.send_header("Docker-Content-Digest", key)
            self.send_header("Docker-Distribution-Api-Version", "registry/2.0")
            self.end_headers()
            if self.command == "GET":
                shutil.copyfileobj(file, self.wfile)


if __name__ == "__main__":
    os.umask(0o077)
    ROOT.mkdir(exist_ok=True)
    if len(sys.argv) == 3:
        import_image(*sys.argv[1:])
    else:
        alpine()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(
            BASE / "client/registry.pem", BASE / "client/registry.key"
        )
        server = ThreadingHTTPServer(("10.79.0.10", 5443), Registry)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        server.serve_forever()
