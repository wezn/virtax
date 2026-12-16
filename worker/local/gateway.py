#!/usr/bin/env python3
"""Unprivileged keeper of one isolated Linux network namespace.

Only the worker-side Unix socket can launch the installed VMM. The guest
port exposes health and, on opt-in networks, one bounded cuBLAS operation.
"""

import asyncio
import ctypes as c
import fcntl
import json
import math
import os
import re
import socket
import struct
import sys
from pathlib import Path

LIMIT = 256 * 1024


def matrix(value):
    if not isinstance(value, list) or not 1 <= len(value) <= 256 or not isinstance(value[0], list):
        raise ValueError("expected a matrix with 1–256 rows")
    width = len(value[0])
    if not 1 <= width <= 256 or any(not isinstance(row, list) or len(row) != width for row in value):
        raise ValueError("expected 1–256 columns of the same width")
    vals = [x for row in value for x in row]
    if any(type(x) not in (int, float) or not -1e15 <= x <= 1e15 for x in vals):
        raise ValueError("expected finite numeric values of magnitude at most 1e15")
    return len(value), width, (c.c_float * len(vals))(*vals)


def matmul(lib, req):
    rows, width, a = matrix(req.get("a"))
    k, cols, b = matrix(req.get("b"))
    if width != k:
        raise ValueError("the inner dimensions must match")
    data, name = (c.c_float * (rows * cols))(), c.create_string_buffer(256)
    error = lib.multiply(rows, width, cols, a, b, data, name)
    if error:
        raise RuntimeError(error.decode())
    if not all(math.isfinite(x) for x in data):
        raise ValueError("non-finite result")
    return {
        "device": name.value.decode(),
        "backend": "cuBLAS SGEMM",
        "result": [data[i : i + cols] for i in range(0, len(data), cols)],
    }


class Uplink:
    """Carry Ethernet frames between the namespace TAP and a local slirp socket."""

    def __init__(self):
        self.tap = None
        self.peer = None

    async def connect(self, address):
        loop = asyncio.get_running_loop()
        self.tap = os.open("/dev/net/tun", os.O_RDWR | os.O_NONBLOCK)
        # TUNSETIFF, IFF_TAP | IFF_NO_PI. The worker owns the persistent tap.
        fcntl.ioctl(self.tap, 0x400454CA, struct.pack("16sH", b"vxwan", 0x1002))
        self.peer = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.peer.setblocking(False)
        for _ in range(60):
            try:
                await loop.sock_connect(self.peer, str(address))
                break
            except (FileNotFoundError, ConnectionRefusedError):
                await asyncio.sleep(0.025)
        else:
            raise RuntimeError("the userspace network stack did not start")
        loop.add_reader(self.tap, self.pump, self.tap, self.peer.fileno())
        loop.add_reader(self.peer.fileno(), self.pump, self.peer.fileno(), self.tap)

    def pump(self, source, destination):
        try:
            packet = os.read(source, 65536)
            if not packet:
                self.close()
                return
            os.write(destination, packet)
        except BlockingIOError:
            # A congested destination drops one frame. Never block the
            # control socket, the private network or another machine.
            pass
        except OSError as exc:
            print(f"uplink down ({exc})", file=sys.stderr)
            self.close()

    def close(self):
        loop = asyncio.get_running_loop()
        if self.peer is not None:
            loop.remove_reader(self.peer.fileno())
            self.peer.close()
            self.peer = None
        if self.tap is not None:
            loop.remove_reader(self.tap)
            os.close(self.tap)
            self.tap = None


class Gateway:
    def __init__(self, home, network):
        self.home = home
        self.path = home / "networks" / network
        self.config = json.loads((self.path / "config.json").read_text())
        self.children = {}
        self.stop = asyncio.Event()
        self.lib = None
        self.uplink = Uplink()
        self.gpu_lock = asyncio.Lock()
        self.jobs = 0
        self.device = None
        if self.config["gpu"]:
            self.lib = c.CDLL(str(home / "bin/libvirtax-gpu.so"))
            self.lib.multiply.argtypes = [c.c_int] * 3 + [c.POINTER(c.c_float)] * 3 + [c.c_char_p]
            self.lib.multiply.restype = c.c_char_p

    def info(self):
        return {
            "network": self.config["name"],
            "gpu": self.config["gpu"],
            "device": self.device,
            "jobs": self.jobs,
            "internet": self.uplink.peer is not None,
        }

    async def launch(self, name):
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", name):
            raise ValueError("invalid machine name")
        directory = self.home / "machines" / name
        machine = json.loads((directory / "config.json").read_text())
        if machine["network"] != self.config["name"] or name in self.children:
            raise ValueError("wrong network or VMM already running")
        sock = directory / "vmm.sock"
        if sock.exists():
            raise ValueError("VMM socket already exists")
        with (directory / "vmm.log").open("wb") as log:
            child = await asyncio.create_subprocess_exec(
                self.home / "bin/virtax-vmm",
                "--orders",
                sock,
                "--ram-file",
                directory / "ram.raw",
                "--assets",
                self.home / "assets",
                stdin=asyncio.subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env={"PATH": "/usr/bin:/usr/sbin", "VIRTAX_LOG": "info", "TOKIO_WORKER_THREADS": "2"},
            )
        self.children[name] = child

        async def watch():
            await child.wait()
            self.children.pop(name, None)

        asyncio.create_task(watch())
        return {"pid": child.pid}

    async def control(self, reader, writer):
        try:
            request = json.loads(await asyncio.wait_for(reader.readline(), 3))
            if not isinstance(request, dict):
                raise TypeError("expected a control request")
            if request.get("launch"):
                reply = await self.launch(request["launch"])
            elif request.get("shutdown") and not self.children:
                reply = {"stopped": True}
                self.stop.set()
            else:
                reply = {**self.info(), "machines": sorted(self.children)}
        except (OSError, ValueError, TypeError, KeyError, RuntimeError) as error:
            reply = {"error": str(error)}
        writer.write(json.dumps(reply).encode() + b"\n")
        await writer.drain()
        writer.close()

    async def request(self, reader):
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        lines = head.decode("ascii").split("\r\n")
        verb, path, _ = lines[0].split()
        if verb == "GET" and path == "/health":
            return 200, self.info()
        if verb != "POST" or path != "/v1/matmul" or not self.lib:
            return 404, {"error": "unknown operation"}
        if self.gpu_lock.locked():
            return 429, {"error": "GPU queue is busy"}
        lengths = [
            int(line.split(":", 1)[1]) for line in lines if line.lower().startswith("content-length:")
        ]
        if len(lengths) != 1 or not 0 < lengths[0] <= LIMIT:
            return 413, {"error": "expected a JSON body of at most 256 KiB"}
        body = json.loads(await asyncio.wait_for(reader.readexactly(lengths[0]), 10))
        if not isinstance(body, dict):
            raise TypeError("expected an object")
        # A different client may have submitted work while we read the body.
        if self.gpu_lock.locked():
            return 429, {"error": "GPU queue is busy"}
        async with self.gpu_lock:
            result = await asyncio.to_thread(matmul, self.lib, body)
            self.jobs += 1
            self.device = result["device"]
            return 200, result

    async def guest(self, reader, writer):
        try:
            # Bound socket reads individually. Cancelling a task cannot
            # stop a native CUDA call, so hold its lock until it returns.
            status, result = await self.request(reader)
        except (ValueError, KeyError, TypeError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            status, result = 400, {"error": "invalid request or matrix"}
        except TimeoutError:
            status, result = 408, {"error": "request timed out"}
        except (RuntimeError, OSError, c.ArgumentError):
            status, result = 503, {"error": "matrix operation unavailable"}
        data = json.dumps(result, allow_nan=False).encode()
        writer.write(
            (
                f"HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(data)}\r\nConnection: close\r\n\r\n"
            ).encode()
            + data
        )
        try:
            await asyncio.wait_for(writer.drain(), 3)
        finally:
            writer.close()

    async def serve(self):
        ip = f"10.77.{self.config['index']}.1"
        if self.config.get("internet"):
            await self.uplink.connect(self.path / "uplink.sock")
        async with (
            await asyncio.start_server(self.guest, ip, 7413, limit=8192),
            await asyncio.start_unix_server(self.control, self.path / "control.sock", limit=1024),
        ):
            await self.stop.wait()
        self.uplink.close()


if __name__ == "__main__":
    if os.geteuid() == 0:
        raise SystemExit("the network keeper must run unprivileged")
    os.umask(0o077)
    asyncio.run(Gateway(Path(sys.argv[1]), sys.argv[2]).serve())
