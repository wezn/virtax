"""Lifecycle of a private, two-worker Virtax evaluation cluster.

Only the three loopback listeners cross the namespace boundary. The
supervisor mounts private proc, sysfs, bpffs and run directories. It never
changes a host route, host sysctl, kernel module or service.
"""

import contextlib
import fcntl
import json
import os
import pwd
import secrets
import signal
import socket
import stat
import subprocess as sp
import sys
import tempfile
import time
import tomllib
from pathlib import Path

SCRIPT = Path(__file__).resolve()
BASE = SCRIPT.parents[1]
BIN = BASE / "bin"
GUEST = BASE / "guest"
CLIENT = BASE / "client"
STATE = BASE / "state"
DATA = Path("/tmp/virtax")
OWNER = pwd.getpwuid(BASE.stat().st_uid)
PYTHON = "/usr/bin/python3"
PATH = "/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
OWNER_ARGS = [
    "setpriv",
    f"--reuid={OWNER.pw_uid}",
    f"--regid={OWNER.pw_gid}",
    "--init-groups",
    "--no-new-privs",
    "env",
    "-i",
    "PATH=" + PATH,
    "HOME=" + OWNER.pw_dir,
    "USER=" + OWNER.pw_name,
]
CONTROL = "10.79.0.10"
PORTS = "10.79.0.20"
HOSTS = "10.79.0.21"
REGISTRY = CONTROL + ":5443"
# The initial 32 GiB stretches never move. The control plane hands out
# additional space in whole 64 GiB pieces after the workers report growth.
POOL_PIECE = 64 << 30


def command(*args, **kwargs):
    return sp.run(args, check=True, **kwargs)


def as_owner(path, value):
    # No privileged writes into the client directory. Secrets go via stdin.
    command(
        *OWNER_ARGS,
        PYTHON,
        "-I",
        "-c",
        """
from pathlib import Path
import os, sys, tempfile
p = Path(sys.argv[1])
with tempfile.NamedTemporaryFile(dir=p.parent, delete=False) as f:
    f.write(sys.stdin.buffer.read())
os.replace(f.name, p)
""",
        path,
        input=value,
        cwd=BASE,
    )


def pool_size(root):
    path = root / "pool"
    metadata = path.lstat()
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise RuntimeError("expected a private storage pool file")
    size = metadata.st_size
    if size < POOL_PIECE or size % POOL_PIECE:
        raise RuntimeError("unexpected storage pool size")
    for worker in ("worker-1", "worker-2"):
        config = root / worker / "storage.toml"
        if config.exists():
            previous = tomllib.loads(config.read_text())["pools"]["pool"]["size"]
            if size < previous:
                raise RuntimeError("the storage pool is smaller than its recorded size")
    return size


def write_storage(root, node, size):
    # The supervisor may relaunch a storage process during live growth.
    # Replace its configuration as a whole, using the namespace's paths.
    config = root / node / "storage.toml"
    with tempfile.NamedTemporaryFile(dir=config.parent, mode="w", delete=False) as tmp:
        tmp.write(f"""
node = "{node}"
local = "{DATA / node}/local"
[pools.pool]
file = "{DATA}/pool"
size = {size}
""")
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, config)


def grow_pool(root, target):
    if not target.isascii() or not target.isdecimal() or len(target) > 6:
        raise SystemExit("Use a total size in GiB, for example 128.")
    size = int(target) << 30
    if not (root / "pool").exists():
        raise SystemExit("Start the cluster once before growing its pool.")
    old = pool_size(root)
    if size <= old or size % POOL_PIECE:
        raise SystemExit("Choose a larger total size in multiples of 64 GiB.")
    # The lifecycle lock serializes this with startup and other resizes.
    # Extend the same inode the storage processes have open. Never shrink it.
    with (root / "pool").open("r+b") as pool:
        if os.fstat(pool.fileno()).st_size != old:
            raise SystemExit("Pool size changed. Check it again.")
        pool.truncate(size)
        os.fsync(pool.fileno())
    for worker in ("worker-1", "worker-2"):
        write_storage(root, worker, size)
    print(
        f"Pool grew from {old >> 30} to {size >> 30} GiB. Workers refresh within a minute."
    )


def configure():
    for key in ("kek", "node-key"):
        if not Path(key).exists():
            Path(key).write_text(secrets.token_hex(32))
    if not Path("ca.pem").exists():
        command(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-subj",
            "/CN=Virtax evaluation CA",
            "-days",
            "3650",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
        )
    command(
        "openssl",
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        "registry.key",
        "-out",
        "registry.csr",
        "-subj",
        "/CN=" + CONTROL,
    )
    Path("registry.ext").write_text(
        f"subjectAltName=IP:{CONTROL}\nextendedKeyUsage=serverAuth\n"
    )
    command(
        "openssl",
        "x509",
        "-req",
        "-in",
        "registry.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-out",
        "registry.pem",
        "-days",
        "365",
        "-extfile",
        "registry.ext",
    )
    for name in ("registry.pem", "registry.key", "ca.pem"):
        as_owner(CLIENT / name, Path(name).read_bytes())
    common = f"""
[common]
controls = [{{name = "ctl-0", at = "{CONTROL}"}}]
kek = "{Path("kek").read_text()}"
node_key = "{Path("node-key").read_text()}"
name_servers = ["{HOSTS}"]
ranges = [
    {{name="ports", use="ports", blocks=["{PORTS}/32"]}},
    {{name="hosts", use="hosts", blocks=["{HOSTS}/32"]}}
]
default_issuer = "local"

[[common.issuers]]
kind = "ca"
name = "local"
certificate = '''{Path("ca.pem").read_text()}'''
key = '''{Path("ca.key").read_text()}'''

[common.api]
hostname = "api.virtax.test"

[common.console]
hostname = "console.virtax.test"

[common.sign_in]
issuer = "http://127.0.0.1:7482"
client = "virtax-console"
secret = "{(CLIENT / "client-secret").read_text()}"
console = "http://127.0.0.1:7480"
admit = {{emails = ["user@virtax.test"]}}
"""
    if not (DATA / "pool").exists():
        if any(DATA.glob("worker-*/storage.toml")):
            raise RuntimeError("the existing storage pool is missing")
        with (DATA / "pool").open("xb") as pool:
            pool.truncate(POOL_PIECE)
    size = pool_size(DATA)
    for i, node in enumerate(["ctl-0", "worker-1", "worker-2", "ingress-0"]):
        d = DATA / node
        (d / "keep").mkdir(parents=True, exist_ok=True)
        address = f"10.79.0.1{i}"
        own = f"""
[own]
name = "{node}"
at = "{address}"
listen = "{address}"
keep = "{d}/keep"
"""
        if i == 3:
            own += f'addresses = ["{PORTS}","{HOSTS}"]\n'
            own += f'dns = {{address = "{HOSTS}", name = "ns.virtax.test"}}\n'
        elif i in (1, 2):
            own += "spare = 1\n"
            for folder in ("vmms", "memory", "local", "scratch", "shown"):
                (d / folder).mkdir(mode=0o700, exist_ok=True)
            write_storage(DATA, node, size)
        (d / "node.toml").write_text(common + own)


def isolate():
    if os.getpid() != 1 or os.geteuid() != 0:
        raise RuntimeError("run inside a private PID and network namespace")
    command("mount", "-t", "sysfs", "sys", "/sys")
    for directory in ("/tmp", "/run", "/var/tmp"):
        command(
            "mount",
            "-t",
            "tmpfs",
            "-o",
            "mode=1777" if directory != "/run" else "mode=755",
            "tmpfs",
            directory,
        )
    DATA.mkdir(mode=0o700)
    command("mount", "--bind", STATE, DATA)
    os.chdir(DATA)
    command("hostname", "virtax-eval")
    # On systemd-resolved hosts the symlink points into the private /run.
    resolv = Path("/etc/resolv.conf").resolve()
    if resolv.is_relative_to("/run"):
        resolv.parent.mkdir(parents=True, exist_ok=True)
        # Only the freshly mounted tmpfs is involved. Allow unprivileged
        # commands in this namespace to traverse the resolver's directory.
        for parent in resolv.parents:
            if parent == Path("/run"):
                break
            parent.chmod(0o755)
        resolv.touch()
    Path("resolv.conf").write_text(
        f"nameserver {HOSTS}\noptions timeout:1 attempts:1\n"
    )
    Path("resolv.conf").chmod(0o644)
    command("mount", "--bind", DATA / "resolv.conf", resolv)
    command("ip", "link", "set", "lo", "up")
    command("ip", "link", "add", "br0", "type", "bridge")
    command("ip", "addr", "add", CONTROL + "/24", "dev", "br0")
    command("ip", "link", "set", "br0", "up")
    for i in (1, 2, 3):
        ns, peer = f"vxt{i}", f"p{i}"
        command("ip", "netns", "add", ns)
        command(
            "ip",
            "link",
            "add",
            peer,
            "type",
            "veth",
            "peer",
            "name",
            "eth0",
            "netns",
            ns,
        )
        command("ip", "link", "set", peer, "master", "br0")
        command("ip", "link", "set", peer, "up")
        command("ip", "-n", ns, "link", "set", "lo", "up")
        command("ip", "-n", ns, "addr", "add", f"10.79.0.1{i}/24", "dev", "eth0")
        command("ip", "-n", ns, "link", "set", "eth0", "up")
        command("ip", "-n", ns, "route", "add", "default", "via", CONTROL)
    for address in (PORTS, HOSTS):
        command("ip", "-n", "vxt3", "addr", "add", address + "/24", "dev", "eth0")


def node_prefix(i):
    return [
        "nsenter",
        f"--net=/run/netns/vxt{i}",
        "unshare",
        "--mount",
        "--propagation",
        "private",
        "sh",
        "-ec",
        """
        mount -t sysfs sys /sys
        mount -t bpf bpf /sys/fs/bpf
        exec "$@"
        """,
        "node",
    ]


def working(address, port):
    try:
        with socket.create_connection((address, port), timeout=0.5):
            return True
    except OSError:
        return False


class Cluster:
    def __init__(self):
        self.children = {}
        self.env = dict(os.environ, VIRTAX_API=CONTROL)
        self.commands = {}
        self.retry_at = {}

    def launch(self, name, *args, environment=None, fds=()):
        self.commands[name] = (args, environment, fds)
        self.retry_at[name] = time.monotonic() + 2
        with open(f"{name}.log", "ab", buffering=0) as log:
            self.children[name] = sp.Popen(
                args,
                stdin=sp.DEVNULL,
                stdout=log,
                stderr=log,
                env=environment,
                pass_fds=fds,
            )

    def helper(self, name, sockets=()):
        # The unprivileged front ends are stateless. Keep the pre-bound
        # listeners in PID 1 so a replacement relay inherits the same sockets.
        self.launch(
            name,
            *OWNER_ARGS,
            PYTHON,
            "-I",
            SCRIPT.with_name(name + ".py"),
            *map(str, sockets),
            fds=sockets,
        )

    def recover(self):
        # Match the packaged services' supervision. Restart only the lost
        # service. The worker reattaches to its surviving VMMs, each of which
        # owns its own guest memory and reconnects its storage independently.
        for name, (args, environment, fds) in self.commands.items():
            if (
                self.children[name].poll() is None
                or time.monotonic() < self.retry_at[name]
            ):
                continue
            print(f"restarting {name}", flush=True)
            try:
                self.launch(name, *args, environment=environment, fds=fds)
            except OSError as exc:
                print(f"could not restart {name}: {exc}", flush=True)

    def check(self):
        for name, process in self.children.items():
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited. See {STATE}/{name}.log")

    def wait(self, what, ready, seconds=60):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.check()
            if ready():
                return
            time.sleep(0.25)
        raise RuntimeError(f"timed out waiting for {what}")

    def vx(self, *args, stdin=None):
        reply = command(
            BIN / "vx",
            "--json",
            *args,
            env=self.env,
            stdout=sp.PIPE,
            input=stdin,
            timeout=300,
        )
        return json.loads(reply.stdout or b"{}")

    def join(self, node, kind, address):
        # Like virtax-install, allow for a node opening its port before it
        # reports its cluster rules. Other join failures are terminal.
        deadline = time.monotonic() + 60
        while True:
            self.check()
            args = [BIN / "vx", "--json", "node", "join", node, kind, address]
            result = sp.run(
                args, check=False, env=self.env, capture_output=True, timeout=30
            )
            if not result.returncode:
                return
            message = result.stderr or result.stdout
            try:
                error = json.loads(message)
            except ValueError:
                error = {}
            if (
                not isinstance(error, dict)
                or error.get("failure") != "conflict"
                or "agreed" not in error
                or "applies" not in error
                or time.monotonic() >= deadline
            ):
                raise RuntimeError(
                    f"Could not join {node}: {message.decode(errors='replace')}"
                )
            time.sleep(1.5)

    def start_worker(self, i):
        name = f"worker-{i}"
        d = DATA / name
        env = dict(
            os.environ,
            VIRTAX_MEMORY_DIRECTORY=str(d / "memory"),
            SSL_CERT_FILE=str(DATA / "ca.pem"),
        )
        sockets = ["--link", d / "link.sock", "--blocks", d / "blocks.sock"]
        for path in (d / "link.sock", d / "blocks.sock", d / "control.sock"):
            if path.is_socket():
                path.unlink()
        self.launch(
            f"storage-{i}",
            *node_prefix(i),
            BIN / "virtax-worker",
            "storage",
            "--config",
            d / "storage.toml",
            *sockets,
            environment=env,
        )
        self.wait(f"{name} storage", (d / "link.sock").is_socket)
        half = POOL_PIECE // 2
        library = (GUEST / "manifest").read_text().strip().split("=", 1)[1]
        image = "Image" if (GUEST / "Image").exists() else "bzImage"
        self.launch(
            name,
            *node_prefix(i),
            BIN / "virtax-worker",
            "--config",
            d / "node.toml",
            "--stretch",
            f"pool:{(i - 1) * half}:{i * half}",
            "--held",
            d / "held.json",
            "--pools",
            d / "storage.toml",
            *sockets,
            "--vmm",
            BIN / "virtax-vmm",
            "--vmms",
            d / "vmms",
            "--kernel",
            GUEST / image,
            "--firmware",
            GUEST / "firmware.fd",
            "--assets",
            GUEST / "assets",
            "--library",
            library,
            "--taps",
            "virtax-x",
            "--network",
            "--outside",
            "eth0",
            "--scratch",
            d / "scratch",
            "--vmm-assets",
            d / "shown",
            "--control",
            d / "control.sock",
            # Both workers see the same CPUs and /proc/meminfo. Only the
            # worker process reports a share of that common capacity.
            environment=dict(env, VIRTAX_SINGLE_HOST_WORKER=str(i)),
        )

    def start(self, sockets):
        configure()
        ctl = DATA / "ctl-0/node.toml"
        self.helper("identity")
        self.helper("registry")
        self.launch("control", BIN / "virtax-control", "--config", ctl)
        self.wait("control", lambda: working(CONTROL, 7400))
        key = Path("operator")
        if not key.exists():
            result = command(
                BIN / "virtax-control",
                "key",
                "--config",
                ctl,
                "--name",
                "single-host",
                stdout=sp.PIPE,
                timeout=30,
            )
            key.write_bytes(result.stdout.strip())
        self.env["VIRTAX_API_KEY"] = key.read_text()
        self.launch(
            "console",
            BIN / "virtax-console",
            "--config",
            ctl,
            "--listen",
            CONTROL + ":7480",
            "--control",
            CONTROL,
        )
        for i in (1, 2):
            self.start_worker(i)
        self.launch(
            "ingress",
            *node_prefix(3),
            BIN / "virtax-ingress",
            "--config",
            DATA / "ingress-0/node.toml",
            "--edge",
            "eth0",
        )
        members = {member["name"] for member in self.vx("node", "list")["members"]}
        for i, node in enumerate(("worker-1", "worker-2", "ingress-0"), 1):
            at = f"10.79.0.1{i}"
            self.wait(node, lambda at=at: working(at, 7402))
            if node not in members:
                self.join(node, "ingress" if i == 3 else "worker", at)

        def serving():
            nodes = self.vx("node", "list")["members"]
            return len(nodes) == 3 and all(n.get("health") == "alive" for n in nodes)

        self.wait("two workers and ingress", serving, 90)
        if not self.vx("zone", "list").get("zones"):
            self.vx("zone", "create", "virtax.test")
        # The image fetcher contacts private registry addresses only when
        # explicitly registered. The read-only registry needs no user secrets.
        if not any(
            item["registry"] == REGISTRY
            for item in self.vx("registry-credential", "list").get("credentials", [])
        ):
            self.vx(
                "registry-credential",
                "create",
                REGISTRY,
                "--username",
                "local",
                "--password-stdin",
                stdin=secrets.token_hex(32).encode(),
            )
        self.wait("registry", lambda: working(CONTROL, 5443))
        self.wait("console", lambda: working(CONTROL, 7480))
        self.wait("sign-in", lambda: working("127.0.0.1", 7481))
        self.helper("relay", sockets)
        as_owner(
            CLIENT / "session",
            key.read_bytes() + f" {os.fstat(sockets[0]).st_ino}".encode(),
        )
        self.check()
        # Only bring back machines hibernated by this launcher's own stop.
        # Leave manually hibernated and stopped machines where they are.
        wake = Path("wake.json")
        if wake.exists():
            for machine, phase in json.loads(wake.read_text()).items():
                try:
                    if self.vx("machine", "get", machine)["phase"] == "hibernated":
                        self.vx("machine", "wake", machine, "--wait")
                        if phase == "paused":
                            self.vx("machine", "pause", machine, "--wait")
                except (sp.SubprocessError, ValueError, KeyError):
                    Path("wake-failed").touch()
                    print(f"check the state of {machine} after restart", flush=True)
            wake.unlink()
        Path("ready").touch()

    def hibernate(self):
        wake = Path("wake.json")
        before = json.loads(wake.read_text()) if wake.exists() else {}
        for machine in self.vx("machine", "list").get("machines", []):
            if machine["phase"] in ("running", "paused"):
                self.vx("machine", "hibernate", machine["id"], "--wait")
                before[machine["id"]] = machine["phase"]
                wake.with_suffix(".tmp").write_text(json.dumps(before))
                wake.with_suffix(".tmp").replace(wake)
        for machine in self.vx("machine", "list").get("machines", []):
            if machine["phase"] not in ("stopped", "hibernated"):
                raise RuntimeError(
                    f"{machine['id']} is {machine['phase']}, leaving cluster up"
                )

    def shutdown(self):
        Path("ready").unlink(missing_ok=True)
        for group in (
            ("relay", "console", "identity", "registry", "ingress"),
            ("worker-1", "worker-2"),
            ("storage-1", "storage-2"),
            ("control",),
        ):
            children = [self.children[name] for name in group if name in self.children]
            for child in children:
                if child.poll() is None:
                    child.terminate()
            for child in children:
                try:
                    child.wait(timeout=25)
                except sp.TimeoutExpired:
                    print(f"slow shutdown of {child.pid}", flush=True)

    def serve(self, sockets):
        isolate()
        try:
            self.start(sockets)
            signal.signal(signal.SIGTERM, lambda *_: Path("stop").touch())
            while True:
                # Reap any retired VMMs adopted by PID 1.
                while True:
                    try:
                        ended = os.waitid(
                            os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT
                        )
                    except ChildProcessError:
                        break
                    if not ended:
                        break
                    process = next(
                        (p for p in self.children.values() if p.pid == ended.si_pid),
                        None,
                    )
                    if process:
                        process.wait()
                        print(
                            f"service {process.pid} ended with {process.returncode}",
                            flush=True,
                        )
                    else:
                        os.waitpid(ended.si_pid, 0)
                if Path("stop").exists():
                    try:
                        self.hibernate()
                    except (
                        sp.SubprocessError,
                        KeyError,
                        ValueError,
                        OSError,
                        RuntimeError,
                    ) as exc:
                        print(f"stop failed: {exc}", flush=True)
                        Path("stop-failed").touch()
                        Path("stop").unlink(missing_ok=True)
                    else:
                        break
                self.recover()
                time.sleep(0.25)
        finally:
            self.shutdown()


def identity(pid):
    """Confirm this is our original PID 1 even after a reboot or PID reuse."""
    proc = Path("/proc") / str(pid)
    try:
        argv = (proc / "cmdline").read_bytes().split(b"\0")
        if argv[:4] != [os.fsencode(PYTHON), b"-I", os.fsencode(SCRIPT), b"serve"]:
            return None
        if proc.stat().st_uid or (proc / "ns/net").samefile("/proc/self/ns/net"):
            return None
        status = (proc / "status").read_text().splitlines()
        if not any(
            line.startswith("NSpid:") and line.split()[-1] == "1" for line in status
        ):
            return None
        return [
            pid,
            (proc / "stat").read_text().split()[21],
            (proc / "ns/pid").stat().st_ino,
        ]
    except (OSError, IndexError):
        return None


def current():
    file = STATE / "supervisor"
    if file.exists():
        record = json.loads(file.read_text())
        if record == identity(record[0]):
            return record[0]
    return None


def start():
    if current():
        if (STATE / "ready").exists():
            print("Already running. Use vx-cluster status.")
            return
        raise SystemExit(f"Startup or shutdown is in progress. See {STATE}/cluster.log")
    for entry in ("ready", "stop", "stop-failed", "wake-failed"):
        (STATE / entry).unlink(missing_ok=True)
    environment = {
        "PATH": PATH,
        "HOME": "/tmp",
        "LANG": "C.UTF-8",
        "VIRTAX_LOG": "info",
        "RUST_BACKTRACE": "1",
    }
    log = STATE / "cluster.log"
    with contextlib.ExitStack() as stack:
        fds = []
        for port in (7400, 7480, 7481):
            sock = stack.enter_context(socket.socket())
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
            sock.listen(128)
            fds.append(sock.fileno())
        output = stack.enter_context(log.open("ab", buffering=0))
        process = sp.Popen(
            [
                "unshare",
                "--net",
                "--mount",
                "--uts",
                "--ipc",
                "--pid",
                "--fork",
                "--mount-proc",
                "--kill-child",
                "--propagation",
                "private",
                PYTHON,
                "-I",
                SCRIPT,
                "serve",
                *map(str, fds),
            ],
            pass_fds=fds,
            cwd=BASE,
            env=environment,
            start_new_session=True,
            stdin=sp.DEVNULL,
            stdout=output,
            stderr=sp.STDOUT,
        )
    # unshare --fork keeps a small parent outside the new PID namespace.
    # Record the actual supervisor for nsenter and lifecycle checks.
    children = Path(f"/proc/{process.pid}/task/{process.pid}/children")
    deadline = time.monotonic() + 180
    registered = False
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise SystemExit(f"Cluster failed to start. See {log}")
        if not registered:
            try:
                for pid in children.read_text().split():
                    record = identity(int(pid))
                    if record:
                        (STATE / "supervisor").write_text(json.dumps(record))
                        registered = True
                        break
            except FileNotFoundError:
                continue
        if registered and (STATE / "ready").exists():
            print("Cluster is ready. Use vx-cluster status or vx-cluster open.")
            if (STATE / "wake-failed").exists():
                raise SystemExit(f"Some machines could not be restored. See {log}")
            return
        time.sleep(0.1)
    raise SystemExit(f"Still waiting for startup. See {log}")


def stop():
    if not current():
        print("Already stopped.")
        return
    (STATE / "stop-failed").unlink(missing_ok=True)
    (STATE / "stop").touch()
    deadline = time.monotonic() + 420
    while current():
        if (STATE / "stop-failed").exists():
            raise SystemExit(
                f"Could not hibernate all machines. Cluster left up. See {STATE}/cluster.log"
            )
        if time.monotonic() > deadline:
            raise SystemExit(f"Still waiting for shutdown. See {STATE}/cluster.log")
        time.sleep(0.25)
    print("Stopped. Use vx-cluster start to bring the cluster back.")


def main(action, *args):
    os.umask(0o077)
    os.environ.clear()
    os.environ.update(
        PATH=PATH, LANG="C.UTF-8", HOME="/tmp", VIRTAX_LOG="info", RUST_BACKTRACE="1"
    )
    if os.geteuid() or not OWNER.pw_uid or not (BIN / "vx").is_file():
        raise SystemExit(
            "Run the installed vx-cluster command as the installation owner."
        )
    if action == "serve":
        if len(args) != 3 or os.getpid() != 1:
            raise SystemExit("Missing private namespace or listeners")
        Cluster().serve(tuple(map(int, args)))
        return
    STATE.mkdir(mode=0o700, exist_ok=True)
    if STATE.is_symlink() or STATE.stat().st_uid or STATE.stat().st_mode & 0o077:
        raise SystemExit(f"Expected a private, root-owned directory at {STATE}")
    with (STATE / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if action == "inside" and args:
            pid = current()
            if not pid or not (STATE / "ready").exists():
                raise SystemExit("Cluster is offline. Use vx-cluster start.")
            os.execvp(
                "nsenter",
                [
                    "nsenter",
                    "--target",
                    str(pid),
                    "--net",
                    "--mount",
                    "--uts",
                    "--pid",
                    "--ipc",
                    "--",
                    *OWNER_ARGS,
                    "LANG=C.UTF-8",
                    "SSL_CERT_FILE=" + str(CLIENT / "ca.pem"),
                    "VIRTAX_API=" + CONTROL,
                    *args,
                ],
            )
        elif action == "start" and not args:
            start()
        elif action == "stop" and not args:
            stop()
        elif action == "grow-pool" and len(args) == 1:
            grow_pool(STATE, args[0])
        else:
            raise SystemExit("Use vx-cluster help for usage.")


if __name__ == "__main__":
    main(*sys.argv[1:])
