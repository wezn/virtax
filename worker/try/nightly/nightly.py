"""What the nightly's stages share (worker/try/nightly/*): imported, never run.

A stage is called from the root of a virtax checkout as

    NAME --out DIR --budget SECONDS --run RUN
    NAME --cleanup --run RUN

It reaches staging as the worker/try scripts do: the vx of the build the control node runs, on ctl-0, with the
operator's environment there (~/virtax-env, which reads the API key from its file on ctl-0; the key never leaves
ctl-0 and is never printed). Every machine, disk, network and point it makes carries the label
virtax.test=nightly-RUN; it removes exactly what it made, by id, from its own list (DIR/made.tsv), and --cleanup
removes what a stopped run of RUN left, found by that label and nothing else.

It writes DIR/result.json (status, checks, figures, left_behind, notes) and its logs into DIR.
"""

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

CONTROL = os.environ.get("NIGHTLY_CONTROL", "ctl-0")
WORKERS = os.environ.get("NIGHTLY_WORKERS", "worker-0 worker-1").split()
SSH = [
    "ssh",
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=15",
    "-o", "ServerAliveInterval=15",
    "-o", "ControlMaster=auto",
    "-o", "ControlPath=/tmp/nightly-ssh-%C",
    "-o", "ControlPersist=120",
]
KINDS = ("machine", "point", "disk", "network", "port", "host", "gateway", "certificate")
LISTED = {"machine": "machines", "point": "points", "disk": "disks", "network": "networks", "port": "ports",
          "host": "hosts", "gateway": "gateways", "certificate": "certificates"}
LOG_LIMIT = 15 << 20


def linux_arch():
    """OCI/Go and Alpine names. The runner copies native programs to the nodes."""
    machine = os.uname().machine
    if machine == "x86_64":
        return "amd64", "x86_64"
    if machine in ("aarch64", "arm64"):
        return "arm64", "aarch64"
    raise SystemExit(f"unsupported nightly architecture {machine}")


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ssh(host, command, timeout=60):
    """COMMAND on HOST: (status, stdout, stderr); 255 when HOST does not answer within TIMEOUT."""
    try:
        done = subprocess.run(SSH + [host, command], capture_output=True, text=True, timeout=timeout,
                              stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout, done.stderr
    except subprocess.TimeoutExpired:
        return 255, "", f"no answer from {host} within {timeout} s"


def staging_build():
    """The commit of the build the control node runs, (sha, directory on ctl-0), found by its control binary's
    sha256 among the builds kept on ctl-0; (None, None) when none matches."""
    status, out, _ = ssh(CONTROL, 'h=$(sha256sum /var/tmp/virtax-control/virtax-control | cut -c1-64) && '
                                  'for f in /var/tmp/virtax-[0-9a-f]*/SHA256SUMS; do '
                                  'grep -q "^$h  virtax-control$" "$f" && dirname "$f"; done | head -n 1')
    directory = out.strip() if status == 0 else ""
    if not directory:
        return None, None
    return directory.rsplit("virtax-", 1)[-1], directory


class Failed(Exception):
    pass


class Stage:
    """One stage's run: its arguments, its clock, its log, what it made and its result."""

    def __init__(self, name, cleanup_reserve):
        parser = argparse.ArgumentParser(prog=name)
        parser.add_argument("--out")
        parser.add_argument("--budget", type=int, default=0)
        parser.add_argument("--run", required=True)
        parser.add_argument("--cleanup", action="store_true")
        args = parser.parse_args()
        if not args.cleanup and not (args.out and args.budget):
            parser.error("--out and --budget are wanted unless --cleanup is given")
        self.name = name
        self.run = args.run
        self.label = f"virtax.test=nightly-{args.run}"
        self.cleaning = args.cleanup
        self.began = time.monotonic()
        self.budget = args.budget
        self.reserve = min(cleanup_reserve, max(30, args.budget // 3)) if args.budget else 0
        self.out = Path(args.out) if args.out else None
        if self.out:
            self.out.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.logged = 0
        self.checks = []
        self.figures = {}
        self.left_behind = []
        self.notes = []
        self.made = []
        self.removed = set()
        sha, directory = staging_build()
        self.sha = sha
        self.vx_path = f"{directory}/vx" if directory else "/usr/local/bin/vx"
        self.say(f"{name} of run {args.run}: vx {self.vx_path} on {CONTROL}"
                 + ("" if sha else " (the control's build is not among those kept on ctl-0)"))

    # The clock.
    def left(self):
        """Seconds left before the work must end, the cleanup's reserve kept."""
        return self.budget - self.reserve - (time.monotonic() - self.began)

    def elapsed(self):
        return time.monotonic() - self.began

    # The log: DIR/log.txt (and standard output, which the runner keeps as stage.log).
    def say(self, line):
        text = f"{now()} {line}"
        with self.lock:
            print(text, flush=True)
            if self.out and self.logged < LOG_LIMIT:
                with open(self.out / "log.txt", "a") as log:
                    log.write(text + "\n")
                self.logged += len(text) + 1

    def write(self, name, text):
        if self.out:
            (self.out / name).write_text(text)

    # vx, on ctl-0.
    def vx(self, *args, timeout=300, as_json=True):
        """vx ARGS on the control host: (ok, answer, seconds). The answer is the parsed JSON when AS_JSON and vx
        said JSON, else its text (standard output and error, one line, cut short)."""
        words = " ".join(shlex.quote(str(arg)) for arg in args)
        command = f"source ~/virtax-env && exec {shlex.quote(self.vx_path)} {'--json ' if as_json else ''}{words}"
        began = time.monotonic()
        status, out, err = ssh(CONTROL, command, timeout=timeout)
        seconds = time.monotonic() - began
        if status == 0 and as_json:
            try:
                return True, json.loads(out) if out.strip() else {}, seconds
            except ValueError:
                pass
        said = " ".join((out + " " + err).split())[:600]
        return status == 0, said, seconds

    def vx_out(self, *args, timeout=120):
        """vx ARGS on the control host, its output kept apart: (ok, stdout, stderr, seconds)."""
        words = " ".join(shlex.quote(str(arg)) for arg in args)
        command = f"source ~/virtax-env && exec {shlex.quote(self.vx_path)} {words}"
        began = time.monotonic()
        status, out, err = ssh(CONTROL, command, timeout=timeout)
        return status == 0, out, " ".join(err.split())[:600], time.monotonic() - began

    def make(self, kind, *args, timeout=300):
        """vx ARGS that make a KIND, labelled for the run and kept in its list: the new thing's id. Fails with vx's
        own words when it is not made."""
        args = list(args)
        at = args.index("--") if "--" in args else len(args)
        ok, answer, _ = self.vx(*args[:at], "--label", self.label, *args[at:], timeout=timeout)
        ident = answer.get("id") if ok and isinstance(answer, dict) else None
        if not ident:
            raise Failed(f"no {kind} from vx {' '.join(str(arg) for arg in args[:2])}: {answer}")
        self.keep(kind, ident)
        return ident

    def inside(self, machine, command, timeout=120):
        """sh -c COMMAND inside MACHINE, through vx machine exec: (ok, standard output as it was written,
        standard error cut short)."""
        ok, out, err, _ = self.vx_out("machine", "exec", "--no-terminal", "--timeout", f"{timeout}s", machine, "--",
                                      "sh", "-c", command, timeout=timeout + 60)
        return ok, out, err

    def vx_at(self, *args, timeout=300, as_json=True):
        """vx ARGS as vx() does, with the times it began and ended on the control host's clock, in seconds:
        (ok, answer, began, ended). A figure taken from them is what a caller on the control host sees, without
        the ssh from here in between. began and ended are None when the control host did not answer."""
        words = " ".join(shlex.quote(str(arg)) for arg in args)
        command = (f"source ~/virtax-env && b=$(date +%s.%N) && {shlex.quote(self.vx_path)} "
                   f"{'--json ' if as_json else ''}{words}; s=$?; echo \"nightly-clock $b $(date +%s.%N)\" >&2; "
                   f"exit $s")
        status, out, err = ssh(CONTROL, command, timeout=timeout)
        began = ended = None
        lines = err.splitlines()
        if lines and lines[-1].startswith("nightly-clock "):
            _, first, last = lines.pop().split()
            began, ended = float(first), float(last)
            err = "\n".join(lines)
        if status == 0 and as_json:
            try:
                return True, json.loads(out) if out.strip() else {}, began, ended
            except ValueError:
                pass
        said = " ".join((out + " " + err).split())[:600]
        return status == 0, said, began, ended

    def vx_program(self, directory):
        """Writes DIRECTORY/vx, a program a worker/try script runs as its vx (VX=...): the same vx on the control
        host, run the same way, that also labels every create with the run's label, so that what the script makes
        is found by that label. It reads nothing from standard input. Returns its path."""
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        program = directory / "vx"
        ssh_words = " ".join(shlex.quote(word) for word in SSH)
        program.write_text(f"""#!/bin/bash
# vx of the nightly's run {self.run}: {self.vx_path} on {CONTROL}, with the operator's environment there.
args=("$@")
first=-1 second=-1
for i in "${{!args[@]}}"; do
    case "${{args[$i]}}" in --) break ;; -*) continue ;; esac
    if [ $first -lt 0 ]; then first=$i; else second=$i; break; fi
done
if [ $second -ge 0 ]; then
    case "${{args[$first]}} ${{args[$second]}}" in
    "machine create" | "machine capture" | "disk create" | "disk copy" | "disk from-image" | "network create" | "port allocate" | "host create" | "gateway create")
        args=("${{args[@]:0:$((second + 1))}}" --label {shlex.quote(self.label)} "${{args[@]:$((second + 1))}}") ;;
    esac
fi
exec {ssh_words} -n {shlex.quote(CONTROL)} "source ~/virtax-env && exec {shlex.quote(self.vx_path)} $(printf '%q ' "${{args[@]}}")"
""")
        program.chmod(0o755)
        return str(program)

    def listed(self, kind, *filters):
        ok, answer, _ = self.vx(kind, "list", *filters, timeout=120)
        if not ok or not isinstance(answer, dict):
            raise Failed(f"the {kind}s cannot be listed: {answer}")
        return answer.get(LISTED[kind], [])

    # What it made.
    def keep(self, kind, ident):
        with self.lock:
            self.made.append((kind, ident))
            if self.out:
                with open(self.out / "made.tsv", "a") as made:
                    made.write(f"{kind}\t{ident}\n")

    def forget(self, kind, ident):
        with self.lock:
            self.removed.add((kind, ident))

    def remove(self, kind, ident, patience=120):
        """Removes one thing; a machine is stopped first. True once it is gone."""
        until = time.monotonic() + patience
        if kind == "machine":
            self.vx("machine", "stop", ident, "--force", "--wait", timeout=patience, as_json=False)
        verb = {"port": "release"}.get(kind, "remove")
        while True:
            ok, said, _ = self.vx(kind, verb, ident, timeout=60, as_json=False)
            if ok or "no such" in said.lower() or "not found" in said.lower():
                self.forget(kind, ident)
                return True
            if time.monotonic() > until:
                self.say(f"not removed: the {kind} {ident}: {said[:300]}")
                return False
            time.sleep(3)

    def remove_made(self):
        """Removes everything it made and has not removed yet, by id: machines, then points, disks, networks."""
        order = {kind: n for n, kind in enumerate(KINDS)}
        pending = [(kind, ident) for kind, ident in self.made if (kind, ident) not in self.removed]
        pending.sort(key=lambda item: order.get(item[0], 99))
        for kind, ident in pending:
            if (kind, ident) in self.removed:
                continue
            if not self.remove(kind, ident):
                self.left_behind.append(ident)
        self.left_behind.extend(self.sweep_label(self.label))

    def sweep_label(self, label):
        """Removes every thing that carries LABEL (key=value, the label exactly): the ids it could not remove."""
        key, value = label.split("=", 1)
        left = []
        for kind in KINDS:
            try:
                things = self.listed(kind, "--label", label)
            except Failed as error:
                self.say(str(error))
                continue
            for thing in things:
                if (thing.get("labels") or {}).get(key) != value:
                    continue
                ident = thing.get("id")
                if not ident or (kind, ident) in self.removed:
                    continue
                self.say(f"found by {label}: the {kind} {ident} ({thing.get('name', '')}); it is removed")
                if not self.remove(kind, ident):
                    left.append(ident)
        return left

    # The result.
    def check(self, name, ok, detail=""):
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        self.say(f"check {name}: {'ok' if ok else 'FAILED'}{': ' + detail if detail else ''}")

    def figure(self, name, value, unit, better):
        if value is None:
            return
        self.figures[name] = {"value": round(value, 3) if isinstance(value, float) else value, "unit": unit,
                              "better": better}

    def finish(self, extra=None):
        result = {
            "status": "pass" if all(check["ok"] for check in self.checks) and not self.left_behind else "fail",
            "checks": self.checks,
            "figures": self.figures,
            "left_behind": sorted(set(self.left_behind)),
            "notes": " ".join(self.notes)[:1000],
        }
        if extra:
            result.update(extra)
        self.write("result.json", json.dumps(result, indent=2) + "\n")
        self.say(f"{self.name}: {result['status']} after {self.elapsed():.0f} s")
        return result


def cleanup_main(stage):
    """--cleanup: removes what RUN's label names, and says what it could not."""
    left = stage.sweep_label(stage.label)
    print(f"left behind: {' '.join(left)}" if left else "nothing of the run is left")
    return 0 if not left else 1


def percentile(values, share):
    """The nearest-rank percentile (share 0..1) of VALUES, or None."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, int(-(-share * len(ordered) // 1)))
    return ordered[min(rank, len(ordered)) - 1]


def median(values):
    return percentile(values, 0.5)


def worker_log(worker):
    """The path of WORKER's worker.log, from its systemd unit (never ps or pgrep)."""
    status, out, _ = ssh(worker, f"systemctl show -p ExecStart --value virtax-worker-{worker}.service", timeout=30)
    if status != 0:
        return None
    words = out.split()
    for n, word in enumerate(words):
        if word == "--config" and n + 1 < len(words):
            return os.path.dirname(words[n + 1]) + "/worker.log"
    return None


def log_size(worker, path):
    status, out, _ = ssh(worker, f"sudo -n stat -c %s {shlex.quote(path)}", timeout=30)
    return int(out.strip()) if status == 0 and out.strip().isdigit() else None


def log_lines(worker, path, since_byte, needle, most=8 << 20):
    """The lines holding NEEDLE that WORKER's log gained from byte SINCE_BYTE on, reading at most MOST bytes."""
    command = (f"sudo -n tail -c +{since_byte + 1} {shlex.quote(path)} | head -c {most} | "
               f"grep -a -F {shlex.quote(needle)} | sed -E 's/\\x1b\\[[0-9;]*m//g' | tail -n 200")
    status, out, _ = ssh(worker, command, timeout=60)
    return out.splitlines() if status in (0, 1) else []


def module_look(worker, what="held"):
    """What WORKER's host module holds, read-only through the build's virtax-module-look (found beside the program
    its systemd unit starts): WHAT is "held" ({abi, in_memory, put_away, room, layers, regions}) or "regions" (each
    region, and per machine its size, held and away). The parsed JSON, or None when it does not answer."""
    command = (f"exec=$(systemctl show -p ExecStart --value virtax-worker-{worker}.service); "
               "bin=$(dirname \"$(printf '%s' \"$exec\" | grep -o 'path=[^ ;]*' | head -1 | cut -d= -f2)\"); "
               f"sudo -n \"$bin/virtax-module-look\" {shlex.quote(what)}")
    status, out, _ = ssh(worker, command, timeout=30)
    try:
        return json.loads(out) if status == 0 else None
    except ValueError:
        return None


def away_by_machine(worker):
    """{machine id: bytes of it put away} on WORKER, as its host module says; None when it does not answer."""
    regions = module_look(worker, "regions")
    if regions is None:
        return None
    return {machine: (held or {}).get("away", 0) for machine, held in (regions.get("machines") or {}).items()}


SWITCH = "the move's switch, step by step"


def micro(name, line):
    """The microseconds field NAME of a worker's log LINE, in milliseconds, or None."""
    found = re.search(rf"\b{name}=(?:Some\()?(\d+)", line or "")
    return int(found.group(1)) / 1000 if found else None


def move_held(worker, path, since, machine):
    """How long MACHINE was held still in its last move's switch, as WORKER (the source) says it in its log PATH from
    byte SINCE on (read bounded): (held_ms, still_ms), None for what it does not say."""
    lines = log_lines(worker, path, since, machine) if path and since is not None else []
    switch = next((line for line in reversed(lines) if SWITCH in line), "")
    return micro("held_us", switch), micro("still_us", switch)


def main(stage_name, cleanup_reserve, body, cleanup=None):
    """Runs BODY(stage) as the stage NAME, or its cleanup; exits 0 when it ran to its end, 2 when it could not.
    CLEANUP(stage), when given, removes in --cleanup what a stopped run made outside the API (it returns the
    names it could not remove)."""
    stage = Stage(stage_name, cleanup_reserve)
    if stage.cleaning:
        status = cleanup_main(stage)
        if cleanup:
            left = cleanup(stage)
            if left:
                print(f"left behind: {' '.join(left)}")
                status = 1
        sys.exit(status)
    extra = None
    try:
        extra = body(stage)
    except Failed as error:
        stage.check("the stage ran", False, str(error))
        stage.notes.append(f"It could not go on: {error}.")
    except Exception as error:  # noqa: BLE001: whatever happened, what it made is removed
        stage.check("the stage ran", False, f"{type(error).__name__}: {error}")
        stage.notes.append(f"It stopped on an error of its own: {type(error).__name__}: {error}.")
    finally:
        if stage.made:
            stage.say(f"removing what it made: {len(stage.made) - len(stage.removed)} things")
            stage.remove_made()
    import hosts  # noqa: PLC0415: hosts imports this module

    hosts.after_stage(stage)
    stage.finish(extra)
    sys.exit(0)
