"""Executed by python3 -I in the guest, with a compressed source tree on stdin."""

import filecmp
import gzip
import json
import os
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path("/workspace")
STATE = Path("/var/lib/t3-vm")
MANIFEST = STATE / "files.json"


def destination(name):
    parts = name.split("/")
    if any(p in ("", ".", "..") for p in parts):
        sys.exit(f"Unexpected workspace path {name!r}")
    path = ROOT / name
    if any(p.is_symlink() for p in path.parents):
        sys.exit(f"Refusing to sync through a guest symlink at {name!r}")
    return path


def same(src, dst):
    if src.is_symlink():
        return dst.is_symlink() and os.readlink(src) == os.readlink(dst)
    return (
        not dst.is_symlink()
        and dst.is_file()
        and src.stat().st_mode == dst.stat().st_mode
        and filecmp.cmp(src, dst, shallow=False)
    )


def unpack(stage):
    names = set()
    with gzip.GzipFile(fileobj=sys.stdin.buffer) as compressed:
        with tarfile.open(fileobj=compressed, mode="r|") as archive:
            for entry in archive:
                if not (entry.isfile() or entry.issym()):
                    sys.exit(f"Unexpected file type for {entry.name!r}")
                archive.extract(entry, stage, filter="data")
                names.add(entry.name)
        compressed.read()  # verify the gzip trailer before updating the workspace
    if len(names) != int(sys.argv[1]):
        sys.exit("Incomplete source transfer")
    return names


def apply(stage, names):
    # Only prune names copied by an earlier sync. Keep guest-only files,
    # dependency directories and build outputs. Keep unchanged mtimes for watchers.
    previous = set(json.loads(MANIFEST.read_text())) if MANIFEST.exists() else set()
    for name in sorted(previous - names, reverse=True):
        path = destination(name)
        if path.is_symlink() or path.is_file():
            path.unlink()
        for parent in path.parents:
            if parent == ROOT:
                break
            try:
                parent.rmdir()
            except OSError:
                break
    for name in sorted(names):
        src, dst = stage / name, destination(name)
        if same(src, dst):
            continue
        if not dst.is_symlink() and dst.is_dir():
            dst.rmdir()  # never recursively delete guest-only files
        dst.parent.mkdir(parents=True, exist_ok=True)
        src.replace(dst)
    with tempfile.NamedTemporaryFile(mode="w", dir=STATE, delete=False) as file:
        json.dump(sorted(names), file)
    Path(file.name).replace(MANIFEST)


if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].isdecimal():
        sys.exit("Internal guest helper. Run t3-vm sync from the host.")
    ROOT.mkdir(exist_ok=True)
    STATE.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=STATE) as directory:
        stage = Path(directory)
        apply(stage, unpack(stage))
