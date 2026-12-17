---
name: vm
description: "Use Virtax on this T3 Code host to run, test, preview, snapshot or hibernate a Git worktree or named task in its own microVM. Use for $vm, /vm, and requests for a Virtax development sandbox."
---

# Virtax worktree VMs

Use `t3-vm` in the selected checkout. If PATH is missing it, run `scripts/t3-vm` from this skill. Keep edits and Git operations on the host. Only the commands passed to the guest run inside the VM. For a bare `$vm` request, show status and the available actions.

## Pick the scope

- Use the current worktree by default. A linked worktree gets its own VM, even at the same commit. Changing branches or moving between subdirectories reuses the current VM. In a multi-root T3 project pass `-C /path/to/checkout` explicitly.
- For a second independent task in the same checkout, add `--task NAME` before the action on every call. Choose a short, stable lowercase name. Keep the same task when continuing it. Tasks have separate guest state but read the same host files. Use separate worktrees for concurrent edits.
- For a scratch directory outside Git use both `-C DIR` and `--task NAME`. The VM starts without a source tree. Pipe selected input with `run --input` as needed.
- `t3-vm status` shows this scope. `t3-vm list` shows all managed VMs and snapshots. Status and list never start a VM. If the local cluster is offline, `vx-cluster start` starts it and resumes guests saved by cluster shutdown.

## Run the requested action

```sh
t3-vm create
t3-vm run -- python -m unittest
t3-vm --task search run -- node --test
t3-vm sync
t3-vm preview 3000
t3-vm snapshot before-fix
t3-vm restore before-fix --as compare
t3-vm --task compare run --no-sync -- ls -l
t3-vm sleep
t3-vm wake
```

- `create`, `run`, `shell` and `sync` create or wake the scoped VM. Use `run -- PROGRAM ARG...` for agent commands, `run -- sh -ec '...'` for guest pipelines, and `shell` for interactive terminals. Run from `/workspace`. Report failures and preserve the guest exit code. Avoid running the requested workload on the host as a fallback.
- By default these actions copy the working tree one way into `/workspace`. They include tracked edits and non-ignored untracked files, prune previously synced deletions and keep guest-only build outputs. A sync can overwrite guest edits to source files. Use `--no-sync` on create, run or shell to keep the guest tree unchanged. Snapshot and wake never sync.
- Check `sync --dry-run` for sensitive or large trees. Git metadata, submodule contents, common credential filenames, external symlinks, `node_modules` and `.venv` are skipped. This is a filename filter. Exclude any other private paths with `.t3-vmignore` at the worktree root, one root-relative glob per line (e.g. `config/private/*`). Keep host tokens and cluster credentials out of the guest.
- Fresh VMs have two vCPUs, 2 GiB RAM and no network adapter. The prepared disk includes Python, pytest, Node, npm, Cargo, Rust, Git and a C/C++ compiler. If the template is missing, `t3-vm prepare` fetches packages through Docker on the host and prepares it once. Use `create --cpus 4 --memory 4G` for a larger new VM.
- For offline dependencies, pipe a trusted archive into `run --no-sync --input -- tar -xf -` after creating the VM. Alternatively, check `vx-cluster cluster pool` before importing a new image. The first worker needs room to unpack it. Use `vx-cluster import NAME IMAGE`, then `t3-vm --task NAME create --image NAME`. Sync needs Python 3.12+ and a writable workspace.
- For a preview, run the app in its VM and keep it running. In another terminal run `preview PORT` with the same scope. It listens on a free host loopback port until Ctrl-C. Give the user the printed address as an HTTP URL after checking it. Use `--local PORT` for a particular host port.
- Snapshots save RAM and disks. Restore into an unused task with `--as`, or omit it when the original VM is gone. Inspect the restored files with `--no-sync` first. Sleep hibernates only this VM. Closing a T3 thread leaves the VM intact. If a save would exceed a worker's available space, report it and preserve existing data.
- Only remove a VM and its boot disk with `destroy --yes` when the user requests disposal or the VM was created for an explicitly disposable test. Snapshots survive. Use `forget NAME --yes` for requested snapshot deletion. If the checkout was already removed, identify its full tree key and task in `list` and verify `t3-vm --tree KEY --task NAME status` before cleanup.
