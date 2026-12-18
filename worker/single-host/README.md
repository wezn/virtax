# Run Virtax on one Linux host

This installation runs the Virtax control plane, web console, ingress, DNS,
TLS, storage and two KVM workers. You can move a running VM between the
workers, capture a point, clone it, resize it or hibernate it. Both workers
share the same physical machine, memory and disk. Use this setup for private
development and evaluation. For separate servers, see [Install on dedicated
nodes](#install-on-dedicated-nodes).

## Use an existing installation

Run these commands as the user who owns the installation. `vx-cluster` wraps
the packaged `vx` and keeps these credentials separate from your other clusters.

```sh
vx-cluster status
vx-cluster cluster totals
vx-cluster open
vx-cluster machine list
vx-cluster disk list
vx-cluster point list
vx-cluster vx --help
```

`open` opens [the console](http://127.0.0.1:7480) and prints a one-time
sign-in code. `vx-cluster code` issues a new one without opening a browser.
Only the latest code works. It expires in two minutes. Keep it private.

To use the console from a laptop, forward both loopback ports in an SSH
session. Replace `user@host` with the installation owner's SSH destination.

```sh
ssh -L 7480:127.0.0.1:7480 -L 7481:127.0.0.1:7481 user@host
vx-cluster code
```

Visit `http://127.0.0.1:7480` on the laptop while that session stays open.
Use the numeric address for the sign-in callback.

If a machine named `alpine` already exists, try these commands. You can
also use a machine ID. `shell` needs a guest with `/bin/sh`.

```sh
vx-cluster exec alpine -- uname -mr
vx-cluster shell alpine
```

## CPU and memory on one host

The launcher gives each worker half the host's reported CPU count and
memory budget. Worker 1 gets the extra CPU when the count is odd.
`vx-cluster node get worker-1` shows one worker's share and
`vx-cluster cluster totals` counts the host once. Dedicated workers
still report their full host sizes.

Virtax uses these shares for placement. A VM must fit on one worker,
including when moving or waking it. Before upgrading, check large VMs
against half the host's CPU count and half its available memory. Both
workers still use the same physical resources. The reports are samples,
so they do not guarantee free memory during simultaneous starts.

On a 20-core DGX Spark, the two workers report 10 CPUs each. The VMM
separately limits guest CPU threads to cores matching KVM's CPU model.
Both workers can use the same ten compatible cores. Other host threads
can use all 20.

## Use a VM per T3 Code worktree

The optional [vm skill](skills/vm/SKILL.md) gives each Git worktree its own
Virtax machine. T3 Code and Git stay on the host. The guest runs commands
against a one-way copy of your working files. A named task gives the same
checkout a second VM with independent runtime state.

For a first installation, run the following from the fork's root with
`vx-cluster` running. The preparation step uses Docker on the host to fetch
signed packages for the bundled Alpine release. It saves a reusable boot
disk and removes the temporary machine. Each subsequent VM starts from a
writable copy of the disk with no network adapter.

```sh
mkdir -p ~/.agents/skills ~/.local/bin
cp -aT --no-clobber worker/single-host/skills/vm ~/.agents/skills/vm
ln -sT ~/.agents/skills/vm/scripts/t3-vm ~/.local/bin/t3-vm
t3-vm prepare
```

For Claude Code, link the same directory into `~/.claude/skills/vm`. In T3
Code choose **Restart agent session** in the command palette, then type
`$vm run the tests for this worktree`. You can also use the terminal directly.

```sh
t3-vm sync --dry-run
t3-vm run -- python -m pytest
t3-vm --task experiment run -- node --test
t3-vm snapshot baseline
t3-vm restore baseline --as compare
t3-vm --task compare run --no-sync -- ls -l
t3-vm list
t3-vm sleep
```

Use `-C DIR` before the action to select a worktree from a multi-folder project.
Closing a thread leaves its VM in place. Use `sleep` to release a worker
or `destroy --yes` to remove the selected VM and boot disk. Snapshots remain
until you run `forget NAME --yes`. The skill accounts for each worker's
reserved space when placing new VMs. Inspect `vx-cluster cluster pool` before
saving many memory snapshots. Run `worker/single-host/test-vm-skill` for
an end-to-end check with temporary worktrees, VMs and loopback ports.

## Create your first machine

A new installation starts with no machines. The private registry includes
an Alpine image for the host architecture. Run this example once, choosing
unused names. It prints the disk and machine IDs for later operations.

```sh
id_from_json() {
    python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])'
}
disk=$(vx-cluster --json disk from-image 10.79.0.10:5443/local/alpine:latest \
    --name alpine-root | id_from_json)
vx-cluster disk wait "$disk"
machine=$(vx-cluster --json machine create "$disk" --name alpine \
    --cpus 2 --memory 1G --most-cpus 4 --most-memory 2G --on worker-1 | id_from_json)
vx-cluster machine wait "$machine" running
printf 'Disk %s, machine %s\n' "$disk" "$machine"
vx-cluster exec alpine -- uname -m
```

The underlying `vx` operations use the resource IDs shown by `list`.
For example, move the new VM and compare the guest boot ID before and after.

```sh
vx-cluster exec alpine -- cat /proc/sys/kernel/random/boot_id
vx-cluster machine move "$machine" --to worker-2 --wait
vx-cluster exec alpine -- cat /proc/sys/kernel/random/boot_id
vx-cluster machine resize "$machine" --cpus 3 --memory 2G
vx-cluster machine hibernate "$machine" --wait
vx-cluster machine wake "$machine" --wait
```

For another image, `vx-cluster import web my-app:latest` reads a Linux
image from the local Docker daemon and prints its private registry reference.
Use that reference with `disk from-image`. The image must match the host
architecture. The default private network has no Internet route. Import
images and dependencies from the host before you need them in a guest.

## Access and persistence

- Only the API on port 7400, the console on 7480 and sign-in on 7481 are
  forwarded to host IPv4 loopback. Use `vx-cluster run PROGRAM [ARGS]` for
  an SDK client. It passes the API key to that process. Use trusted clients.
- `vx-cluster inside PROGRAM [ARGS]` runs a command as the installation
  owner on the private network. For example, `vx-cluster inside curl -fsS
  https://console.virtax.test/` checks the private DNS, ingress and TLS path.
  The control and registry use `10.79.0.10`, the workers `.11` and `.12`,
  ingress `.13`, forwarded ports `.20` and hostnames `.21`.
- `vx-cluster stop` hibernates running and paused machines before stopping.
  `vx-cluster start` brings those machines back to their previous phase.
  Explicitly stopped or hibernated machines stay that way. Stop before a
  host shutdown. Start manually after a reboot. Check `vx-cluster status`
  after an interruption.
- The default directory is `~/infrastructure/virtax-cluster`. Keep it
  private. The `client` directory holds credentials and imported images.
  Root owns `state`, including service logs, the control database, keys,
  worker memory and a sparse shared storage pool starting at 64 GiB. Monitor free
  space on the underlying filesystem. Disk, memory and point data can all
  consume space. A point in the same pool is vulnerable to the same disk
  failure. Stop the cluster before backing up the whole directory, preserving
  ownership, permissions and sparse files.
- For startup or shutdown issues, inspect `state/cluster.log` with sudo and
  the corresponding service log in `state`. Logs can include private data.
  A failed hibernation leaves the cluster running. Check each machine's
  phase before retrying. Avoid killing individual processes.

## Grow the shared storage pool

Inspect the current size and the workers' allocations with `vx-cluster cluster pool`.
To grow a 64 GiB pool to 128 GiB, run `vx-cluster grow-pool 128`. Supply
the new total in GiB, in multiples of 64. Growth is permanent. Never
shrink or replace the pool file.

The file stays sparse and uses host disk space as data is written. Running
workers check the size once a minute. Verify the new total with
`vx-cluster cluster pool`. The original two 32 GiB allocations stay in
place. Additional space is shared until Virtax assigns it to a worker.

## Build and install

Use a trusted Ubuntu 24.04 build host of the intended architecture. The
build needs the repository toolchain. `./setup` installs dependencies and
changes system packages. Run it on a dedicated builder. Run `./check` for
the test suite. Some tests need sudo, KVM and Linux namespaces.

For an initial x86-64 or ARM64 preview from the `arm64-boot` branch, run from
the repository root with a clean checkout and the toolchain on your PATH.

```sh
version=$(release/preview version arm64-boot "$(date -u +%Y%m%dT%H%M)" "$(git rev-parse --short=12 HEAD)")
VIRTAX_RELEASE_BEFORE=none release/build "$version"
(cd "dist/$version" && sha256sum --check --strict --quiet SHA256SUMS)
```

`none` is for the first independent release series. When maintaining a
release channel, compare the guest against the preceding release of that
architecture. The release build checks the module evidence in
`release/module-passed`. After changing module sources, run
`worker/kernel/try/gate KERNEL-RELEASE` for the target Ubuntu kernel on
the appropriate builder. The gate runs the suite with test hooks and
again with the module as packaged.

The evaluation host needs Linux with 4 KiB pages, KVM, `/dev/net/tun`,
network and mount namespaces, BPF, Python 3.11+, OpenSSL, iproute2,
util-linux, curl and a working noninteractive sudo session. ARM64 also
needs KVM GICv3 and ITS support. Reserve the three loopback ports above.
Install only a trusted build and checkout. The launcher uses sudo for
namespace setup, node processes and shutdown. It creates a transient
systemd scope on a systemd host. It leaves the host kernel modules,
boot configuration, network routes and firewall rules in place.

```sh
worker/single-host/install "dist/$version"
export PATH="$HOME/.local/bin:$PATH"
vx-cluster start
vx-cluster status
```

Installation fetches and verifies a pinned Alpine root filesystem. A custom
destination as the second argument to `install` leaves `~/.local/bin` alone.
Use `DESTINATION/bin/vx-cluster` in that case. The launcher uses the worker's
file-backed memory option, so the host can retain Secure Boot without loading
the Virtax DKMS module. Storage and memory have different performance and
space requirements from a dedicated deployment.

## Upgrade and verify

After building the next compatible version, use the matching checkout.

```sh
worker/single-host/upgrade "dist/$version"
vx-cluster status
```

Pass the original destination as the second argument for a custom install.
The upgrade stages and checks the bundle before any interruption. A running
cluster hibernates its guests and restarts. A stopped cluster stays stopped.
The old executable files remain under `previous-*/release`. The upgrade
preserves data, client identity and guest libraries used by old machines.
Take a separate backup before changing releases. The previous executables
alone cannot undo a storage or database change.

The following checks run against a running evaluation cluster. The console
test uses a new sign-in code. The lifecycle test creates temporary resources,
checks independent clones and live migration and removes what it created.
The helper test briefly restarts sign-in, registry and loopback forwarding.
Each script accepts an optional absolute path to `vx-cluster`.

```sh
worker/single-host/test-console
worker/single-host/test-lifecycle
worker/single-host/test-helpers
```

## Install on dedicated nodes

The native release also contains the upstream SSH installer, server and guest
archives and host DKMS package. Serve the verified release directory from
a trusted endpoint at `BASE/releases/VERSION/`. Use its parent `BASE` for
`[release].url` and pin `[release].version` in the generated file. Use
separate release roots for each Linux architecture. Preserve the private
`.virtax-state` directory next to the configuration.

```sh
installer="$PWD/dist/$version/virtax-install-linux-$(release/linux-arch)"
"$installer" init
# Fill in cluster.toml with the release, hosts, storage and network settings.
"$installer" up cluster.toml --dry-run
"$installer" up cluster.toml
```

Use matching Ubuntu 24.04 nodes with systemd, working noninteractive SSH
and sudo. Workers need KVM, Linux 6.17 or newer, 4 KiB pages, matching
kernel headers and a trusted DKMS module. Follow the host's module signing
policy when Secure Boot is enabled. The installer supports a file pool on
a single worker and requires NVMe-oF for multiple workers. The private
launcher above shares one file between isolated workers on one host.
Live migration and saved memory require compatible CPUs and the same
guest architecture. Use native images when moving workloads across
architectures.
