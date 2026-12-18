# Virtax Local on x86-64 and ARM64

Virtax Local runs on x86-64 or ARM64 Linux with KVM and 4 KiB pages. It boots native guests with virtio PCI, ext4 volumes, private Ethernet networks and the Virtax guest agent. ARM64 hosts also need in-kernel GICv3 and ITS. The local console, JSON API, Rust client and `vx` share the same catalog. The cluster path is separate. Use trusted guests on a development host.

## Start and connect

The installed files live under `~/infrastructure/virtax`. The worker runs as your user and listens on `127.0.0.1:7412`. The installer leaves automatic startup disabled. After a host reboot, start the worker and then start the machines you want with `vx-local machine start NAME`.

```sh
systemctl --user start virtax-local
vx-local open
vx-local status
```

`vx-local open` opens the private launcher in the host's desktop browser. If you connect over SSH, forward loopback on your workstation with `ssh -N -L 7412:127.0.0.1:7412 user@host`. Run `vx-local link` on the host and open its private link on the workstation. Treat the entire link as a credential. The console moves the token from the fragment to session storage and removes the fragment. Disconnect clears the tab's token. Keep the same local port for the link or open the forwarded address and enter the token manually.

The CLI also works by absolute path at `~/infrastructure/virtax/bin/vx-local`. It sets `VIRTAX_LOCAL_SOCKET` only for its `vx` process. Existing cluster settings are left alone. The native socket at `~/infrastructure/virtax/control.sock` is private to this account. The fork's Rust SDK accepts its absolute path in `virtax::Client::local(path).await`.

## Use a machine

Choose **New machine** in the console. The default Alpine configuration runs a small shell loop for interactive work. Select the image's own startup command to run a service such as nginx. An image which exits immediately also stops its machine. Select a data disk to mount it at `/data`. Boot and data disks both survive a normal shutdown. A disk belongs to at most one machine. Removing a stopped machine keeps its disks unless you request disk deletion.

The CLI below creates a separate example. Use unused resource names. Local IDs are lowercase names of 1–32 letters, digits or hyphens starting with a letter and ending with a letter or digit.

```sh
vx-local network create --name examples
vx-local disk from-image docker.io/library/alpine:3.22 --name example-boot
vx-local disk create 1G --name example-data
vx-local machine create example-boot --name example --memory 512M --cpus 2 \
  --net eth0=examples --block data=example-data:/data \
  --command /bin/sh --command -c -- 'trap "exit 0" TERM INT; while :; do sleep 86400 & wait "$!"; done'
vx-local shell example
vx-local exec example -- uname -m
vx-local machine fs write example /data/note --input ./note
vx-local machine fs read example /data/note
vx-local machine logs example
vx-local machine pause example
vx-local machine resume example
vx-local machine capture example --name checkpoint
vx-local clone checkpoint example-copy
vx-local machine stop example-copy
vx-local machine start example-copy
```

`machine fs` also supports list, stat, mkdir, realpath, rename and remove. `machine console` connects to serial output. Use `shell` for a login shell inside the OCI root. The console's Shell tab requires `/bin/sh`. Images can specify their own user and working directory. `vx-local --help` lists the supported local commands. The underlying native client also documents cluster-only operations.

Each network has a separate Linux network namespace and 16 machine slots. Addressing is automatic. Machines on the same network can communicate. New networks are isolated by default. The host pulls public OCI images for the host architecture, so private guests can boot without internet access.

New machines default to the isolated `lab` network. If you remove it or recreate it with internet or CUDA access, choose a network explicitly. Clones inherit their snapshot's network while it still exists. If that network was removed, choose a replacement in the console or pass `--network NAME` to `vx-local clone`, even if the replacement has the same name. A clone with a data disk needs a name of at most 27 characters to leave room for the `-data` disk suffix.

Use a guest tunnel for applications.

```sh
vx-local disk from-image docker.io/library/nginx:alpine --name web-root
vx-local machine create web-root --name web
vx-local machine tunnel web 80 --listen 127.0.0.1:8080
```

While the tunnel is running, open `http://127.0.0.1:8080` on the host. Interrupt the tunnel to close it.

## Optional outbound internet

On Ubuntu 24.04, run `worker/local/prepare-egress` from the checkout after installing the worker. The script extracts `slirp4netns` and `libslirp0` from the configured Ubuntu repositories into the worker home. It needs the `nft` executable. It does not install system packages. The dashboard detects the helper automatically.

Choose **New network** and check **Allow outbound internet access**. Select that network when creating a machine or cloning a snapshot. The same operation is available from the CLI.

```sh
vx-local network create --name downloads --internet
vx-local clone checkpoint online-copy --network downloads
vx-local exec online-copy -- apk update
```

Guests on this network can use DNS and outbound IPv4 TCP and UDP. There is no public listener. A user-space slirp process on the host forwards traffic through a TAP in the private namespace. Filters in that namespace deny common private, link-local, loopback and reserved destinations except for the DNS proxy. The host's routes and firewall stay unchanged. This does not prevent access to public IP addresses associated with the host or its organization. Treat internet access as a capability of **every guest on that network**. Use a separate private network for machines that should stay offline. Outbound ICMP and IPv6 are outside this mode.

## Snapshots and storage

Capture pauses the VM while it saves the vCPU, device and interrupt state, RAM, and copies of the ext4 disks. A running source resumes after capture. A paused source stays paused. Clones get private disks, fresh network settings, a refreshed wall clock and new kernel entropy. They also inherit in-memory data, process state, credentials, filesystem UUIDs and any cached application identities. Applications may need a new identity. Live client connections, external resources and GPU work are outside the snapshot. Quiesce applications before capture when external consistency matters.

Use the same host, kernel and compatible VMM build for restore. The worker checks the recorded host kernel. Reflinks are requested where available. Other filesystems copy allocated data. Keep enough free space for RAM and disks. The CLI's `disk list` shows snapshot copies as frozen disks named `point.NAME.boot` and `point.NAME.data`. A native restore can use `disk copy point.NAME.boot --name new-boot` followed by `machine create new-boot --name new-vm --point NAME`. A booted copy cannot be used to restore old memory. `vx-local clone` takes care of copying both disks.

`machines/`, `disks/`, `points/`, `images/` and `networks/` are under the worker home. Do not mount live volumes or edit this catalog while the worker is active. Machine logs are in `machines/NAME/vmm.log`. For the service use `journalctl --user -u virtax-local`. Stop guests before upgrades. Stopping the service asks running guests to shut down and releases the private networks. It does not automatically resume machines at the next start. The initial standalone ARM experiment is independent of the worker.

## Optional host CUDA

Choose **Allow CUDA matrix multiplication** in the network dialog or run `vx-local network create --name compute --gpu`. A CUDA network allows **every guest on it** to call a fixed matrix multiplication operation on the host. Only enable it for trusted guests. The GPU remains available to the host. There is no device passthrough, vGPU, guest driver, model server or arbitrary kernel execution. Run `vx-local gpu NAME` on the host or use the following request inside Alpine.

```sh
wget -qO- --post-data='{"a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}' \
  "http://$VIRTAX_GATEWAY:7413/v1/matmul"
```

The service uses cuBLAS SGEMM for row-major matrices. Each dimension must be between 1 and 256. The JSON request limit is 256 KiB. The health endpoint is `GET /health` on the same gateway port. Network creation without CUDA is the default.

## Local API

Use an `Authorization` header with a Bearer token read from the private `token` file. Requests and responses are JSON. The default guest command timeout is 20 seconds. Command output is bounded to 2 MiB. The following routes are relative to `/api/v1`.

| Method and path | Operation |
| --- | --- |
| `GET /inventory` | Host, machine, network, disk and snapshot inventory |
| `POST /networks` | `{"name":"team","gpu":false,"internet":false}` |
| `POST /disks` | `{"name":"work","size_mib":512}` with optional `image` |
| `POST /machines` | `{"name":"test","image":"docker.io/library/alpine:3.22","network":"team","data":"work","command":["/bin/sleep","3600"]}` |
| `POST /machines/ID/exec` | `{"command":["uname","-m"],"timeout":10}` |
| `GET /machines/ID/logs` | Last 100 lines of the main process |
| `POST /machines/ID/ACTION` | `start`, `pause`, `resume`, `stop` or `force-stop` |
| `POST /machines/ID/capture` | `{"name":"snap"}` |
| `POST /points/ID/clone` | `{"name":"fork","network":"team"}` |
| `DELETE /KIND/ID` | Delete an unused disk, network, snapshot or stopped machine |

For a machine, supply one of `image` or `disk`. Optional fields include `cpus` (1–8), `memory_mib` (256–16384), `disk_mib` (64–65536), `data`, `network`, `command` and `start`. When creating a machine or clone from a network selection in an inventory, pass the network's `serial` as `network_serial` alongside its name. The worker checks the selection again before allocating disks. Older networks have an empty serial, which is a valid value.

Local mode supports fixed shapes and public OCI images. The native cluster scheduler, live migration, DKMS storage pool, public ingress, cluster identity and secrets are outside local mode.

## Build from the fork

Tested on Ubuntu 24.04 ARM64 with an NVIDIA GB10 and kernel `6.17.0-1031-nvidia`. From the checkout, use the pinned Rust toolchains in `rust-toolchain.toml` and `worker/ebpf/rust-toolchain.toml`, Go 1.22, `bpf-linker`, a C/C++ toolchain, Node and npm or Bun. The worker still builds its normal network dependencies. Local mode does not install the cluster eBPF programs. This host used `bpf-linker` 0.13.0. Runtime tooling includes Python 3, `busybox-static`, `iproute2`, `util-linux`, `kmod`, `cpio`, `gzip`, `zstd`, `xz-utils`, `e2fsprogs`, the running kernel and its matching vsock modules. The optional CUDA bridge builds if the cuBLAS headers are in `/usr/local/cuda`.

```sh
# Optional Ubuntu helper for Go, bpf-linker and erofs-utils
worker/local/prepare-tools
worker/local/build
worker/local/install --prebuilt
# Optional helper for networks with outbound access
worker/local/prepare-egress
systemctl --user start virtax-local
```

`prepare-tools` downloads Ubuntu packages and a SHA-256-verified native `bpf-linker` release into `target/arm64-tools` or `target/x86_64-tools`. The build uses these tools if present. For direct Cargo commands in this checkout, run `tools="$PWD/target/$(release/linux-arch)-tools/usr"` and `export PATH="$tools/bin:$tools/lib/go-1.22/bin:$PATH"`. The setup helpers use `apt-get download`, `dpkg-deb`, `curl`, `tar` and `zstd`.

Run as an ordinary account with existing noninteractive sudo access. The installer reads the installed kernel. The worker uses `sudo -n unshare --net` to create the private taps and routes, then drops to the invoking UID and the `kvm` group before starting the keeper and VMMs. There is no sudoers edit, host DKMS install, host bridge, VFIO rebinding or automatic service enablement. The installer uses Ubuntu’s x86-64 `bzImage` or ARM64 `Image` and the matching guest modules. Points are tied to the original kernel and processor architecture. Rerun the installer while the unit is stopped to refresh guest assets after a host kernel change.

## Verify and update

`worker/local/smoke` runs the installed worker and guest in a temporary catalog on a separate loopback port. It downloads Alpine and checks disk persistence, file transfers, access control, live and paused captures, isolated network clones, CPU timers and guest time. The worker running on port 7412 can stay up during this test.

Add `--writes` to capture a machine while it repeatedly writes a file to the data disk and its SHA-256 digest to the boot disk. The test checks that the restored process keeps writing, then pauses the writer in the clone and checks the digest. Use `--cpus 1` through `--cpus 8` to check another CPU count. Optional switches exercise outbound HTTPS and the GPU. To check the dashboard, install Playwright and Chromium in your test environment and add `--console`. Set `VIRTAX_TEST_CHROMIUM` to a Chromium executable to use a specific local browser.

```sh
worker/local/smoke --cycles 4
worker/local/smoke --writes --cpus 4 --cycles 6
worker/local/smoke --gpu --internet --cycles 10
```

To update, build first. Stop the machines in the console, stop `virtax-local` with `systemctl --user stop virtax-local`, run `worker/local/install --prebuilt`, then start the service and your machines. The installer keeps the catalog, existing volumes, snapshots, access token and optional slirp helper.

Production isolation and compatibility across machines or kernel updates have not been validated. Back up important data separately.
