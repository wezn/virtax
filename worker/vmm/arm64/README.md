# Experimental ARM64 direct boot

For persistent disks, networking, snapshots and the dashboard, follow the
[Virtax Local ARM64 guide](../../local/README.md). The program here is the
original stand-alone boot experiment.

This workspace binary uses the Virtax MMIO bus and serial port with an ARM64
KVM boot implementation. It runs one vCPU, a GICv3, 512 MiB RAM and a
BusyBox initramfs. The console opens a guest root shell. Use trusted local
images only. There is no persistent disk, network, GPU, snapshot support,
worker API or cluster integration.

Tested on Ubuntu 24.04 ARM64 with the NVIDIA 6.17 kernel. Requires KVM access,
a gzip-compressed ARM64 Linux Image with built-in 8250 OF console support,
busybox-static, cpio, device-tree-compiler and the workspace Rust toolchain.
From the repo root, in Bash:

```bash
cargo build --locked -p virtax-vmm-arm64
repo=$PWD
cd "$(mktemp -d)"
sudo gzip -dc "/boot/vmlinuz-$(uname -r)" > Image
"$repo/worker/vmm/arm64/prepare"
( saved=$(stty -g); trap 'stty "$saved"' EXIT
  stty raw -echo
  "$repo/target/debug/virtax-vmm-arm64" Image board.dtb initramfs.cpio )
```

If only the kvm group can open /dev/kvm, prefix the binary invocation with
`sudo setpriv --reuid="$(id -u)" --regid=kvm --clear-groups --no-new-privs`.
The VMM does not require root.

Wait for READY and run `uname -m; hostname; nproc`. Expect aarch64,
virtax-arm64 and 1. Run `poweroff -f` to exit. Guest files vanish at shutdown.
Re-run prepare after changing init or the board description, since the DTB
contains the exact end address of the generated initramfs.
