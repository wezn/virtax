![Virtax](.github/assets/virtax-logo-light.png#gh-light-mode-only)
![Virtax](.github/assets/virtax-logo-dark.png#gh-dark-mode-only)

> **x86-64 and ARM64** · [Build a native Linux release and run a private cluster](worker/single-host/README.md) with the Virtax console, API, CLI, two KVM workers, storage and ingress. The same release includes the SSH installer and host module for dedicated Linux nodes. [Virtax Local](worker/local/README.md) is the smaller standalone option with its own dashboard and separate machine state.

<p align="center">
  Virtax is a source-available, fully integrated, and performance focused virtualization platform, built to be built on.<br>
  Fast microVMs, orchestration across nodes, storage and network management, all under a unified, easy to use API.
</p>

<p align="center">
  <b>Free for individuals, homelabs, non-profits and companies under 25 people and $10M revenue.</b><br>
  Build your product on it. Once it makes you significant money, you buy a license.
</p>

<p align="center">
  <a href="#install"><b>Install</b></a> ·
  <a href="#an-example">Example</a> ·
  <a href="https://docs.virtax.dev">Docs</a> ·
  <a href="#more-examples">SDK examples</a> ·
  <a href="#license">License</a> ·
  <a href="https://discord.gg/ka46ermEUB">Discord</a>
</p>

<br>

## Why

Virtualization workloads are changing. It is no longer about running a few dozen virtual machines with no idea what runs inside them. It is about running the same kind of machine at huge scale: hundreds of thousands of CI jobs, AI sandboxes or game servers. You control what runs inside, and you want to own the compute layer too, usually for a multi-tenant product.

Modern microVM hypervisors such as [Firecracker](https://github.com/firecracker-microvm/firecracker) fit these workloads well. What they lack is the infrastructure around them that traditional virtualization platforms such as [ESXi](https://www.vmware.com/products/cloud-infrastructure/vsphere) provide: orchestration, integrated storage and networking, live migration and backups.

That is why we built Virtax: a general-purpose virtualization platform for microVM workloads. It brings copy-on-write primitives for storage and memory, a clean network abstraction, and orchestration across bare-metal machines.

## What is Virtax?

Virtax is a virtualization platform, purpose-built for running thousands of machines at the same time, all started from a template: sandboxes, AI agents, CI jobs, or whatever you build on top. A template is a snapshot of a running machine, so every new machine starts already booted and set up. Compute, storage and network are one system behind one API. Virtax runs workloads in copy-on-write virtual machines, from microVMs that start straight from an OCI image to full virtual machines with [UEFI boot](https://github.com/cloud-hypervisor/edk2). It combines the speed and efficiency of microVMs with built-in orchestration: live migration, placement and detached storage.

## Overview

The main components of Virtax are a virtual machine monitor (VMM), written in Rust on the Linux Kernel Virtual Machine (KVM), and the platform around it: a control plane that places machines across your servers, storage for disks and memory on shared block storage, a network, and ingress. Virtax has a [zero-compromise](#zero-compromise) design. It does not trade performance for live migration, for placement on any server, or for storage that is detached from compute. Memory and disks are copy-on-write by default (memory through a kernel module of our own), and a machine's state lives in the shared storage, so no machine is tied to the server it runs on. This is what makes a clone of a running machine usable in a fraction of a second, lets a machine hibernate and wake on another server, and lets it move while it runs. Virtax is made to be built on. Everything is one API and four things you make with it: machines, disks, networks and points (snapshots of a running machine). The product, the tenant model and the billing on top are yours.

Virtax is built by [Boxd](https://boxd.sh), from the technology that runs its sandboxes. Its source is public; see [License](#license).

## Zero compromise

Workloads now range from a few long-lived servers to thousands of short-lived machines that start in bursts and run in parallel. **Zero compromise means everything a modern workload needs, in one system**: the virtualization of a modern hypervisor and the orchestration of a full platform.

- **Full virtualization platforms ([ESXi](https://www.vmware.com/products/cloud-infrastructure/vsphere), [Proxmox](https://www.proxmox.com/en/products/proxmox-virtual-environment/overview), [OpenStack](https://www.openstack.org/)).** ESXi became the standard because it is a whole platform: install it on a server and you get virtual machines through an API, with storage and network included. But these platforms were built for a company's long-lived servers. A new VM takes seconds, and a running VM cannot be forked with its memory onto another server.
- **Modern hypervisors ([Firecracker](https://github.com/firecracker-microvm/firecracker), [Cloud Hypervisor](https://github.com/cloud-hypervisor/cloud-hypervisor)).** They made the VM itself fast: it starts in a fraction of a second and can be snapshotted with its memory. But each is one process that runs one VM on one host. Placement, shared storage, the network between hosts and everything else a cluster needs is yours to build.
- **Virtax.** Both in one system: our own modern hypervisor, inside a full platform. Memory and disks are copy-on-write, a machine live-migrates and can be placed on any server, storage is detached from compute, and none of that is paid for in performance. It is optimized for overprovisioning.

## Performance

Measured on build `e446862e` in December 2026, on two workers with AMD EPYC processors, by the test suite in `worker/try/nightly`: a machine made from an OCI image runs its first command 0.69 s after the call, and one started from a point 0.09 s after. Hibernating takes 0.16 s and waking 0.09 s. A live move holds the machine still for 31 ms at the median and 55 ms at p99, over 390 moves under load. An fsync from inside a machine returns in 0.08 ms. [Performance](https://docs.virtax.dev/internals/performance) says how each figure is measured, on what, and what it means.

## The four primitives

Everything on Virtax is made from four components, we like to call the virtax primitives. Understand them and you understand the whole system.

![The four primitives of Virtax: machine, disk, network and point](.github/assets/primitives-light.png#gh-light-mode-only)
![The four primitives of Virtax: machine, disk, network and point](.github/assets/primitives-dark.png#gh-dark-mode-only)

| Primitive | What it is | What you do with it |
|---|---|---|
| **Machine** | A KVM virtual machine on our own VMM in Rust. It starts from an OCI image like a container, or boots its own operating system through UEFI. Its disks live in shared storage, so it is not tied to the server it runs on. | create, start, stop, pause, resume, hibernate, wake, move, resize, plug and unplug devices, capture |
| **Disk** | Block storage that exists on its own and outlives its machine. It is copy-on-write: a copy takes no time and no space until something writes to it. | create (empty, from an OCI image or from a URL), copy, grow, remove |
| **Network** | A private network for a set of machines: they reach each other, and nothing on another network reaches them. eBPF programs on every server enforce it, with no bridges and no VLAN per network. | create, remove; a machine joins through a net, with its own address and egress rules |
| **Point** | A machine at one instant: memory, processors, devices and disks. Taking one copies nothing, because memory is copy-on-write too, through our own kernel module. Machines started from it share its memory, so a clone is usable in 0.27 s. | capture from a machine; start new machines from it on any server |

Together: capture a machine to snapshot it, start machines from the point to fork it, keep the point as a template, and start from an older point to roll back.

## Install

Install `vx`, the command line, on Linux or macOS:

```sh
curl -fsSL https://storage.googleapis.com/virtax-releases/install-vx.sh | sh
```

To run Virtax on your own servers, `virtax-install` sets up the whole cluster over SSH from one file that describes it. [Install a cluster](https://docs.virtax.dev/setup/install) walks through it, from what the servers need to the first `vx node list`.

## The parts

![How the parts of Virtax fit together: control nodes, workers with their machines, ingress, and the shared storage pool](.github/assets/parts-light.png#gh-light-mode-only)
![How the parts of Virtax fit together: control nodes, workers with their machines, ingress, and the shared storage pool](.github/assets/parts-dark.png#gh-dark-mode-only)

**Control nodes** hold the cluster's state and serve the API. They agree on every change before anything acts on it. With three of them the cluster keeps working while one is down, and with five while two are.

**Workers** run the machines. Each worker has a virtual machine monitor per machine, a storage server that serves the machines' disks from the pool, and a network that gives every machine its addresses.

**Ingress nodes** are where the outside reaches the cluster. They hold the public addresses, and they send what arrives to the right machine: public ports, SSH gateways, and hosts reached by a name in DNS, with certificates the cluster gets and renews.

**The console** is a web page served beside every control node. You sign in with your organization's identity provider and see and change everything the API offers.

**`vx`** is the command line. Every command maps to one operation of the API.

**`virtax-install`** sets up a cluster on your servers over SSH from one file that describes it, and upgrades it one node at a time.

**The SDKs** are a TypeScript library, the npm package `virtax`, and a Rust crate, the crate `virtax` on crates.io, for programs that make and manage machines.

## An example

Install `vx`, and sign in once. `vx login` shows a code, and you approve it in the console:

```text
$ curl -fsSL https://storage.googleapis.com/virtax-releases/install-vx.sh | sh
$ vx login --api https://api.example.com
```

Make a network, and a disk from an image. The command answers at once, and the disk is ready when the image has been fetched and turned into a block device:

```text
$ vx network create --name web
  ID: net_7c1e5a90b2d44f0e8a31
Name: web

$ vx disk from-image docker.io/library/busybox:1.37 --name web-boot
   ID: dsk_0b9f37c2e15a4d6b9e70
 Name: web-boot
 Size: 0 B
State: making

$ vx disk wait dsk_0b9f37c2e15a4d6b9e70
The disk dsk_0b9f37c2e15a4d6b9e70 is ready.
```

Start a machine from the disk, with two processors, 2 GiB of memory and a net on the network. The words after `--` are the command it runs, in place of the image's:

```text
$ vx machine create dsk_0b9f37c2e15a4d6b9e70 --name web-1 --cpus 2 --memory 2G \
    --net eth0=net_7c1e5a90b2d44f0e8a31 -- httpd -f -p 8080
        ID: mch_4e2d81f6a09c4b37d512
      Name: web-1
      Kind: oci
     Phase: stopped → running
    Worker: worker-2
Processors: 2 of at most 2
    Memory: 2 GiB of at most 2 GiB
   Devices: boot  block  dsk_0b9f37c2e15a4d6b9e70
            eth0  net  net_7c1e5a90b2d44f0e8a31  10.64.0.2  out: everything
   Command: httpd -f -p 8080
 Variables: PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
```

The answer comes as soon as the cluster has placed the machine. A moment later its worker has booted it and the command runs, and `vx machine get` shows `Phase: running`. Init gives the machine its name as its host name:

```text
$ vx machine exec mch_4e2d81f6a09c4b37d512 -- hostname
web-1
```

Take a point of it while it runs. The machine is held still for an instant and runs on. The point is ready once its memory and disks are in the pool:

```text
$ vx machine capture mch_4e2d81f6a09c4b37d512 --name web-1-ready
        ID: pnt_a83c0e6d27f14b59c6e2
      Name: web-1-ready
   Machine: mch_4e2d81f6a09c4b37d512
     Ready: no
      Kind: oci
Processors: 2
    Memory: 2 GiB
     Disks: boot  dsk_5d10fa7c93e24c08b1a6

$ vx point wait pnt_a83c0e6d27f14b59c6e2
The point pnt_a83c0e6d27f14b59c6e2 is ready.
```

A machine started from the point needs a boot disk of its own, a copy of the point's. It carries on where `web-1` was, with `httpd` already running, on whichever worker has room:

```text
$ vx disk copy dsk_5d10fa7c93e24c08b1a6 --name web-2-boot
       ID: dsk_e7b2c4198a3f4d60b5c9
     Name: web-2-boot
     Size: 10 GiB
    State: ready
    Image: docker.io/library/busybox:1.37
  Command: sh
Variables: PATH

$ vx machine create dsk_e7b2c4198a3f4d60b5c9 --point pnt_a83c0e6d27f14b59c6e2 --name web-2 \
    --net eth0=net_7c1e5a90b2d44f0e8a31
```

`web-2` gets an address of its own on the network. [Points](https://docs.virtax.dev/concepts/points) says what else a machine from a point keeps and what changes.

## More examples

The SDKs come with short programs for the things people build most:

- [Fork a running machine](sdk/typescript/examples/fork.ts) ([Rust](sdk/rust/examples/fork.rs))
- [A template for every new machine](sdk/typescript/examples/template.ts)
- [Roll back to an earlier point](sdk/typescript/examples/rollback.ts)
- [Hibernate and wake](sdk/typescript/examples/hibernate.ts) ([Rust](sdk/rust/examples/hibernate.rs))
- [Resize, plug in a disk, move to another worker](sdk/typescript/examples/operate.ts) ([Rust](sdk/rust/examples/operate.rs))
- [Reach a machine from the outside](sdk/typescript/examples/ingress.ts) ([Rust](sdk/rust/examples/ingress.rs))
- [A fresh machine with a network and a data disk](sdk/typescript/examples/fresh-machine.ts) ([Rust](sdk/rust/examples/fresh_machine.rs))

## The programs

| Program | Where it runs | Directory |
|---|---|---|
| `virtax-control` | every control node | `control/` |
| `virtax-console` | beside every control node | `console/` |
| `virtax-worker` | every worker, with `virtax-storage` and one `virtax-vmm` per machine | `worker/` |
| `virtax-ingress` | every ingress node | `ingress/` |
| `virtax-init` | inside every oci machine, on virtax's own kernel | `guest/` |
| `vx` | your computer | `cli/` |
| `virtax-install` | your computer | `installer/` |
| `virtax` on npm | your programs | `sdk/typescript/` |
| `virtax` on crates.io | your Rust programs | `sdk/rust/` |

## Building from source

Use the same Linux architecture on every node in a cluster, either x86-64 or ARM64 (experimental). On Ubuntu 24.04, run `./setup` once to install the build tools and `./check` to build and test the programs. Each build targets its host architecture.

Workers need KVM, a generic kernel of 6.17 or later with 4 KiB pages and matching headers for DKMS. For example, use Ubuntu 24.04 or later or Debian 13. The installer checks each node against the release's minimum glibc version. The published x86-64 programs need glibc 2.34 or later. On glibc 2.34 through 2.38 they may warn about a weak reference to `GLIBC_2.39`, which is optional. See [Install a cluster](https://docs.virtax.dev/setup/install).

On ARM64, use ARM64 guest images and a host with KVM support for GICv3 and ITS. On hosts with different core models, the VMM keeps a machine's virtual CPUs on compatible cores. Restoring a machine requires a compatible CPU model and feature registers. To test direct Linux boot, run `guest/try/linux here`. To test UEFI boot and restore, run `worker/vmm/try/firmware-on-worker --local`. Both checks need sudo and download guest images.

## Documentation

The documentation at [docs.virtax.dev](https://docs.virtax.dev) explains each part in more detail:

- [Overview](https://docs.virtax.dev)
- [Machines](https://docs.virtax.dev/concepts/machines)
- [Disks](https://docs.virtax.dev/concepts/disks)
- [Networks](https://docs.virtax.dev/concepts/networks)
- [Points, hibernation and moving](https://docs.virtax.dev/concepts/points)
- [Reaching machines from the outside](https://docs.virtax.dev/concepts/reaching-machines)
- [Running a cluster](https://docs.virtax.dev/setup/workers)
- [vx](https://docs.virtax.dev/reference/vx) and the [TypeScript SDK](https://docs.virtax.dev/reference/typescript-sdk)
- [Install a cluster](https://docs.virtax.dev/setup/install)
- [Monitoring](https://docs.virtax.dev/setup/monitoring)
- [How it works inside](https://docs.virtax.dev/internals/cluster-state)

## What we are working on next

**Making Virtax easier to self-host**

- A single-node evaluation mode, to run a whole cluster on your own computer
- Installer support for cloud providers, starting with GCP and AWS
- More storage integrations: S3-compatible buckets, and our own simple distributed block storage with RDMA support (source coming soon)
- More networking integrations, starting with BGP EVPN
- IPv6 for machines
- More host distributions: RPM-based hosts, Secure Boot, and kernels built with clang

**Making Virtax easier to extend**

- Simpler configuration for custom Linux kernels and inits on OCI machines
- More examples of how the SDK and the host and guest services work
- More integration points: eBPF programs, plugins for placement, custom API endpoints, metering, and many other places
- Virtax Apps: install them in a cluster and let your team use higher abstractions on top of the same compute layer, such as managed databases, managed Kubernetes and AI sandboxes

**Making Virtax safer**

- Hardening: a sandbox around each machine's VMM and an identity for every node
- RBAC and identity management

**Making Virtax run on more hardware**

- GPU virtualization with live migration support

**Making Virtax faster**

- Performance work is always ongoing: faster wakes and moves, and larger clusters

**Making Virtax available to everyone**

- Windows support for the `vx` CLI
- A Python SDK

## Community

Questions, ideas, or something you built on Virtax: join us in #virtax on the [boxd Discord](https://discord.gg/ka46ermEUB). Bugs and feature requests go to [GitHub issues](https://github.com/boxd-sh/virtax/issues).

## License

**Build on Virtax.** Use it for anything: at home, for research, at a non-profit, or as the base of your own product. It is free until you make significant money with it, meaning your company has 25 or more people or $10M or more in revenue. Then you buy a commercial license, and that pays for the work on Virtax.

**Your code is yours.** What you build against the SDKs, CLI and API is yours, under any license you choose. The SDKs, CLI and API themselves are open source (Apache-2.0).

### Can I...

<table>
  <tr><td>run it at home, in a homelab or for research?</td><td>Yes</td></tr>
  <tr><td>run it at a non-profit, school or government institution?</td><td>Yes</td></tr>
  <tr><td>run it in production at a company under 25 people and $10M revenue?</td><td>Yes</td></tr>
  <tr><td>build and sell my own product on top of it?</td><td>Yes. Your code is yours.</td></tr>
  <tr><td>try it out at a larger company?</td><td>Yes, for 30 days, not in production</td></tr>
  <tr><td>run it at a larger company, also for internal use?</td><td>With a <a href="https://virtax.dev/register">commercial license</a></td></tr>
  <tr><td>fork it and change it?</td><td>Yes. The fork keeps this license.</td></tr>
</table>

People and revenue count for your whole group of companies together, and people include employees and contractors.

### Our commitments

- Your cluster runs without a license key, and never stops for lack of one.
- Once a release is out, its license stays, as long as you keep to its terms. A license change only applies to later releases.
- License changes are announced at least 6 months in advance.
- If your company grows past 25 people or $10M revenue, you have 6 months to get a commercial license.
- If Boxd publishes no new release, or sells no commercial license, for 9 months in a row, the core of the last release also becomes Apache-2.0. The kernel modules and eBPF programs stay GPL-2.0-only.

### The licenses in detail

- **SDKs, CLI and APIs:** [Apache-2.0](LICENSES/Apache-2.0.txt), open source.
- **Virtax core:** source-available under the [PolyForm Noncommercial License 1.0.0](https://polyformproject.org/licenses/noncommercial/1.0.0), with the [Virtax Small Company Exception](LICENSES/LicenseRef-Virtax-Small-Company-Exception.md).
- **Kernel modules and eBPF programs:** [GPL-2.0-only](LICENSES/GPL-2.0-only.txt).

This is a summary. The license texts in [LICENSES](LICENSES/) are what apply, and [LICENSE](LICENSE) says which part of the repository is under which.

