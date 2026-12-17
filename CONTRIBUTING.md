# Contributing to Virtax

Thank you for your interest in Virtax. This page explains how to report a problem or ask for a change.

Everyone who takes part agrees to follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## Issues, not pull requests

Virtax takes issues and does not accept pull requests from outside Boxd. We read every issue: bug reports, questions and ideas for what Virtax should do next are all welcome. When an issue leads to a change, the Virtax team writes it. We close pull requests from outside without review and point to this page.

For questions and talk, join #virtax on the [boxd Discord](https://discord.gg/ka46ermEUB). Bugs and requests for changes still go in an issue, so nothing gets lost.

## Reporting a bug

Open an issue with what you ran, what you expected and what happened instead. Say which release of Virtax you run, and include the output of the command that failed.

## Reporting a security issue

Do not open a public issue for a security problem. Report it privately by e-mail to [contact@boxd.sh](mailto:contact@boxd.sh?subject=%5BSECURITY%20VIRTAX%5D) with the subject `[SECURITY VIRTAX]`.

Say what you found, which release of Virtax it is in and how to reproduce it. We ask for responsible disclosure: give us the time to fix the problem and release the fix before you make it public.

We reward responsible disclosures. This process will move to HackerOne soon.

## Asking for a change

Open an issue that describes the problem you want solved, before any solution. A short example of what you would run helps most.

## Building from source

To build everything from this repository on Ubuntu 24.04, run `./setup` once to install what the build needs. Then run `./check`, which builds every program and runs its tests. Workers need Linux with KVM on x86-64 or ARM64. See the [native build and single-host guide](worker/single-host/README.md) for this fork and [Install a cluster](https://docs.virtax.dev/setup/install) for the upstream deployment model.

## Licensing

Virtax is under three licenses: Apache-2.0 for the SDKs, the CLI and the APIs; PolyForm Noncommercial 1.0.0 with the Virtax Small Company Exception for the core; GPL-2.0-only for the code that runs in the kernel. See [LICENSE](LICENSE).
