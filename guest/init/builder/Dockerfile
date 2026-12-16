# The system the guest's init is built and linked on, so that the same source
# gives the same bytes on any builder: an Ubuntu image fixed by its digest, and
# the compiler, linker and C library taken from the Ubuntu archive as it was at
# one moment (snapshot.ubuntu.com). The C library's files beside init in the
# guest come from here too. Changing anything here changes the guest's files.
FROM ubuntu@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
ARG snapshot=20261201T000000Z
# apt's --snapshot lookup has no entry for ports.ubuntu.com on arm64.
# Both architectures have signed indices in the same Ubuntu snapshot.
RUN apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && printf '%s\n' "Types: deb" "URIs: https://snapshot.ubuntu.com/ubuntu/$snapshot/" \
       "Suites: noble noble-updates noble-security" "Components: main" \
       "Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg" > /etc/apt/sources.list.d/ubuntu.sources \
    && apt-get update -qq --error-on=any \
    && apt-get install -y -qq --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*
