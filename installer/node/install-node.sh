#!/usr/bin/env bash
set -euo pipefail

role=""
base_url=""
version=""
drained=0
holds_wait=0
vmm_changed=0
restart_control=0
restart_console=0
restart_storage=0
restart_worker=0
restart_ingress=0
restart_speaker=0
daemon_reload=0

usage() {
    echo "usage: install-node.sh --role <control|worker|ingress> --base-url <url> --version <version> [--restart <service>] [--drained] [--holds-wait <seconds>]" >&2
    exit 2
}

mark_restart() {
    case "$1" in
    virtax-control.service)
        restart_control=1
        ;;
    virtax-console.service)
        restart_console=1
        ;;
    virtax-storage.service)
        restart_storage=1
        restart_worker=1
        ;;
    virtax-worker.service)
        restart_worker=1
        ;;
    virtax-ingress.service)
        restart_ingress=1
        ;;
    virtax-speaker.service)
        restart_speaker=1
        ;;
    *)
        echo "unknown service for --restart: $1" >&2
        exit 2
        ;;
    esac
}

while [ $# -gt 0 ]; do
    case "$1" in
    --role)
        role=${2:-}
        shift 2
        ;;
    --base-url)
        base_url=${2:-}
        shift 2
        ;;
    --version)
        version=${2:-}
        shift 2
        ;;
    --restart)
        mark_restart "${2:-}"
        shift 2
        ;;
    --drained)
        drained=1
        shift
        ;;
    --holds-wait)
        holds_wait=${2:-}
        shift 2
        ;;
    *)
        usage
        ;;
    esac
done

case "$role" in
control | worker | ingress) ;;
*) usage ;;
esac

[ -n "$base_url" ] || usage
[ -n "$version" ] || usage
case "$holds_wait" in
'' | *[!0-9]*) usage ;;
esac

if [ "$(id -u)" -ne 0 ]; then
    echo "install-node.sh must run as root" >&2
    exit 1
fi

base_url=${base_url%/}
release_url="$base_url/releases/$version"

say() {
    printf 'virtax-node[%s]: %s\n' "$role" "$*"
}

# The script's own output, kept apart, for what is said from inside a command whose output its caller sends elsewhere
# (apt_get's lines, under an apt whose output goes to /dev/null or a log).
exec 4>&1

# What this worker itself still holds of any machine, from the host alone, one
# line each: the machines its held.json names, the regions in the host module,
# and the taps of machines (named with the worker's --taps; the worker's own
# defaults when its unit names none). A "?" is a holding that could not be
# read, which is never taken for nothing, as are held.json and the taps when
# there is no worker unit to say where they are; regions "-" is a host module
# too old to say how many it has, where held.json and the taps decide alone.
# The installer runs this function on its own to wait for a drained worker to
# give everything up.
worker_holds() {
    local argv held taps machines regions found name
    argv=$(systemctl show -p ExecStart --value virtax-worker.service 2>/dev/null || true)
    held=$(grep -o -- '--held [^ ;]*' <<<"$argv" | head -n 1 | cut -d' ' -f2 || true)
    held=${held:-/var/lib/virtax/worker/held.json}
    taps=$(grep -o -- '--taps [^ ;]*' <<<"$argv" | head -n 1 | cut -d' ' -f2 || true)
    taps=${taps:-vx}
    machines=$(python3 -c '
import json, os, sys
path = sys.argv[1]
if not os.path.exists(path):
    print("")
    raise SystemExit
held = json.load(open(path))
print(" ".join(sorted(held)) if isinstance(held, dict) else "?")' "$held" 2>/dev/null) || machines="?"
    regions=$(python3 -c '
import errno, fcntl, os, struct
try:
    fd = os.open("/dev/virtax-control", os.O_RDWR)
except FileNotFoundError:
    print(0)
    raise SystemExit
buf = bytearray(40)
try:
    fcntl.ioctl(fd, (3 << 30) | (40 << 16) | (ord("x") << 8) | 12, buf, True)
except OSError as error:
    if error.errno == errno.ENOTTY:
        print("-")
        raise SystemExit
    raise
print(struct.unpack("<5Q", buf)[4])' 2>/dev/null) || regions="?"
    found=""
    for name in /sys/class/net/"$taps"*; do
        [ -e "$name" ] && found+="${found:+ }${name##*/}"
    done
    if [ -z "$argv" ]; then
        # No worker unit to say where its held.json is and how its taps are named: neither can be read.
        machines="?"
        found="?"
    fi
    printf 'held\t%s\n' "$machines"
    printf 'regions\t%s\n' "${regions:-?}"
    printf 'taps\t%s\n' "$found"
}

# Ends the vmms left in the worker's unit, which on a drained worker are spare ones only: never while the worker
# holds anything of a machine, whose vmm would be among them.
end_spare_vmms() {
    local holds
    holds=$(worker_holds)
    if holds_nothing "$holds"; then
        systemctl kill --kill-who=all --signal=SIGTERM virtax-worker.service 2>/dev/null || true
    else
        say "the worker holds something of a machine, so no vmm is ended: $(tr '\n\t' '; ' <<<"$holds")"
    fi
}

# Whether any virtax-vmm process is left on the host, read from /proc/*/comm alone (a process stuck in the kernel
# makes ps and pgrep hang on its command line).
vmms_left() {
    local proc
    for proc in /proc/[0-9]*; do
        [ "$(cat "$proc/comm" 2>/dev/null)" = virtax-vmm ] && return 0
    done
    return 1
}

# What the host module holds that unloading it would destroy, as "put_away layers regions": its put-away pages, its
# memory layers (a capture's or a hibernation's may not be in the pool yet) and its regions. Nothing ("0 0 0") when
# it is not loaded; "?" when a loaded module cannot say, a module too old to answer or one without its device
# included.
module_holds() {
    if ! grep -q '^virtax_host ' /proc/modules; then
        echo "0 0 0"
        return 0
    fi
    python3 -c '
import fcntl, os, struct
fd = os.open("/dev/virtax-control", os.O_RDWR)
buf = bytearray(40)
fcntl.ioctl(fd, (3 << 30) | (40 << 16) | (ord("x") << 8) | 12, buf, True)
in_memory, put_away, room, layers, regions = struct.unpack("<5Q", buf)
print(put_away, layers, regions)' 2>/dev/null || echo "?"
}

# Where a release before 0.1.11 kept, for each module built ahead of time it installed, the sha256 of the file, the
# sha256 of the source it was built from and the kernel it is for. Read only to tell such a module, kept by DKMS, for
# one of virtax's own (drop_prebuilt_module): a module DKMS builds from the release's package says its source itself
# (modinfo's virtax_source), and no other module is installed any more.
module_sources=/var/lib/virtax/host-module-sources

# The sha256 of the source the loaded host module was built from, as the module says it, or nothing when that cannot
# be told: no module loaded, the file the kernel would load is not the one loaded (their srcversions differ, or the
# kernel says none), or the file does not say its source. A module that a release before 0.1.11 installed built ahead
# of time says none, whatever that release recorded of it: it counts as another source, and is replaced.
loaded_module_source() {
    local file loaded
    grep -q '^virtax_host ' /proc/modules || return 0
    file=$(/sbin/modinfo -n virtax_host 2>/dev/null) || return 0
    loaded=$(cat /sys/module/virtax_host/srcversion 2>/dev/null) || return 0
    [ -n "$loaded" ] && [ "$(/sbin/modinfo -F srcversion "$file" 2>/dev/null)" = "$loaded" ] || return 0
    /sbin/modinfo -F virtax_source "$file" 2>/dev/null || true
}

# Whether the loaded host module is built from source $1, so that it stays loaded for the release's module of that
# source, whatever their versions and however each was built. A source that cannot be told is another.
module_kept_for_source() {
    local loaded
    [ -n "$1" ] || return 1
    loaded=$(loaded_module_source)
    [ -n "$loaded" ] && [ "$loaded" = "$1" ]
}

# What the loaded host module holds that keeps the module of source $1, the one DKMS builds from the release's
# package, from being loaded in its place, as module_holds says it, or nothing when it may be: none loaded, a loaded
# one built from the same source, which stays loaded, or a loaded one that holds nothing. Says so on its output.
module_swap_holds() {
    local held
    grep -q '^virtax_host ' /proc/modules || return 0
    module_kept_for_source "${1:-}" && return 0
    held=$(module_holds)
    [ "$held" = "0 0 0" ] || echo "$held"
}

# Whether loading the module of source $1 must be refused, saying $2 of what the run has changed already (nothing,
# when not given): the loaded module is of another source, it would be unloaded for it, and it holds something
# unloading destroys, or cannot say. Nothing is changed when it is.
# Why the loaded module is replaced when it names no source: said before a refusal to replace it.
module_swap_why() {
    grep -q '^virtax_host ' /proc/modules || return 0
    [ -z "$(loaded_module_source)" ] || return 0
    printf '%s' "the loaded host module names no source: an earlier release installed it built ahead of time, and the release's package's module replaces it whatever its source, for which the worker must be drained; "
}

module_swap_refused() {
    local held
    held=$(module_swap_holds "${1:-}")
    [ -n "$held" ] || return 1
    echo "$(module_swap_why)the host module would be replaced, and the loaded one holds what unloading it destroys or cannot say (put-away pages, memory layers, regions: $held); ${2:-nothing on the worker is changed}" >&2
    return 0
}

# Waits up to $1 seconds for the loaded host module to hold nothing that keeps the module of source $2 from being
# loaded in its place, as a drained worker gives up what it held; answers whether it may be. Nothing is changed
# meanwhile, and a worker whose module still holds something at the end is left as it is, draining.
module_swap_waited() {
    local seconds=$1 source=${2:-} held said="" deadline
    deadline=$((SECONDS + seconds))
    while :; do
        held=$(module_swap_holds "$source")
        [ -n "$held" ] || return 0
        if [ "$SECONDS" -ge "$deadline" ]; then
            echo "the worker did not drain within ${seconds}s: $(module_swap_why)the host module would be replaced, and the loaded one still holds what unloading it destroys or cannot say (put-away pages, memory layers, regions: $held); nothing on the worker is changed, and it stays draining" >&2
            return 1
        fi
        if [ "$held" != "$said" ]; then
            say "the host module still holds put-away pages, memory layers, regions: $held; waiting up to $((deadline - SECONDS))s for the drained worker to give them up"
            said=$held
        fi
        sleep 2
    done
}

# Whether worker_holds said ($1) that the worker holds nothing of any machine.
holds_nothing() {
    [ "$(awk -F'\t' '($1 == "held" && $2 != "") || ($1 == "regions" && $2 != "0" && $2 != "-") || ($1 == "taps" && $2 != "") { n++ } END { print n + 0 }' <<<"$1")" = 0 ]
}

scratch=$(mktemp -d)

# A swap of the host module under way: armed from the stop of the worker's programs until they are installed again.
swap_armed=0
# The file of the host module that was loaded before a swap to the module DKMS builds, loaded again when the swap does
# not finish (modprobe would take the new one).
swap_old_file=""
swap_new_loaded=0
# The worker's programs are stopped, for the swap or to reload kvm: from the stop until the service section has started
# them again.
programs_down=0

# The worker's programs and units, as a swap keeps them to put them back.
worker_program_files() {
    printf '%s\n' /usr/local/bin/virtax-worker /usr/local/bin/virtax-vmm \
        /etc/systemd/system/virtax-storage.service /etc/systemd/system/virtax-worker.service
}

# Keeps the worker's programs and units as they are before a swap, in $scratch/before.
keep_worker_programs() {
    local file
    mkdir -p "$scratch/before"
    while read -r file; do
        if [ -f "$file" ]; then
            cp -p "$file" "$scratch/before/$(basename "$file")"
        fi
    done < <(worker_program_files)
}

# Puts back each of the worker's programs and units that a swap kept and that has changed since.
put_back_worker_programs() {
    local file kept
    while read -r file; do
        kept="$scratch/before/$(basename "$file")"
        if [ -f "$kept" ] && ! cmp -s "$kept" "$file"; then
            cp -p "$kept" "$file.before" && sync "$file.before" && mv -f "$file.before" "$file" &&
                sync "$(dirname "$file")"
            case "$file" in
            *.service) daemon_reload=1 ;;
            esac
        fi
    done < <(worker_program_files)
}

# When the run ends with a swap armed, whatever failed: the worker's programs and units before and the module before
# are installed and loaded again (the new module, if loaded, unloaded first: nothing can hold anything in it with the
# programs stopped), so that the node is as it was. When it ends with the programs stopped after the swap finished, or
# stopped to reload kvm, they are started again. Each step is tried on its own; none stops the others, and what
# happened is said.
swap_put_back() {
    [ "$swap_armed" -eq 1 ] || [ "$programs_down" -eq 1 ] || return 0
    set +e
    local said=()
    if [ "$swap_armed" -eq 1 ]; then
        put_back_worker_programs
        if grep -q '^virtax_host ' /proc/modules && [ "$swap_new_loaded" -eq 1 ]; then
            /sbin/rmmod virtax_host || said+=("the new host module could not be unloaded and stays loaded")
        fi
        if ! grep -q '^virtax_host ' /proc/modules; then
            if [ -n "${swap_old_file:-}" ]; then
                if /sbin/insmod "$swap_old_file" && loaded_module_is "$swap_old_file" inserted; then
                    said+=("the host module before is loaded again")
                else
                    said+=("the host module before did not load again")
                fi
            else
                said+=("no host module is loaded: the file of the one before was not known")
            fi
        elif [ "$swap_new_loaded" -eq 0 ]; then
            said+=("the host module before is still loaded")
        fi
    elif [ "$swap_new_loaded" -eq 1 ]; then
        said+=("the new host module stays")
    fi
    [ "$daemon_reload" -eq 0 ] || systemctl daemon-reload
    if systemctl start virtax-storage.service virtax-worker.service; then
        said+=("the worker's programs are started again")
    else
        said+=("the worker's programs did not start again")
    fi
    local message=${said[0]} part
    for part in "${said[@]:1}"; do
        message+="; $part"
    done
    if [ "$swap_armed" -eq 1 ]; then
        echo "the host module's swap did not finish: $message" >&2
    elif [ "$swap_new_loaded" -eq 1 ]; then
        echo "the run stopped after the host module was swapped: $message" >&2
    else
        echo "the run stopped with the worker's programs stopped: $message" >&2
    fi
}

on_exit() {
    swap_put_back
    rm -rf "$scratch"
}
trap on_exit EXIT

# The packages a node of ROLE $1 needs from the host's distribution, beside the module's. POSIX sh, as the
# preflight runs it.
base_packages() {
    case "$1" in
    worker) echo ca-certificates curl kmod nftables e2fsprogs ;;
    ingress) echo ca-certificates curl nftables ;;
    # A single node's network is made by whichever node's run comes first, with nft: not every distribution has it.
    *) if [ -s "${single_node_root:-}/etc/virtax/single-node.env" ]; then
        echo ca-certificates curl nftables
    else
        echo ca-certificates curl
    fi ;;
    esac
}

# Of packages $@, those this host does not have installed. POSIX sh, as the preflight runs it.
not_installed() {
    for package in "$@"; do
        if [ "$(packaging)" = deb ]; then
            [ "$(dpkg-query -W -f '${db:Status-Abbrev}' "$package" 2>/dev/null)" = "ii " ] || echo "$package"
        else
            rpm -q "$package" >/dev/null 2>&1 || echo "$package"
        fi
    done
}

# Of a package manager's dry run on stdin, apt-get -s's when $1 is deb and dnf --assumeno's otherwise, what it would
# also bring the host that no run needs: a kernel, or a newer C library, one name each; nothing when none. POSIX sh,
# as the preflight runs it.
side_upgrades() {
    if [ "$1" = deb ]; then
        awk '
            $1 == "Inst" && $2 ~ /^linux-image-/ { print $2 }
            $1 == "Inst" && $2 ~ /^libc6(:|$)/ && $3 ~ /^\[/ { print $2 }'
    else
        awk '
            /^[A-Z][a-z ]*:$/ { section = $0; next }
            /^ / && section ~ /^(Installing|Upgrading)/ && $1 ~ /^kernel(-[a-z0-9]+)*$/ && $1 !~ /devel/ &&
                ($1 == "kernel" || $1 ~ /-core$/ || $1 ~ /-modules/ || $1 ~ /-uki-/) { print $1 }
            /^ / && section ~ /^Upgrading/ && $1 == "glibc" { print $1 }'
    fi | sort -u | paste -sd ' ' -
}

# Refuses, before the host is changed, a run whose packages $@ would bring the host a kernel or a newer C library
# with them. POSIX sh, as the preflight runs it.
no_side_upgrade() {
    [ "$#" -gt 0 ] || return 0
    kind=$(packaging)
    # The dry run is the package manager's whole answer, or a refusal: dnf 4 says nothing of a transaction to a user,
    # so it is asked under sudo, as the install is made.
    if [ "$kind" = deb ]; then
        # With no lists apt can say nothing yet; the run asks again once its update has made them.
        listed=0
        for list in "${aptlists:-/var/lib/apt/lists}"/*_Packages*; do
            [ ! -e "$list" ] || listed=1
        done
        [ "$listed" -eq 1 ] || return 0
        if ! plan=$(LC_ALL=C apt-get -s install --no-install-recommends "$@" 2>&1); then
            echo "apt cannot say what installing what the run needs ($*) would do (it says: $(printf '%s\n' "$plan" | grep -m 1 '^E:' | sed 's/^E: //')); nothing on the host is changed: see to what it says, and run up again" >&2
            return 1
        fi
        update="sudo apt-get update && sudo apt-get upgrade"
    else
        plan=$(LC_ALL=C sudo -n dnf install --assumeno --setopt=install_weak_deps=False "$@" 2>&1) || true
        if ! printf '%s\n' "$plan" | grep -qE 'Operation aborted|Nothing to do'; then
            echo "dnf cannot say what installing what the run needs ($*) would do (it says: $(printf '%s\n' "$plan" | grep -m 1 -iE 'error|no match|problem' || printf '%s\n' "$plan" | tail -n 1)); nothing on the host is changed: see to what it says, and run up again" >&2
            return 1
        fi
        update="sudo dnf upgrade --refresh"
    fi
    also=$(printf '%s\n' "$plan" | side_upgrades "$kind")
    [ -n "$also" ] || return 0
    echo "installing what the run needs ($*) would also bring this host $also, and a run never upgrades a host by the way: bring the host up to date ($update), restart it, and run up again" >&2
    return 1
}

ensure_packages() {
    local packages
    read -r -a packages <<<"$(base_packages "$role")"

    local missing=()
    local pkg kind
    kind=$(packaging)
    for pkg in "${packages[@]}"; do
        if { [ "$kind" = deb ] && ! dpkg -s "$pkg" >/dev/null 2>&1; } ||
            { [ "$kind" = rpm ] && ! rpm -q "$pkg" >/dev/null 2>&1; }; then
            missing+=("$pkg")
        fi
    done
    if [ "${#missing[@]}" -gt 0 ]; then
        say "installing packages: ${missing[*]}"
        if [ "$kind" = rpm ]; then
            no_side_upgrade "${missing[@]}" || exit 1
            dnf_do install "${missing[@]}" >/dev/null
            return 0
        fi
        export DEBIAN_FRONTEND=noninteractive
        apt_get update -qq
        # The lists are new now: what the preflight's dry run found on the old ones is asked again.
        no_side_upgrade "${missing[@]}" || exit 1
        apt_get install -y -qq --no-install-recommends "${missing[@]}" >/dev/null
    fi
}

# Shared with virtax-install's preflight. A manifest without linux_arch is
# from the x86-only releases. The host module ABI counts 4 KiB pages.
check_architecture() {
    case "$(uname -m)" in
        x86_64) linux_arch=x86_64; kernel_image=bzImage ;;
        aarch64) linux_arch=arm64; kernel_image=Image ;;
        *) echo "unsupported architecture: $(uname -m)" >&2; return 1 ;;
    esac
    if [ "$linux_arch" != "${1:-x86_64}" ]; then
        echo "this host needs a Linux $linux_arch release, got ${1:-x86_64}" >&2
        return 1
    fi
    if [ "$2" = worker ] && [ "$(getconf PAGESIZE)" != 4096 ]; then
        echo "Virtax workers require a kernel with 4 KiB pages" >&2
        return 1
    fi
}

# How long apt waits for another apt or dpkg on the host to let go of its locks, in seconds: a host just made runs
# unattended-upgrades in its first minutes.
apt_lock_wait=300

# How often update is tried again while the lock of apt's lists is held, in seconds.
apt_lock_again=5

# apt-get with ARGS, waiting up to apt_lock_wait seconds for the host's package locks at each step; it says once that it
# waits, and for which program, when another apt, dpkg or unattended-upgrades runs, and says when it gave up. apt runs
# under LC_ALL=C, since its words are read here. Nothing of the other program is changed.
apt_get() {
    local others said status started=$SECONDS
    if [ -z "${apt_wait_said:-}" ]; then
        others=$(pgrep -a -x 'apt|apt-get|dpkg|unattended-upgr' 2>/dev/null |
            awk '{ program = ($2 ~ /python/ && $3 != "") ? $3 : $2; print program " (" $1 ")" }' | paste -sd, - || true)
        if [ -n "$others" ]; then
            say "another package manager runs on the host ($others): apt waits up to $((apt_lock_wait / 60)) minutes for it at each step" >&4
            apt_wait_said=1
        fi
    fi
    # apt waits for the dpkg lock as it is told, but not for the lock of its lists, which update takes: that one is
    # waited for here, update tried again while apt names it, and any other failure ends it at once.
    while :; do
        status=0
        said=$(LC_ALL=C apt-get -o DPkg::Lock::Timeout="$apt_lock_wait" "$@" 2>&1 >&3) || status=$?
        if [ "$status" -ne 0 ] && [ "${1:-}" = "update" ] &&
            grep -q 'Could not get lock /var/lib/apt/lists/lock' <<<"$said" &&
            [ $((SECONDS - started)) -lt "$apt_lock_wait" ]; then
            sleep "$apt_lock_again"
            continue
        fi
        [ -z "$said" ] || printf '%s\n' "$said" >&2
        if [ "$status" -ne 0 ] && grep -qE 'Could not get lock|Unable to acquire the dpkg frontend lock' <<<"$said"; then
            say "gave up after $((apt_lock_wait / 60)) minutes: another package manager still holds the host's package locks; run up again once it has finished" >&4
        fi
        return "$status"
    done 3>&1
}

# How this host installs packages: deb (apt and dpkg, Debian's family) or rpm (dnf and rpm, Fedora's and RHEL's), by
# the family the preflight's check finds in /etc/os-release (the first id it knows), and by its tools only where it
# names none. POSIX sh, as module_buildable, which calls it.
packaging() {
    family=""
    # shellcheck source=/dev/null
    for word in $(. "${osrelease:-/etc/os-release}" 2>/dev/null && echo "${ID:-} ${ID_LIKE:-}"); do
        case $word in
        debian | ubuntu) [ -n "$family" ] || family=deb ;;
        fedora | rhel) [ -n "$family" ] || family=rpm ;;
        esac
    done
    if [ -z "$family" ]; then
        if command -v dpkg >/dev/null 2>&1 && command -v apt-get >/dev/null 2>&1; then
            family=deb
        else
            family=rpm
        fi
    fi
    echo "$family"
}

# dnf with ARGS, answering yes, quietly, and bringing nothing a package only recommends.
dnf_do() {
    LC_ALL=C dnf -y -q --setopt=install_weak_deps=False "$@"
}

# Whether version $1 is $2 or later, compared as versions. POSIX sh, as module_buildable.
version_at_least() {
    [ "$(printf '%s\n' "$2" "$1" | sort -V | head -n 1)" = "$2" ]
}

# The newest version of package $1 that dnf can install, or nothing. POSIX sh, as module_buildable.
dnf_has() {
    dnf -q repoquery --available --latest-limit=1 --qf '%{version}\n' "$1" 2>/dev/null | grep . | tail -n 1
}

# The package dnf can install that holds the headers of kernel $1, by what it provides (kernel-devel-uname-r), as
# Fedora's kernel-devel and ELRepo's kernel-ml-devel both say; nothing when none. POSIX sh, as module_buildable.
dnf_headers() {
    dnf -q repoquery --available --latest-limit=1 --qf '%{name}-%{version}-%{release}.%{arch}\n' \
        --whatprovides "kernel-devel-uname-r = $1" 2>/dev/null | grep . | tail -n 1
}

# The release's package of the host module's source for this host: the .rpm beside the .deb the manifest names on a
# host that takes the .rpm.
module_package_for_host() {
    if [ "$(packaging)" = deb ]; then
        echo "$1"
    else
        printf '%s\n' "$1" | sed 's/^virtax-host-dkms_\(.*\)_all\.deb$/virtax-host-dkms-\1.noarch.rpm/'
    fi
}

fetch_sums() {
    curl -fsSL --retry 3 -o "$scratch/SHA256SUMS" "$release_url/SHA256SUMS"
}

fetch_verified() {
    local name=$1 dest=$2 expected
    expected=$(awk -v file="$name" '$2 == file || $2 == ("*" file) { print $1; exit }' "$scratch/SHA256SUMS")
    if [ -z "$expected" ]; then
        echo "SHA256SUMS has no entry for $name" >&2
        exit 1
    fi
    say "downloading $name"
    curl -fsSL --retry 3 -o "$dest" "$release_url/$name"
    echo "$expected  $dest" | sha256sum --check --quiet
}

# Puts SRC in place as DEST with MODE, whole on disk: written aside, synced, renamed over, and the directory's entry
# synced, so that a host that loses power has the file as it was or as it was to be, never an empty or a cut one.
put_whole() {
    local src=$1 dest=$2 mode=$3
    install -m "$mode" "$src" "$dest.new"
    sync "$dest.new"
    mv -f "$dest.new" "$dest"
    sync "$(dirname "$dest")"
}

# Puts TEXT in place as DEST with MODE, whole on disk as put_whole puts a file; a DEST that already holds TEXT with
# MODE is left alone.
put_text() {
    local dest=$1 mode=$2 text=$3 staged
    staged=$(mktemp)
    printf '%s' "$text" >"$staged"
    if [ -f "$dest" ] && cmp -s "$staged" "$dest" && [ "$(stat -c '%a' "$dest")" = "${mode#0}" ]; then
        rm -f "$staged"
        return 0
    fi
    mkdir -p "$(dirname "$dest")"
    put_whole "$staged" "$dest" "$mode"
    rm -f "$staged"
}

# Notes in LINES what the installed file DEST must be: the sha256 of the release's own SRC.
note_installed() {
    local lines=$1 src=$2 dest=$3 sum
    sum=$(sha256sum <"$src" | awk '{print $1}')
    printf '%s  %s\n' "$sum" "$dest" >>"$lines"
}

# Writes RECORD, the record of what is installed: VERSION on its first line, then what each installed file must be, as
# LINES notes it. Written last and whole, once every file it names is on disk and is the release's own.
write_record() {
    local record=$1 version=$2 lines=$3 sum file
    while read -r sum file; do
        if [ "$(sha256sum 2>/dev/null <"$file" | awk '{print $1}')" != "$sum" ]; then
            echo "$file is not the release's own after its install" >&2
            exit 1
        fi
    done <"$lines"
    mkdir -p "$(dirname "$record")"
    { printf '%s\n' "$version"; cat "$lines"; } >"$record.new"
    sync "$record.new"
    mv -f "$record.new" "$record"
    sync "$(dirname "$record")"
}

# Whether RECORD says VERSION is installed and every file it names is, by its sha256, what the record says. A record
# that names no file (one an installer before this one wrote) does not hold.
record_holds() {
    local record=$1 version=$2 sum file named=0
    [ -s "$record" ] || return 1
    [ "$(head -n 1 "$record")" = "$version" ] || return 1
    while read -r sum file; do
        [ -n "$file" ] || continue
        named=1
        [ "$(sha256sum 2>/dev/null <"$file" | awk '{print $1}')" = "$sum" ] || return 1
    done < <(sed -n '2,$p' "$record")
    [ "$named" -eq 1 ]
}

install_binary() {
    local src=$1 name=$2
    local dest="/usr/local/bin/$name"
    if [ -x "$dest" ] && cmp -s "$src" "$dest"; then
        return 0
    fi
    put_whole "$src" "$dest" 0755
    case "$name" in
    virtax-control)
        restart_control=1
        ;;
    virtax-console)
        restart_console=1
        ;;
    virtax-worker)
        restart_storage=1
        restart_worker=1
        ;;
    virtax-vmm)
        vmm_changed=1
        restart_worker=1
        ;;
    virtax-ingress)
        restart_ingress=1
        ;;
    esac
}

install_unit() {
    local src=$1 name=$2
    local dest="/etc/systemd/system/$name"
    if [ -f "$dest" ] && cmp -s "$src" "$dest"; then
        return 0
    fi
    put_whole "$src" "$dest" 0644
    daemon_reload=1
    mark_restart "$name"
}

# The worker's program $1 (the release's, unpacked, or the one in place) reads the storage server's and the worker's
# configurations as a start does, before anything of the worker is stopped, its module swapped, kvm loaded again or a
# unit enabled: one it cannot read stops the run in its words, the programs running as they were. A program of a
# release before check-config is not asked; one that cannot even say how it is asked is refused.
programs_read_their_configurations() {
    local program help said etc=${virtax_etc:-/etc/virtax} place left
    # Run from a directory of the run's own under /var/lib/virtax, not from /tmp, which a hardened host mounts noexec.
    place=$(mktemp -d -p "${virtax_lib:-/var/lib/virtax}" .reading.XXXXXX)
    program="$place/virtax-worker"
    cp "$1" "$program"
    chmod 0755 "$program"
    left="the storage server and the worker are not started again, and run as they were, though this run's storage.toml and worker.toml are in place in $etc and a later start of either reads them: put the cluster file back as it was and run up again"
    if ! help=$("$program" check-config --help 2>&1); then
        if grep -qiE "unrecognized subcommand|unexpected argument 'check-config'" <<<"$help"; then
            rm -rf "$place"
            return 0
        fi
        rm -rf "$place"
        echo "the worker's program $1 does not run ($(printf '%s\n' "$help" | head -n 1)): $left" >&2
        exit 1
    fi
    if ! grep -q -- '--as' <<<"$help"; then
        rm -rf "$place"
        return 0
    fi
    if ! said=$("$program" check-config --as storage --config "$etc/storage.toml" 2>&1); then
        rm -rf "$place"
        echo "the storage server's program cannot read $etc/storage.toml ($said): $left" >&2
        exit 1
    fi
    if ! said=$("$program" check-config --as worker --config "$etc/worker.toml" 2>&1); then
        rm -rf "$place"
        echo "the worker's program cannot read $etc/worker.toml ($said): $left" >&2
        exit 1
    fi
    rm -rf "$place"
}

install_server_bundle() {
    local stamp="/var/lib/virtax/installed-server-version-$role"
    if record_holds "$stamp" "$version"; then
        case "$role" in
        control)
            if [ -x /usr/local/bin/virtax-control ] && [ -x /usr/local/bin/virtax-console ] && single_node_has_its_program; then
                say "control binaries $version are already installed"
                return 0
            fi
            ;;
        worker)
            if [ -x /usr/local/bin/virtax-worker ] && [ -x /usr/local/bin/virtax-vmm ] &&
                /sbin/modinfo -n virtax_host >/dev/null 2>&1 && single_node_has_its_program; then
                programs_read_their_configurations /usr/local/bin/virtax-worker
                say "worker binaries $version are already installed"
                return 0
            fi
            ;;
        ingress)
            if [ -x /usr/local/bin/virtax-ingress ]; then
                say "ingress binary $version is already installed"
                return 0
            fi
            ;;
        esac
    fi

    local unpack=$scratch/server
    mkdir -p "$unpack"
    fetch_verified "virtax-server-linux-$linux_arch.tar.gz" "$scratch/server.tar.gz"
    tar -xzf "$scratch/server.tar.gz" -C "$unpack"

    local lines=$scratch/installed-server
    : >"$lines"
    case "$role" in
    control)
        install_binary "$unpack/bin/virtax-control" virtax-control
        install_binary "$unpack/bin/virtax-console" virtax-console
        install_unit "$unpack/systemd/virtax-control.service" virtax-control.service
        install_unit "$unpack/systemd/virtax-console.service" virtax-console.service
        note_installed "$lines" "$unpack/bin/virtax-control" /usr/local/bin/virtax-control
        note_installed "$lines" "$unpack/bin/virtax-console" /usr/local/bin/virtax-console
        note_installed "$lines" "$unpack/systemd/virtax-control.service" /etc/systemd/system/virtax-control.service
        note_installed "$lines" "$unpack/systemd/virtax-console.service" /etc/systemd/system/virtax-console.service
        ;;
    worker)
        local source package
        source=$(manifest_string host_module_source)
        package=$(manifest_string host_module_deb)
        # Both become a file's name under root and a line of a record: nothing but what a release writes.
        if [ -n "$source" ] && ! [[ "$source" =~ ^[0-9a-f]{64}$ ]]; then
            echo "release $version's manifest names the host module's source as '$source', which is not a sha256" >&2
            exit 1
        fi
        if [ -n "$package" ] && ! [[ "$package" =~ ^virtax-host-dkms_[A-Za-z0-9.+~-]+_all\.deb$ ]]; then
            echo "release $version's manifest names the host module's package as '$package', which is not a virtax-host-dkms .deb" >&2
            exit 1
        fi
        # The module comes from the release's package alone, built here by DKMS (check_worker_kernel refused a
        # release without one, and a host it cannot be built on, before anything was changed).
        if [ -z "$package" ] || [ -z "$source" ]; then
            echo "release $version's manifest names no package of the host module's source, or not its source" >&2
            exit 1
        fi
        programs_read_their_configurations "$unpack/bin/virtax-worker"
        if ! module_swap_waited "$holds_wait" "$source"; then
            exit 1
        fi
        install_package_module "$package" "$source"
        install_binary "$unpack/bin/virtax-worker" virtax-worker
        install_binary "$unpack/bin/virtax-vmm" virtax-vmm
        install_unit "$unpack/systemd/virtax-storage.service" virtax-storage.service
        install_unit "$unpack/systemd/virtax-worker.service" virtax-worker.service
        swap_armed=0
        note_installed "$lines" "$unpack/bin/virtax-worker" /usr/local/bin/virtax-worker
        note_installed "$lines" "$unpack/bin/virtax-vmm" /usr/local/bin/virtax-vmm
        note_installed "$lines" "$unpack/systemd/virtax-storage.service" /etc/systemd/system/virtax-storage.service
        note_installed "$lines" "$unpack/systemd/virtax-worker.service" /etc/systemd/system/virtax-worker.service
        ;;
    ingress)
        install_binary "$unpack/bin/virtax-ingress" virtax-ingress
        install_unit "$unpack/systemd/virtax-ingress.service" virtax-ingress.service
        note_installed "$lines" "$unpack/bin/virtax-ingress" /usr/local/bin/virtax-ingress
        note_installed "$lines" "$unpack/systemd/virtax-ingress.service" /etc/systemd/system/virtax-ingress.service
        ;;
    esac

    # A single node's network is made by the ingress program before control, the storage server and the worker
    # start, and up installs control and the worker before the ingress node: each role of a single node installs it.
    if [ "$role" != "ingress" ] && [ -s /etc/virtax/single-node.env ]; then
        install_binary "$unpack/bin/virtax-ingress" virtax-ingress
        note_installed "$lines" "$unpack/bin/virtax-ingress" /usr/local/bin/virtax-ingress
    fi

    write_record "$stamp" "$version" "$lines"
}

# Whether a single node's host has the program that makes its network, where it is one.
single_node_has_its_program() {
    ! [ -s /etc/virtax/single-node.env ] || [ -x /usr/local/bin/virtax-ingress ]
}

# The units a single node's network goes before: each waits for it (Wants= and After=, never Requires=, so that a
# stop or a restart of the network is not carried to them).
single_node_units="virtax-control.service virtax-console.service virtax-storage.service virtax-worker.service virtax-ingress.service"

# The unit that makes a single node's network, as /etc/virtax/single-node.env says, after the host's network and
# before the nodes start, at every start of the host; stopped, it takes all of it off the host, given the same
# arguments (down gives the spans' reserved ports back).
single_node_unit() {
    cat <<'UNIT'
[Unit]
Description=Virtax: a single node's network, the ingress node set apart from the worker on this host
Wants=network-online.target
After=network-online.target
Before=virtax-control.service virtax-console.service virtax-storage.service virtax-worker.service virtax-ingress.service
# Docker turns the host's forwarding policy to DROP when it is the one that turns forwarding on: this goes first.
Before=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
EnvironmentFile=/etc/virtax/single-node.env
ExecStart=/usr/local/bin/virtax-ingress single-node up $VIRTAX_SINGLE_NODE_ARGS
ExecReload=/usr/local/bin/virtax-ingress single-node up $VIRTAX_SINGLE_NODE_ARGS
ExecStop=/usr/local/bin/virtax-ingress single-node down $VIRTAX_SINGLE_NODE_ARGS

[Install]
WantedBy=multi-user.target
UNIT
}

# What each unit of a single node's nodes is given beside its own: it waits for the network, and the ingress node
# runs in the namespace it is set apart in.
single_node_dropin() {
    printf '[Unit]\nWants=virtax-single-node.service\nAfter=virtax-single-node.service\n'
    if [ "$1" = "virtax-storage.service" ]; then
        return 0
    fi
    # A node that listens at an address the network gives would fail to bind it, again and again, without naming why.
    # shellcheck disable=SC2016 # the line is the unit's
    printf '\n[Service]\nExecStartPre=/bin/sh -c %s\n' \
        "'systemctl is-active --quiet virtax-single-node.service || { echo \"the network of this single node is not made, so this node has no address of its own to listen at: systemctl status virtax-single-node.service says why\" >&2; exit 1; }'"
    if [ "$1" = "virtax-ingress.service" ]; then
        printf 'NetworkNamespacePath=/run/netns/vx-ingress\n'
    fi
}

# Where a single node's files are written: the host's own root, or a directory a test gives.
single_node_root=${VIRTAX_SINGLE_NODE_ROOT:-}

# Puts TEXT in place as DEST, saying in single_node_changed that something changed.
single_node_put() {
    local dest=$1 text=$2
    if [ -f "$dest" ] && printf '%s' "$text" | cmp -s - "$dest"; then
        return 0
    fi
    put_text "$dest" 0644 "$text"
    single_node_changed=1
}

# Brings the host to the single node's network /etc/virtax/single-node.env says: the unit that makes it, each node
# unit's drop-in, and the network itself, made again when what it is given changed.
ensure_single_node() {
    local unit applied program record
    single_node_changed=0
    single_node_put "$single_node_root/etc/systemd/system/virtax-single-node.service" "$(single_node_unit)"$'\n'
    for unit in $single_node_units; do
        single_node_put "$single_node_root/etc/systemd/system/$unit.d/50-virtax-single-node.conf" \
            "$(single_node_dropin "$unit")"$'\n'
    done
    if [ "$single_node_changed" -eq 1 ]; then
        systemctl daemon-reload
    fi
    systemctl enable virtax-single-node.service >/dev/null
    applied=$(sha256sum <"$single_node_root/etc/virtax/single-node.env" | awk '{print $1}')
    program=$(sha256sum 2>/dev/null <"$single_node_root/usr/local/bin/virtax-ingress" | awk '{print $1}' || true)
    record="$single_node_root/var/lib/virtax/single-node.applied"
    if systemctl is-active --quiet virtax-single-node.service &&
        [ "$(sed -n 1p "$record" 2>/dev/null || true)" = "$applied" ]; then
        if [ "$(sed -n 2p "$record" 2>/dev/null || true)" = "$program" ]; then
            say "the single node's network is already up to date"
            return 0
        fi
        # Made by another program: made again in place by the release's, which keeps what is there, so that nothing
        # of the nodes' network is taken from under them.
        systemctl reload virtax-single-node.service
        put_text "$record" 0644 "$applied"$'\n'"$program"$'\n'
        say "the single node's network is made again by the release's program"
        return 0
    fi
    systemctl restart virtax-single-node.service
    put_text "$record" 0644 "$applied"$'\n'"$program"$'\n'
    say "the single node's network is made"
}

# Takes a single node's network off a host that is no longer one: the unit stopped, which takes the network off,
# and every file of it removed.
take_back_single_node() {
    local unit had=0
    if [ -e "$single_node_root/etc/systemd/system/virtax-single-node.service" ]; then
        systemctl disable --now virtax-single-node.service >/dev/null 2>&1 || true
        rm -f "$single_node_root/etc/systemd/system/virtax-single-node.service"
        had=1
    fi
    for unit in $single_node_units; do
        if [ -e "$single_node_root/etc/systemd/system/$unit.d/50-virtax-single-node.conf" ]; then
            rm -f "$single_node_root/etc/systemd/system/$unit.d/50-virtax-single-node.conf"
            rmdir "$single_node_root/etc/systemd/system/$unit.d" 2>/dev/null || true
            had=1
        fi
    done
    rm -f "$single_node_root/var/lib/virtax/single-node.applied"
    if [ "$had" -eq 1 ]; then
        systemctl daemon-reload
        say "the single node's network is taken off the host"
    fi
}

# Whether kernel $1 is new enough for the host module, saying where a newer one comes from when it is not. POSIX sh,
# as module_buildable, which calls it.
kernel_new_enough() {
    # Debian's kernel package names differ from uname and the release names.
    case $(uname -m) in
        aarch64) debian_arch=arm64 ;;
        *) debian_arch=amd64 ;;
    esac
    if [ "$(printf '%s\n' 6.17 "${1%%-*}" | sort -V | head -n 1)" != 6.17 ]; then
        # shellcheck source=/dev/null
        ids=" $(. "${osrelease:-/etc/os-release}" 2>/dev/null && echo "${ID:-} ${ID_LIKE:-}") "
        case $ids in
        *" amzn "*) hint="Amazon Linux 2023 ships 6.18 as its kernel6.18 package" ;;
        *" rhel "*) hint="RHEL 10 and the distributions built on it ship 6.12, so a newer one comes only from outside them, such as ELRepo's kernel-ml" ;;
        *" fedora "*) hint="Fedora 43 and later ship one: bring the host up to date (sudo dnf upgrade --refresh) and restart it" ;;
        *) hint="start the host on a newer kernel of its distribution, such as Ubuntu 24.04's HWE kernel (apt install linux-generic-hwe-24.04) or Debian 13's from its backports (with trixie-backports in apt's sources: apt install -t trixie-backports linux-image-$debian_arch)" ;;
        esac
        echo "this host runs kernel $1, and the host module needs 6.17 or later: $hint" >&2
        return 1
    fi
}

# The release's package of the host module's source is what a worker gets its module from, whatever its kernel: a
# release that has none (one before 0.1.10) is refused before anything on the host is changed, and so is a host the
# module cannot be built on.
check_worker_kernel() {
    if [ -z "$(manifest_string host_module_deb)" ]; then
        echo "release $version carries no package of the host module's source, and this installer installs the module only from that package: install release $version with its own virtax-install" >&2
        exit 1
    fi
    module_buildable "$(uname -r)" || exit 1
}

# A string field of the release's manifest.json, or nothing.
manifest_string() {
    sed -n "s/.*\"$1\": *\"\([^\"]*\)\".*/\1/p" "$scratch/manifest.json" | head -n 1
}

# Whether apt can install package $1.
apt_has() {
    [ -n "$(apt-cache policy "$1" 2>/dev/null | sed -n 's/^ *Candidate: //p' | grep -v '(none)')" ]
}

# Whether the host module can be built here for kernel $1 from the release's package, found before anything on the
# host is changed: a kernel of 6.17 or later, its configuration, its headers here or in apt, the compiler that built
# it (its kind and major version, never another) here or in apt, and dkms 3.0.11 or later here or in apt. Says what is
# missing when it cannot. POSIX sh, so that the installer's preflight runs it as it stands.
module_buildable() {
    running=$1
    kernel_new_enough "$running" || return 1
    headers=/lib/modules/$running/build/include/config/auto.conf
    if [ -f "$headers" ]; then
        config=$headers
    elif [ -f "/boot/config-$running" ]; then
        config=/boot/config-$running
    else
        echo "this host runs kernel $running, and the host module cannot be built for it: its configuration is in neither /lib/modules/$running/build nor /boot/config-$running" >&2
        return 1
    fi
    if [ "$(packaging)" = rpm ]; then
        module_buildable_rpm "$running" "$config" "$headers"
        return
    fi
    # What is here already: the kernel's compiler (its kind and major version; a clang kernel is refused below), and
    # dkms new enough. What is not is looked up in apt.
    compiler_here=1
    if [ "$(sed -n 's/^CONFIG_CC_IS_CLANG=//p' "$config")" != y ]; then
        major=$(($(sed -n 's/^CONFIG_GCC_VERSION=//p' "$config") / 10000))
        own=$(sed -n 's/^CONFIG_CC_VERSION_TEXT=//p' "$config" | sed 's/^"//' | cut -d' ' -f1)
        if ! { command -v "$own" >/dev/null 2>&1 && [ "$("$own" -dumpversion 2>/dev/null | cut -d. -f1)" = "$major" ]; } &&
            ! command -v "gcc-$major" >/dev/null 2>&1 &&
            [ "$(gcc -dumpversion 2>/dev/null | cut -d. -f1)" != "$major" ]; then
            compiler_here=0
        fi
    fi
    # dkms installed is dkms dpkg says is installed (ii): one removed but not purged (rc) still has a version.
    installed=""
    if [ "$(dpkg-query -W -f '${db:Status-Abbrev}' dkms 2>/dev/null)" = "ii " ]; then
        installed=$(dpkg-query -W -f '${Version}' dkms 2>/dev/null) || installed=""
    fi
    dkms_here=0
    if [ -n "$installed" ] && dpkg --compare-versions "$installed" ge 3.0.11; then
        dkms_here=1
    fi
    # With no lists apt knows of no package at all, and would be said to lack each one it is asked for.
    if [ ! -f "$headers" ] || [ "$compiler_here" -eq 0 ] || [ "$dkms_here" -eq 0 ]; then
        listed=0
        for list in "${aptlists:-/var/lib/apt/lists}"/*_Packages*; do
            [ ! -e "$list" ] || listed=1
        done
        if [ "$listed" -eq 0 ]; then
            echo "this host runs kernel $running, and what the host module's build needs cannot be looked up here: apt has no lists of packages (apt-get update has not run on this host); run apt-get update, and up again" >&2
            return 1
        fi
    fi
    missing=""
    # The module write-protects a mapping and records its dirty pages with the kernel's helpers for dirty shared
    # mappings, which a kernel has only when something it carries selects them (vmwgfx does): a distribution's generic
    # kernel has them, a cloud or minimal flavour may not.
    if [ "$(sed -n 's/^CONFIG_MAPPING_DIRTY_HELPERS=//p' "$config")" != y ]; then
        missing="$missing; a kernel built with CONFIG_MAPPING_DIRTY_HELPERS, which the module calls into (this one is built without, as a cloud or minimal flavour may be, such as Debian's linux-image-cloud-$debian_arch: the distribution's generic kernel has it)"
    fi
    if [ ! -f "$headers" ] && ! apt_has "linux-headers-$running"; then
        missing="$missing; the kernel's headers (linux-headers-$running, which apt does not have: the build needs the kernel's build directory at /lib/modules/$running/build, as the kernel's own build made it, with the compiler that built the kernel; a distribution whose archive keeps only its newest kernel's headers, as a rolling one does, wants the host started on that kernel first)"
    fi
    if [ "$(sed -n 's/^CONFIG_CC_IS_CLANG=//p' "$config")" = y ]; then
        # A clang kernel's build needs lld and llvm's tools of the same version too, and the package has not been
        # tried with one.
        missing="$missing; a kernel built by gcc (this one was built by clang, which the host module's package is not yet tried with)"
    elif [ "$compiler_here" -eq 0 ] && ! apt_has "gcc-$major"; then
        missing="$missing; gcc $major, which built the kernel (gcc-$major, which apt does not have)"
    fi
    # dkms 3.0.11 or later, installed or to be had from apt (the package asks apt for it).
    candidate=$(apt-cache policy dkms 2>/dev/null | sed -n 's/^ *Candidate: //p' | grep -v '(none)') || candidate=""
    if [ "$dkms_here" -eq 0 ] && ! { [ -n "$candidate" ] && dpkg --compare-versions "$candidate" ge 3.0.11; }; then
        missing="$missing; dkms 3.0.11 or later (installed: ${installed:-none}; apt has: ${candidate:-none})"
    fi
    # What the run installs from the distribution's archive: the headers and the kernel's compiler when they are not
    # here, and dkms with what it depends on. apt says where it would fetch them from, and each place is asked now,
    # through apt's own downloader (its proxy, credentials and methods), or the run would stop halfway, after the host
    # was changed. apt that cannot say is refused in its own words; apt that has all of it already fetches nothing.
    if [ -z "$missing" ]; then
        fetched=""
        [ -f "$headers" ] || fetched="$fetched linux-headers-$running"
        [ -z "${major:-}" ] || command -v "gcc-$major" >/dev/null 2>&1 ||
            [ "$(gcc -dumpversion 2>/dev/null | cut -d. -f1)" = "$major" ] || fetched="$fetched gcc-$major"
        [ -n "$installed" ] || fetched="$fetched dkms"
        if [ -n "$fetched" ]; then
            # shellcheck disable=SC2086
            if ! uris=$(apt-get -qq --print-uris install $fetched 2>&1); then
                missing="$missing; an apt that can say where it would get${fetched} (it says: $(printf '%s\n' "$uris" | grep -m 1 '^E:' | sed 's/^E: //'))"
            else
                unanswered=$(archive_unanswered "$uris")
                [ -z "$unanswered" ] ||
                    missing="$missing; its distribution's archive, which does not answer apt (${unanswered}), from which it would get${fetched}"
            fi
        fi
    fi
    if [ -n "$missing" ]; then
        echo "this host runs kernel $running, and the host module cannot be built for it here: it lacks ${missing#; }" >&2
        return 1
    fi
    # shellcheck disable=SC2086
    [ -z "${fetched:-}" ] || no_side_upgrade $fetched
}

# module_buildable on a host that takes the .rpm, for kernel $1 whose configuration is $2 and whose build directory's
# is $3: what is not here is looked up in dnf's repositories, which dnf reads itself. POSIX sh, as module_buildable.
module_buildable_rpm() {
    running=$1 config=$2 headers=$3
    if ! dnf -q repoquery --available --latest-limit=1 dkms >/dev/null 2>&1; then
        echo "this host runs kernel $running, and what the host module's build needs cannot be looked up here: dnf cannot read its repositories (dnf repoquery fails); run dnf makecache to see why, and up again" >&2
        return 1
    fi
    missing=""
    if [ "$(sed -n 's/^CONFIG_MAPPING_DIRTY_HELPERS=//p' "$config")" != y ]; then
        missing="$missing; a kernel built with CONFIG_MAPPING_DIRTY_HELPERS, which the module calls into (this one is built without, as a cloud or minimal flavour may be: the distribution's generic kernel has it)"
    fi
    if [ ! -f "$headers" ] && [ -z "$(dnf_headers "$running")" ]; then
        missing="$missing; the kernel's headers (a package that provides kernel-devel-uname-r = $running, which dnf's enabled repositories do not have: Fedora's keep only its first and its newest kernel's, so start the host on its newest kernel first; for a kernel from ELRepo, enable its repository: sudo dnf config-manager --set-enabled elrepo-kernel)"
    fi
    if [ "$(sed -n 's/^CONFIG_CC_IS_CLANG=//p' "$config")" = y ]; then
        missing="$missing; a kernel built by gcc (this one was built by clang, which the host module's package is not yet tried with)"
    else
        major=$(($(sed -n 's/^CONFIG_GCC_VERSION=//p' "$config") / 10000))
        if [ "$(gcc -dumpversion 2>/dev/null | cut -d. -f1)" != "$major" ]; then
            candidate=$(dnf_has gcc)
            [ "${candidate%%.*}" = "$major" ] ||
                missing="$missing; gcc $major, which built the kernel (dnf has gcc ${candidate:-none})"
        fi
    fi
    installed=$(rpm -q --qf '%{VERSION}' dkms 2>/dev/null) || installed=""
    if ! { [ -n "$installed" ] && version_at_least "$installed" 3.0.11; }; then
        candidate=$(dnf_has dkms)
        { [ -n "$candidate" ] && version_at_least "$candidate" 3.0.11; } ||
            missing="$missing; dkms 3.0.11 or later (installed: ${installed:-none}; dnf has: ${candidate:-none}; RHEL and the distributions built on it have it from EPEL: sudo dnf install epel-release)"
    fi
    if [ -n "$missing" ]; then
        echo "this host runs kernel $running, and the host module cannot be built for it here: it lacks ${missing#; }" >&2
        return 1
    fi
    # dkms asks for the newest kernel's headers, and they for that kernel (kernel-devel-matched), so on a host that does
    # not run its newest kernel dkms would bring one: what the build needs is asked of dnf as a whole.
    needed=""
    [ -f "$headers" ] || needed="$needed $(dnf_headers "$running")"
    [ "$(gcc -dumpversion 2>/dev/null | cut -d. -f1)" = "${major:-}" ] || needed="$needed gcc"
    rpm -q dkms >/dev/null 2>&1 || needed="$needed dkms"
    # shellcheck disable=SC2086
    no_side_upgrade $needed
}

# Of the files apt says it would fetch ($1, apt-get --print-uris' lines: 'URI' name size hash), the places that do not
# answer, each as "place: apt's reason", or nothing. Each place (the address before /pool/, or its scheme and host) is
# asked once, for its smallest file, through apt's own downloader, so that apt's proxy, credentials and methods count;
# the file goes to a directory of this run's own and is removed. POSIX sh, as module_buildable.
archive_unanswered() {
    helper=/usr/lib/apt/apt-helper
    if [ ! -x "$helper" ]; then
        echo "apt's downloader $helper is not here to ask it"
        return 0
    fi
    probe=$(mktemp -d)
    printf '%s\n' "$1" | sed -n "s/^'\([^']*\)' [^ ]* \([0-9]*\) .*/\2 \1/p" | sort -n |
        while read -r size uri; do
            case $uri in
            */pool/*) place=${uri%%/pool/*} ;;
            *) place=$(printf '%s\n' "$uri" | sed -E 's|^([^:]+:/*[^/]*).*|\1|') ;;
            esac
            printf '%s %s\n' "$place" "$uri"
        done | sort -u -k1,1 -s | while read -r place uri; do
        if ! said=$("$helper" download-file "$uri" "$probe/probe" 2>&1); then
            printf '%s: %s; ' "$place" "$(printf '%s\n' "$said" | grep -m 1 '^E:' | sed 's/^E: //')"
        fi
        rm -f "$probe/probe"
    done | sed 's/; $//'
    rm -rf "$probe"
}

# The package that brings the compiler that built kernel $1 when none is here, or nothing.
module_compiler_package() {
    local config major own
    config=/lib/modules/$1/build/include/config/auto.conf
    [ -f "$config" ] || config=/boot/config-$1
    if [ "$(sed -n 's/^CONFIG_CC_IS_CLANG=//p' "$config")" = y ]; then
        major=$(($(sed -n 's/^CONFIG_CLANG_VERSION=//p' "$config") / 10000))
        command -v "clang-$major" >/dev/null 2>&1 || [ "$(clang -dumpversion 2>/dev/null | cut -d. -f1)" = "$major" ] ||
            echo "clang-$major"
        return 0
    fi
    major=$(($(sed -n 's/^CONFIG_GCC_VERSION=//p' "$config") / 10000))
    if [ "$(packaging)" = rpm ]; then
        [ "$(gcc -dumpversion 2>/dev/null | cut -d. -f1)" = "$major" ] || echo gcc
        return 0
    fi
    own=$(sed -n 's/^CONFIG_CC_VERSION_TEXT=//p' "$config" | sed 's/^"//' | cut -d' ' -f1)
    { command -v "$own" >/dev/null 2>&1 && [ "$("$own" -dumpversion 2>/dev/null | cut -d. -f1)" = "$major" ]; } ||
        command -v "gcc-$major" >/dev/null 2>&1 || [ "$(gcc -dumpversion 2>/dev/null | cut -d. -f1)" = "$major" ] ||
        echo "gcc-$major"
}

# Whether the loaded host module is the file $1: the kernel's srcversion of the loaded module is that file's, and, unless
# $2 is "inserted" (a file loaded by insmod, wherever it is), modprobe resolves virtax_host to that very file. A module
# DKMS built sits in updates/, which modprobe takes before extra/, so a load is never taken on trust.
loaded_module_is() {
    local loaded
    loaded=$(cat /sys/module/virtax_host/srcversion 2>/dev/null) || return 1
    [ -n "$loaded" ] && [ "$(/sbin/modinfo -F srcversion "$1" 2>/dev/null)" = "$loaded" ] || return 1
    [ "${2:-}" = inserted ] || [ "$(/sbin/modinfo -n virtax_host 2>/dev/null)" = "$1" ]
}

# Keeps a copy of the file of the loaded host module, to load it again with insmod when a swap does not finish, and
# says where; nothing when the loaded module's file cannot be told (the file modprobe resolves to is not the one
# loaded).
keep_loaded_module() {
    local file
    file=$(/sbin/modinfo -n virtax_host 2>/dev/null) || return 0
    loaded_module_is "$file" || return 0
    cp -p "$file" "$scratch/loaded-before.${file##*/}"
    printf '%s\n' "$scratch/loaded-before.${file##*/}"
}

# Where DKMS's module from the release's package is installed for kernel $1, a module built ahead of time that a
# release before 0.1.11 put in extra/ leaves it, so that the kernel has the module once. The module loaded stays
# loaded.
drop_prebuilt_module() {
    local dest="/lib/modules/$1/extra/virtax_host.ko" kept="/var/lib/dkms/virtax-host/original_module/$1" file sum
    case $1 in
    '' | */* | *..*)
        echo "the kernel release $1 is not one a path may be made of: nothing is removed" >&2
        exit 1
        ;;
    esac
    # DKMS keeps the file it found there when it installed its own, as the "original" module it puts back when its
    # own is uninstalled: that copy goes too, so that the earlier release's module never comes back; but only when it
    # is one of ours (it says its source, or the installer recorded it), never a module of the distribution's own.
    if [ -d "$kept" ]; then
        for file in "$kept"/*/virtax_host.ko*; do
            case $file in *.origin) continue ;; esac
            [ -f "$file" ] || continue
            sum=$(sha256sum <"$file" | cut -d' ' -f1)
            if [ -n "$(/sbin/modinfo -F virtax_source "$file" 2>/dev/null)" ] ||
                { [ -f "$module_sources" ] && awk -v sum="$sum" '$1 == sum { found = 1 } END { exit !found }' "$module_sources"; }; then
                say "removing $kept: DKMS's kept copy of an earlier release's host module for kernel $1"
                rm -rf "$kept"
            else
                say "keeping $kept: the module DKMS kept there is not one of virtax's releases"
            fi
            break
        done
    fi
    [ -f "$dest" ] || return 0
    say "removing $dest: the host module for kernel $1 is DKMS's, from release $version's package"
    rm -f "$dest"
    /sbin/depmod -a "$1"
}

# Installs the release's package of the host module's source ($1, a file of the release, of source $2) for the
# running kernel: the kernel's headers and its own compiler are added when they are not here, DKMS builds the module,
# and it is loaded once it says the release's source. A loaded module of the same source stays loaded; another (one a
# release before 0.1.11 installed built ahead of time among them) is swapped before any of the worker's programs is
# installed, and put back (the very file that was loaded) when the swap does not finish.
# Refuses, before anything changes, a transaction installing the module's package DEB that would downgrade or remove
# any package but virtax-host-dkms: apt's own plan of it (-s, in the C locale), its DOWNGRADED and REMOVED lists.
package_plan_others() {
    local plan others held
    if ! plan=$(LC_ALL=C apt-get install -s --no-install-recommends --allow-downgrades "$1" 2>&1); then
        printf '%s\n' "$plan" >&2
        echo "apt cannot say what installing the host module's package would do; nothing on the worker is changed" >&2
        exit 1
    fi
    others=$(printf '%s\n' "$plan" | awk '
        /^(The following packages will be (DOWNGRADED|REMOVED)|Downgrading|REMOVING):/ { listing = 1; next }
        listing && /^  / { for (i = 1; i <= NF; i++) if ($i != "virtax-host-dkms") print $i; next }
        { listing = 0 }' | sort -u | paste -sd ' ' -)
    if [ -n "$others" ]; then
        echo "installing the host module's package would downgrade or remove other packages too ($others); only virtax-host-dkms is ever downgraded, so nothing on the worker is changed" >&2
        exit 1
    fi
    # A held package apt would change (the module's own, held with apt-mark hold, most of all) makes the install fail
    # without a word of why: said here, before anything changes, with how to release it.
    held=$(printf '%s\n' "$plan" | awk '
        /^(The following held packages will be changed|Changing held packages):/ { listing = 1; next }
        listing && /^  / { for (i = 1; i <= NF; i++) print $i; next }
        { listing = 0 }' | sort -u | paste -sd ' ' -)
    if [ -n "$held" ]; then
        echo "installing the host module's package would change packages held on this host ($held); apt changes no held package, so nothing on the worker is changed: release them with 'apt-mark unhold $held' and run the installer again" >&2
        exit 1
    fi
}

# What dnf would remove or downgrade, but the module's own package, to install the .rpm $1, refused before anything
# changes as package_plan_others refuses it of apt.
rpm_plan_others() {
    local plan others
    plan=$(LC_ALL=C dnf install --assumeno --setopt=install_weak_deps=False "$1" 2>&1) || true
    if ! grep -qE 'Operation aborted|Nothing to do' <<<"$plan"; then
        printf '%s\n' "$plan" >&2
        echo "dnf cannot say what installing the host module's package would do; nothing on the worker is changed" >&2
        exit 1
    fi
    others=$(printf '%s\n' "$plan" | awk '
        /^(Removing|Downgrading|Removing dependent packages|Removing unused dependencies):/ { listing = 1; next }
        listing && /^ / { if ($1 != "virtax-host-dkms") print $1; next }
        { listing = 0 }' | sort -u | paste -sd ' ' -)
    if [ -n "$others" ]; then
        echo "installing the host module's package would downgrade or remove other packages too ($others); only virtax-host-dkms is ever downgraded, so nothing on the worker is changed" >&2
        exit 1
    fi
}

# Installs the release's .rpm $1 of the module's source when the host has another version: a downgrade where it holds
# a later one, as a preview's or a dated build's sorts above every release. DKMS builds the module in its %post.
install_module_rpm() {
    local file=$1 have want verb=install
    have=$(rpm -q --qf '%{VERSION}' virtax-host-dkms 2>/dev/null) || have=""
    want=$(rpm -qp --qf '%{VERSION}' "$file" 2>/dev/null)
    [ "$have" != "$want" ] || return 0
    say "installing $(basename "$file"): DKMS builds the host module for kernel $running"
    rpm_plan_others "$file"
    no_side_upgrade "$file" || exit 1
    if [ -n "$have" ] && ! version_at_least "$want" "$have"; then
        verb=downgrade
    fi
    if ! dnf_do "$verb" "$file" >"$scratch/package.log" 2>&1; then
        cat "$scratch/package.log" >&2
        echo "the host module could not be built for kernel $running from $(basename "$file"); the package is left as dnf left it, and the module loaded is not changed" >&2
        exit 1
    fi
}

install_package_module() {
    local package=$1 source=$2 running deb needed=() compiler built said parameters old="" kept=no loaded_before=no
    running=$(uname -r)
    # Whether a module was loaded before the package: one loaded while it installs (a package of the transaction that
    # restarts systemd-modules-load loads the module the package just built, as Fedora's do) is the new one, not one
    # to swap.
    if grep -q '^virtax_host ' /proc/modules; then
        loaded_before=yes
    fi
    # Whether the loaded module stays is told before anything changes: once the package's module is installed and
    # extra/'s is gone, the loaded module's file may be none of them.
    if grep -q '^virtax_host ' /proc/modules && module_kept_for_source "$source"; then
        kept=yes
    fi
    # A loaded module to be swapped: its very file, kept before the package can write over it, to be loaded again if
    # the swap does not finish; one whose file cannot be told is not swapped, and nothing is changed.
    if grep -q '^virtax_host ' /proc/modules && [ "$kept" = no ]; then
        old=$(keep_loaded_module)
        if [ -z "$old" ]; then
            echo "the host module would be replaced, and the file of the loaded one cannot be told (the file modprobe resolves to, $(/sbin/modinfo -n virtax_host 2>/dev/null || echo none), is not the one loaded), so it could not be loaded again if the swap failed; nothing on the worker is changed" >&2
            exit 1
        fi
    fi
    package=$(module_package_for_host "$package")
    deb="$scratch/$package"
    fetch_verified "$package" "$deb"
    export DEBIAN_FRONTEND=noninteractive
    if [ ! -f "/lib/modules/$running/build/include/config/auto.conf" ]; then
        case $(packaging) in
        deb) needed+=("linux-headers-$running") ;;
        rpm) needed+=("kernel-devel-uname-r = $running") ;;
        esac
    fi
    compiler=$(module_compiler_package "$running")
    [ -z "$compiler" ] || needed+=("$compiler")
    if [ "${#needed[@]}" -gt 0 ]; then
        say "installing ${needed[*]} to build the host module for kernel $running"
        if [ "$(packaging)" = rpm ]; then
            no_side_upgrade "${needed[@]}" || exit 1
            dnf_do install "${needed[@]}" >/dev/null
        else
            apt_get update -qq
            no_side_upgrade "${needed[@]}" || exit 1
            apt_get install -y -qq --no-install-recommends "${needed[@]}" >/dev/null
        fi
    fi
    put_text /etc/modules-load.d/virtax.conf 0644 $'virtax_host\n'
    if [ "$(packaging)" = rpm ]; then
        install_module_rpm "$deb"
    # The package is installed when it is not this version, or when this version's install did not finish (a build
    # that failed leaves it half-configured): then DKMS builds the module again.
    elif [ "$(dpkg-query -W -f '${Version}' virtax-host-dkms 2>/dev/null)" != "$(dpkg-deb -f "$deb" Version)" ]; then
        say "installing $package: DKMS builds the host module for kernel $running"
        # Exactly the release's package, whatever version is there: a host given a preview or a dated build holds one
        # that sorts above every release, so a release's may be a downgrade, which apt makes only when allowed to. It
        # allows it for its whole transaction, so apt is asked first (-s) what that transaction would do, and it is
        # refused before anything changes when it would downgrade or remove any package but this one.
        package_plan_others "$deb"
        no_side_upgrade "$deb" || exit 1
        # Only what the package depends on: dkms, and through it gcc and make; not the compilers of other languages
        # and the build tools dkms and dpkg-dev only recommend.
        if ! apt_get install -y -qq --no-install-recommends --allow-downgrades "$deb" >"$scratch/package.log" 2>&1; then
            cat "$scratch/package.log" >&2
            echo "the host module could not be built for kernel $running from $package; the package is left as apt left it, and the module loaded is not changed" >&2
            exit 1
        fi
    elif [ "$(dpkg-query -W -f '${Status}' virtax-host-dkms 2>/dev/null)" != "install ok installed" ]; then
        say "configuring $package again: its install did not finish before"
        if ! dpkg --configure virtax-host-dkms >"$scratch/package.log" 2>&1; then
            cat "$scratch/package.log" >&2
            echo "the host module could not be built for kernel $running from $package; the package is left as dpkg left it, and the module loaded is not changed" >&2
            exit 1
        fi
    fi
    built=$(/sbin/modinfo -k "$running" -n virtax_host 2>/dev/null) || built=""
    said=$([ -z "$built" ] || /sbin/modinfo -F virtax_source "$built" 2>/dev/null)
    if [ "$said" != "$source" ]; then
        echo "the host module for kernel $running (${built:-none}) says source ${said:-none}, not release $version's $source" >&2
        exit 1
    fi
    parameters=$(/sbin/modinfo -F parm "$built")
    if grep -q ':for tests:' <<<"$parameters"; then
        echo "$built was built with the module's test hooks: it is not loaded" >&2
        exit 1
    fi
    # An earlier release's module in extra/ goes only once nothing can refuse the swap any more (a loaded module of
    # the same source stays; another is unloaded first), so that a refusal leaves the disk as it was.
    if [ "$loaded_before" = yes ] && grep -q '^virtax_host ' /proc/modules; then
        if [ "$kept" = yes ]; then
            drop_prebuilt_module "$running"
            say "the loaded host module is built from the release's source $source: it stays loaded"
            return 0
        fi
        swap_old_file=$old
        say "stopping worker services to replace virtax_host"
        keep_worker_programs
        swap_armed=1
        programs_down=1
        systemctl stop virtax-worker.service virtax-storage.service 2>/dev/null || true
        end_spare_vmms
        for _ in $(seq 50); do
            vmms_left || break
            sleep 0.2
        done
        if module_swap_refused "$source" "$package is installed, and the worker's programs are started again on the module loaded"; then
            exit 1
        fi
        if ! /sbin/rmmod virtax_host; then
            echo "the host module could not be unloaded to be replaced" >&2
            exit 1
        fi
    fi
    drop_prebuilt_module "$running"
    if ! /sbin/modprobe virtax_host; then
        echo "the host module DKMS built for kernel $running does not load" >&2
        exit 1
    fi
    swap_new_loaded=1
    if ! loaded_module_is "$built"; then
        echo "modprobe loaded another host module than $built (it resolves to $(/sbin/modinfo -n virtax_host 2>/dev/null || echo none))" >&2
        [ "$swap_armed" -eq 1 ] || /sbin/rmmod virtax_host || true
        exit 1
    fi
    restart_storage=1
    restart_worker=1
    say "the host module DKMS built for kernel $running is loaded: ABI $(cat /sys/module/virtax_host/parameters/abi 2>/dev/null || echo '?'), source $source"
}

install_guest_bundle() {
    local stamp=/var/lib/virtax/installed-guest-version
    if record_holds "$stamp" "$version" && [ -f /usr/share/virtax/guest/manifest ]; then
        say "guest bundle $version is already installed"
        return 0
    fi

    local staging=/usr/share/virtax/guest.new
    rm -rf "$staging"
    mkdir -p "$staging"
    fetch_verified "virtax-guest-$linux_arch.tar.gz" "$scratch/guest.tar.gz"
    tar -xzf "$scratch/guest.tar.gz" -C "$staging"

    if [ ! -f "$staging/$kernel_image" ] || [ ! -f "$staging/firmware.fd" ] || [ ! -f "$staging/manifest" ]; then
        echo "guest bundle is missing $kernel_image, firmware.fd or manifest" >&2
        exit 1
    fi

    local lines=$scratch/installed-guest rel
    : >"$lines"
    while read -r rel; do
        note_installed "$lines" "$staging/$rel" "/usr/share/virtax/guest/$rel"
    done < <(cd "$staging" && find . -type f -printf '%P\n' | sort)
    find "$staging" -type f -exec sync {} +
    find "$staging" -depth -type d -exec sync {} +

    rm -rf /usr/share/virtax/guest.old
    if [ -d /usr/share/virtax/guest ]; then
        mv /usr/share/virtax/guest /usr/share/virtax/guest.old
    fi
    mv "$staging" /usr/share/virtax/guest
    sync /usr/share/virtax
    rm -rf /usr/share/virtax/guest.old
    write_record "$stamp" "$version" "$lines"
    restart_worker=1
}

ensure_bpffs() {
    if ! mountpoint -q /sys/fs/bpf; then
        mount -t bpf bpf /sys/fs/bpf
    fi
}

is_module_param_enabled() {
    [ "${1:-}" = "Y" ] || [ "${1:-}" = "1" ]
}

ensure_amd_avic() {
    local param="/sys/module/kvm_amd/parameters/avic"
    if ! grep -q '^kvm_amd ' /proc/modules || [ ! -r "$param" ]; then
        return 0
    fi

    local conf="/etc/modprobe.d/99-virtax-kvm-amd.conf"
    put_text "$conf" 0644 $'options kvm_amd avic=1\n'

    local current
    current=$(tr -d '[:space:]' <"$param")
    if is_module_param_enabled "$current"; then
        return 0
    fi

    if ! grep -qwE 'avic|x2avic' /proc/cpuinfo; then
        say "warning: kvm_amd has avic=$current and CPU does not advertise avic/x2avic; skipping reload"
        return 0
    fi

    if systemctl is-active --quiet virtax-worker.service 2>/dev/null; then
        say "stopping virtax-worker to reload kvm_amd with avic=1"
        programs_down=1
        systemctl stop virtax-worker.service
        restart_worker=1
    fi

    if ! /sbin/rmmod kvm_amd; then
        say "warning: could not unload kvm_amd (likely in use); $conf is configured for next boot"
        return 0
    fi

    /sbin/modprobe kvm_amd

    current=$(tr -d '[:space:]' <"$param" 2>/dev/null || echo "unknown")
    if is_module_param_enabled "$current"; then
        say "enabled AMD AVIC on kvm_amd (persisted in $conf)"
    else
        say "warning: reloaded kvm_amd with $conf, but kernel kept avic=$current"
    fi
}

ensure_intel_apicv() {
    local apicv_param="/sys/module/kvm_intel/parameters/enable_apicv"
    local ipiv_param="/sys/module/kvm_intel/parameters/enable_ipiv"
    if ! grep -q '^kvm_intel ' /proc/modules || [ ! -r "$apicv_param" ]; then
        return 0
    fi

    local has_ipiv_param=0
    if [ -r "$ipiv_param" ]; then
        has_ipiv_param=1
    fi

    local conf="/etc/modprobe.d/99-virtax-kvm-intel.conf"
    if [ "$has_ipiv_param" -eq 1 ]; then
        put_text "$conf" 0644 $'options kvm_intel enable_apicv=1 enable_ipiv=1\n'
    else
        put_text "$conf" 0644 $'options kvm_intel enable_apicv=1\n'
    fi

    local apicv_current ipiv_current=""
    apicv_current=$(tr -d '[:space:]' <"$apicv_param")
    if [ "$has_ipiv_param" -eq 1 ]; then
        ipiv_current=$(tr -d '[:space:]' <"$ipiv_param")
    fi

    local cpu_has_apicv=0 cpu_has_ipiv=0
    if grep -qwE 'posted_intr|vid|vapic_reg|apicv' /proc/cpuinfo; then
        cpu_has_apicv=1
    fi
    if grep -qw 'ipi_virt' /proc/cpuinfo; then
        cpu_has_ipiv=1
    fi

    local need_reload=0
    if ! is_module_param_enabled "$apicv_current"; then
        if [ "$cpu_has_apicv" -eq 1 ]; then
            need_reload=1
        else
            say "warning: kvm_intel has enable_apicv=$apicv_current and CPU does not advertise posted_intr/vid/vapic_reg/apicv; skipping reload"
        fi
    fi

    if [ "$has_ipiv_param" -eq 1 ]; then
        if ! is_module_param_enabled "$ipiv_current"; then
            if [ "$cpu_has_ipiv" -eq 1 ] && { is_module_param_enabled "$apicv_current" || [ "$cpu_has_apicv" -eq 1 ]; }; then
                need_reload=1
            elif [ "$cpu_has_ipiv" -eq 0 ]; then
                say "warning: kvm_intel has enable_ipiv=$ipiv_current and CPU does not advertise ipi_virt; skipping IPIv reload"
            fi
        fi
    elif [ "$cpu_has_ipiv" -eq 1 ]; then
        say "warning: CPU advertises ipi_virt, but this kernel's kvm_intel has no enable_ipiv parameter"
    fi

    if [ "$need_reload" -eq 0 ]; then
        if is_module_param_enabled "$apicv_current"; then
            if [ "$has_ipiv_param" -eq 1 ] && is_module_param_enabled "$ipiv_current"; then
                say "Intel APICv/IPIv active on kvm_intel (enable_apicv=$apicv_current, enable_ipiv=$ipiv_current; persisted in $conf)"
            else
                say "Intel APICv active on kvm_intel (enable_apicv=$apicv_current; persisted in $conf)"
            fi
        fi
        return 0
    fi

    if systemctl is-active --quiet virtax-worker.service 2>/dev/null; then
        say "stopping virtax-worker to reload kvm_intel with APICv/IPIv enabled"
        programs_down=1
        systemctl stop virtax-worker.service
        restart_worker=1
    fi

    if ! /sbin/rmmod kvm_intel; then
        say "warning: could not unload kvm_intel (likely in use); $conf is configured for next boot"
        return 0
    fi

    /sbin/modprobe kvm_intel

    apicv_current=$(tr -d '[:space:]' <"$apicv_param" 2>/dev/null || echo "unknown")
    if [ "$has_ipiv_param" -eq 1 ]; then
        ipiv_current=$(tr -d '[:space:]' <"$ipiv_param" 2>/dev/null || echo "unknown")
        if is_module_param_enabled "$apicv_current" && { [ "$cpu_has_ipiv" -eq 0 ] || is_module_param_enabled "$ipiv_current"; }; then
            if is_module_param_enabled "$ipiv_current"; then
                say "enabled Intel APICv/IPIv on kvm_intel (enable_apicv=$apicv_current, enable_ipiv=$ipiv_current; persisted in $conf)"
            else
                say "enabled Intel APICv on kvm_intel (enable_apicv=$apicv_current, enable_ipiv=$ipiv_current; persisted in $conf)"
            fi
        else
            say "warning: reloaded kvm_intel with $conf, but kernel kept enable_apicv=$apicv_current enable_ipiv=$ipiv_current"
        fi
    else
        if is_module_param_enabled "$apicv_current"; then
            say "enabled Intel APICv on kvm_intel (enable_apicv=$apicv_current; persisted in $conf)"
        else
            say "warning: reloaded kvm_intel with $conf, but kernel kept enable_apicv=$apicv_current"
        fi
    fi
}

# The host's endpoint in a fabric. The functions up to endpoint_unit are plain sh, as dash runs it: the installer runs endpoint_refused
# and endpoint_differs on a host by themselves, and endpoint_up is what the host runs at each start, without the
# installer, from /usr/local/lib/virtax/virtax-endpoint.

# The cards the installer reaches this host through, one a line: the card of the address its SSH connection came in
# on, and the one the host answers it by. Nothing without SSH_CONNECTION (under sudo, which drops it).
endpoint_reached() {
    [ -n "${SSH_CONNECTION:-}" ] || return 0
    # shellcheck disable=SC2086 # SSH_CONNECTION is four words: client address and port, server address and port
    set -- $SSH_CONNECTION
    ip -o addr show to "$3" 2>/dev/null | awk '{print $2}'
    ip route get "$1" 2>/dev/null | sed -n 's/.* dev \([^ ]*\).*/\1/p'
}

# The kinds of card a link may be, as `ip -d -j link` names a card's kind: none, a plain card. A test gives its own.
endpoint_kinds=${endpoint_kinds:-}

# What of the host's own goes by the card LINK, one a line: every route by it, IPv4 or IPv6, but the link's own
# link-local ones and the speaker's own (its protocol, 158).
endpoint_routes() {
    {
        ip -4 route show table all dev "$1"
        ip -6 route show table all dev "$1"
    } 2>/dev/null | grep -v -e ' proto 158' -e '^fe80::/64 ' -e '^local fe80:' -e '^multicast ff00::/8 ' -e '^anycast fe80:' |
        grep . || true
}

# How systemd-networkd stands to the card LINK when it configures it now, as networkd's own record of the card says it;
# nothing when networkd leaves the card alone or does not run.
endpoint_networkd() {
    local index state
    index=$(cat "/sys/class/net/$1/ifindex" 2>/dev/null) || return 0
    state=$(sed -n 's/^ADMIN_STATE=//p' "/run/systemd/netif/links/$index" 2>/dev/null) || true
    case "$state" in
    '' | unmanaged) ;;
    *) echo "its setup is $state" ;;
    esac
}

# Why the cards LINK... cannot be this host's links to a fabric at ENDPOINT, for a node reached at AT, in words; nothing
# when they can. The first fault in the order the spec names them, whichever link it is of: a card the host lacks; then
# one in use: a member of anything (a bond, a bridge, a VRF, a switch of its own), the master of anything, one with a
# device on it (a VLAN, a macvlan), one that is no plain card (it has a kind), or one that carries the node's address;
# then the one the installer reaches the host through; then one that carries an address of its own, or by which a route
# of the host's goes, which is refused and not freed. Then the host itself: an endpoint address that is already on one
# of its cards is not moved, and a node address on none of them leaves the links' size untold.
endpoint_refused() {
    local at="$1" endpoint="$2" link reached own kind upper
    shift 2
    for link in "$@"; do
        if [ ! -e "/sys/class/net/$link" ]; then
            echo "the host has no card named $link (link-not-there)"
            return 0
        fi
    done
    for link in "$@"; do
        kind=$(ip -d -j link show dev "$link" | sed -n 's/.*"info_kind":"\([^"]*\)".*/\1/p')
        upper=$(find "/sys/class/net/$link/" -maxdepth 1 \( -name 'upper_*' -o -name 'lower_*' \) -printf '%f ')
        # shellcheck disable=SC2086 # the kinds are words
        if [ -n "$kind" ] && printf '%s\n' ${endpoint_kinds:-} | grep -qx "$kind"; then
            kind=""
        fi
        if [ -e "/sys/class/net/$link/master" ] || [ -n "$upper" ] || [ -n "$kind" ] ||
            ip -o -4 addr show dev "$link" | awk '{print $4}' | grep -qx "$at/[0-9]*"; then
            echo "the card $link is a member or the master of another device, has a device on it, is no plain card${kind:+ (it is a $kind)}, or carries the address the node is reached at: it cannot be a link of its own to the fabric (link-in-use)"
            return 0
        fi
    done
    reached=$(endpoint_reached | tr '\n' ' ')
    for link in "$@"; do
        case " $reached " in
        *" $link "*)
            echo "the card $link is the one the installer reaches the host through: a link in use is never taken for the fabric (link-in-use)"
            return 0
            ;;
        esac
    done
    for link in "$@"; do
        own=$(ip -o addr show dev "$link" | awk '$3 == "inet" || ($3 == "inet6" && $0 !~ / scope link /) {printf "%s ", $4}')
        if [ -n "$own" ]; then
            echo "the card $link carries addresses of the host's own (${own% }): a link in use for something else is refused, not freed (link-in-use)"
            return 0
        fi
        own=$(endpoint_routes "$link" | head -n 3 | tr '\n' ';')
        if [ -n "$own" ]; then
            echo "routes of the host's own go by the card $link (${own%;}): a link in use for something else is refused, not freed (link-in-use)"
            return 0
        fi
        own=$(endpoint_networkd "$link")
        if [ -n "$own" ]; then
            echo "systemd-networkd configures the card $link now ($own): a link in use for something else is refused, not freed, and the installer reloads no network manager (link-in-use). What tells it to leave the card alone is a file such as /etc/systemd/network/05-virtax-endpoint-$link.network that says [Match] Name=$link and [Link] Unmanaged=yes; it takes effect when systemd-networkd next starts or the host's operator reloads it"
            return 0
        fi
    done
    own=$(ip -o -4 addr show | awk -v at="$endpoint" '{split($4, a, "/")} a[1] == at && $0 !~ / lo:virtax/ {print $2; exit}')
    if [ -n "$own" ]; then
        echo "the endpoint address $endpoint is already the host's, on $own: nothing of the host's is moved"
        return 0
    fi
    if ! endpoint_carried "$at" >/dev/null; then
        echo "no card of the host has the node's address $at, so what the links between hosts carry cannot be told"
    fi
}

# How large the packets are that the links between hosts carry: the MTU of the card that has the node's address AT.
endpoint_carried() {
    local card
    card=$(ip -o -4 addr show | awk -v at="$1" '{split($4, a, "/"); if (a[1] == at) {print $2; exit}}')
    [ -n "$card" ] && cat "/sys/class/net/$card/mtu"
}

# What the host's kernel is set to for an endpoint with the links LINK..., one setting a line as its path under
# /proc/sys and its value: the host sends one flow to one link, by its ports as well as its addresses; and on each
# link IPv6 is on for the link's own address the sessions find each other by, nothing is taken from what the switch
# advertises or redirects to (no address, no route), a route by a link that is down carries nothing, and the host's
# check of a packet's way back is off, so that a packet is taken whichever link the answer to it leaves by (with the
# check on in any mode, the kernel drops what arrives on a card that has no IPv4 address of its own unless the way
# back is by that very card). The check for every card at once is endpoint_take_in's.
endpoint_settings() {
    local link
    echo "net/ipv4/fib_multipath_hash_policy 1"
    for link in "$@"; do
        echo "net/ipv6/conf/$link/disable_ipv6 0"
        echo "net/ipv6/conf/$link/accept_ra 0"
        echo "net/ipv6/conf/$link/autoconf 0"
        echo "net/ipv6/conf/$link/accept_redirects 0"
        echo "net/ipv4/conf/$link/accept_redirects 0"
        echo "net/ipv4/conf/$link/rp_filter 0"
        echo "net/ipv4/conf/$link/ignore_routes_with_linkdown 1"
        echo "net/ipv6/conf/$link/ignore_routes_with_linkdown 1"
    done
}

# The settings as /etc/sysctl.d has them, which the host's own start and udev apply to each link as its card appears,
# before anything can bring the link up.
endpoint_sysctl() {
    local path value
    echo "# virtax: this host's endpoint in a fabric; written by virtax-install"
    endpoint_settings "$@" | while read -r path value; do
        echo "$path = $value"
    done
}

# Sets the kernel's setting at PATH (under /proc/sys) to VALUE: the one place the endpoint's functions change a setting,
# so that `installer/try/endpoint up --dry-run` can say each change instead of making it.
endpoint_set() {
    echo "$2" >"$1"
}

# The kernel checks a packet's way back by the larger of the check for every card ("all") and the card's own, so the
# links' own check is off only with "all" off too. Turning "all" off changes no other card's check: each other card's
# own, and the one cards made later are given ("default"), are first raised to what "all" was, where lower.
endpoint_take_in() {
    local all check name
    all=$(cat /proc/sys/net/ipv4/conf/all/rp_filter)
    [ "$all" != 0 ] || return 0
    for check in /proc/sys/net/ipv4/conf/*/rp_filter; do
        name=${check#/proc/sys/net/ipv4/conf/}
        name=${name%/rp_filter}
        case " all $* " in
        *" $name "*) continue ;;
        esac
        [ "$(cat "$check")" -ge "$all" ] || endpoint_set "$check" "$all"
    done
    endpoint_set /proc/sys/net/ipv4/conf/all/rp_filter 0
}

# Brings the link LINK to what it is as one of the endpoint's, its card being there: its settings, packets of MTU bytes
# at least, and up. What is so already is left alone.
endpoint_link_up() {
    local mtu="$1" link="$2" path value
    endpoint_settings "$link" | sed 1d | while read -r path value; do
        [ "$(cat "/proc/sys/$path")" = "$value" ] || endpoint_set "/proc/sys/$path" "$value"
    done
    [ "$(cat "/sys/class/net/$link/mtu")" -ge "$mtu" ] || ip link set dev "$link" mtu "$mtu"
    ip link show "$link" up | grep -q . || ip link set dev "$link" up
}

# Brings the host to what an endpoint at ENDPOINT with the links LINK... needs, and changes nothing that already is so:
# the host's own settings, then the endpoint address as the host's own on its loopback device, which is no card, under a
# label of virtax's own that tells it from any address of the host's, then each link whose card is there. A link whose
# card is not there holds nothing up: it is said, and brought up when its card appears (endpoint_udev).
endpoint_up() {
    local endpoint="$1" mtu="$2" path value other link
    shift 2
    endpoint_settings | while read -r path value; do
        [ "$(cat "/proc/sys/$path")" = "$value" ] || endpoint_set "/proc/sys/$path" "$value"
    done
    endpoint_take_in "$@"
    for other in $(ip -o -4 addr show label lo:virtax | awk '{print $4}'); do
        [ "$other" = "$endpoint/32" ] || ip addr del "$other" dev lo label lo:virtax
    done
    ip -o -4 addr show label lo:virtax | awk '{print $4}' | grep -qx "$endpoint/32" ||
        ip addr add "$endpoint/32" dev lo label lo:virtax
    for link in "$@"; do
        if [ -e "/sys/class/net/$link" ]; then
            endpoint_link_up "$mtu" "$link"
        else
            echo "virtax-endpoint: the card of the link $link is not there; the link is brought up when it appears" >&2
        fi
    done
}

# What of an endpoint at ENDPOINT with the links LINK..., for a node reached at AT, the host is not, as the reasons a
# worker is changed: the endpoint address, a link, or how the host sends through its links; nothing when it is all
# so, and so again after a restart. ROOT is where the files that bring it back are.
endpoint_differs() {
    local root="$1" at="$2" endpoint="$3" mtu addresses link wrong path_value path value
    shift 3
    mtu=$(endpoint_carried "$at") || mtu=0
    addresses=$(ip -o -4 addr show label lo:virtax | awk '{print $4}')
    if [ "$addresses" != "$endpoint/32" ] ||
        ! grep -qxF "    endpoint_up $endpoint $mtu $*" "$root/usr/local/lib/virtax/virtax-endpoint" 2>/dev/null ||
        [ ! -e "$root/etc/systemd/system/virtax-endpoint.service" ] ||
        [ ! -e "$root/etc/systemd/system/multi-user.target.wants/virtax-endpoint.service" ]; then
        echo "the endpoint address"
    fi
    for link in "$@"; do
        wrong=0
        [ -e "/sys/class/net/$link" ] && [ "$(cat "/sys/class/net/$link/mtu")" -ge "$mtu" ] &&
            ip link show "$link" up | grep -q . || wrong=1
        for path_value in $(endpoint_settings "$link" | sed -n '2,$s/ /=/p'); do
            path=${path_value%=*} value=${path_value##*=}
            [ "$(cat "/proc/sys/$path" 2>/dev/null)" = "$value" ] &&
                grep -qx "$path = $value" "$root/etc/sysctl.d/60-virtax-endpoint.conf" 2>/dev/null || wrong=1
        done
        [ "$(cat /proc/sys/net/ipv4/conf/all/rp_filter)" = 0 ] || wrong=1
        grep -q "NAME==\"$link\"" "$root/etc/udev/rules.d/99-virtax-endpoint.rules" 2>/dev/null || wrong=1
        [ -z "$(endpoint_routes "$link")" ] || wrong=1
        [ "$wrong" = 0 ] || echo "the link $link"
    done
    for link in $(endpoint_links_marked "$root"); do
        case " $* " in
        *" $link "*) ;;
        *) echo "the link $link" ;;
        esac
    done
    if [ "$(cat /proc/sys/net/ipv4/fib_multipath_hash_policy)" != 1 ] ||
        ! grep -qx "net/ipv4/fib_multipath_hash_policy = 1" "$root/etc/sysctl.d/60-virtax-endpoint.conf" 2>/dev/null; then
        echo "how the host sends through its links"
    fi
}

# The unit that brings the host back to its endpoint at each start, before the host's own network is brought up, and
# again whenever the host's own settings are applied anew (systemd-sysctl), which would put the check of where a packet
# came from back on the links. It waits for no card: a link whose card comes later is brought up by endpoint_udev.
endpoint_unit() {
    cat <<'UNIT'
[Unit]
Description=Virtax: this host as an endpoint in a fabric
DefaultDependencies=no
After=systemd-sysctl.service
PartOf=systemd-sysctl.service
Before=network-pre.target virtax-speaker.service virtax-worker.service shutdown.target
Wants=network-pre.target
Conflicts=shutdown.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/local/lib/virtax/virtax-endpoint

[Install]
WantedBy=multi-user.target
UNIT
}

# The rules that bring each link up as its card appears, whenever that is, with the settings udev has already applied
# from /etc/sysctl.d. They are read last and match the card's final name, NAME, which is the link's: a card that udev
# renames as it appears (80-net-setup-link) has another name, the kernel's, until then.
endpoint_udev() {
    local link
    echo "# virtax: this host's endpoint in a fabric; written by virtax-install"
    for link in "$@"; do
        echo "ACTION==\"add\", SUBSYSTEM==\"net\", NAME==\"$link\", RUN+=\"/usr/local/lib/virtax/virtax-endpoint $link\""
    done
}

# What tells NetworkManager to leave the links alone: added to the host's own list of cards it leaves alone, never in
# its place.
endpoint_networkmanager() {
    local link list=""
    for link in "$@"; do
        list="$list;interface-name:$link"
    done
    printf '[keyfile]\nunmanaged-devices+=%s\n' "${list#;}"
}

# The speaker's unit: the worker's own program PROGRAM as the speaker, given the worker's configuration CONFIG, started
# once the host is as its endpoint needs and before the worker's unit WORKER, stopped after it and restarted with it.
# The installer's own paths when none is given; worker/try/rollout and worker/try/node write their units with this
# function too, with their own paths, so the speaker runs the same everywhere. It wants the endpoint's unit and starts
# after it, and does not require it: the endpoint's unit is made again whenever the host's settings are (PartOf
# systemd-sysctl.service), and a restart or a stop passed on through Requires would end every session with no drain.
# A speaker on a host that is not brought to its endpoint refuses to begin, by itself.
endpoint_speaker_unit() {
    local program="${1:-/usr/local/bin/virtax-worker}" config="${2:-/etc/virtax/worker.toml}"
    local worker="${3:-virtax-worker.service}"
    cat <<UNIT
[Unit]
Description=Virtax fabric speaker
Wants=virtax-endpoint.service
After=network-online.target virtax-endpoint.service
Wants=network-online.target
Before=$worker
PartOf=$worker

[Service]
Type=simple
Environment=VIRTAX_LOG=info
ExecStart=$program speaker --config $config
Restart=on-failure
RestartSec=2s

[Install]
WantedBy=multi-user.target
UNIT
}

# The links this host was last brought to as its endpoint's, one a line, as the marks that tell its network manager to
# leave them alone name them.
endpoint_links_marked() {
    local root="$1" mark
    for mark in "$root"/etc/systemd/network/05-virtax-endpoint-*.network; do
        [ -e "$mark" ] || continue
        mark=${mark##*/05-virtax-endpoint-}
        echo "${mark%.network}"
    done
}

# What of an endpoint is still on a host that has none, for a node's probe: the endpoint address, the speaker, or what
# brings the endpoint back at a start. ROOT is where the files are.
endpoint_left() {
    local root="$1"
    [ -z "$(ip -o -4 addr show label lo:virtax)" ] || echo "the endpoint address"
    [ ! -e "$root/etc/systemd/system/virtax-speaker.service" ] || echo "the speaker"
    if [ -e "$root/etc/systemd/system/virtax-endpoint.service" ] || [ -e "$root/usr/local/lib/virtax/virtax-endpoint" ] ||
        [ -e "$root/etc/sysctl.d/60-virtax-endpoint.conf" ] || [ -e "$root/etc/NetworkManager/conf.d/virtax-endpoint.conf" ] ||
        [ -e "$root/etc/udev/rules.d/99-virtax-endpoint.rules" ] ||
        [ -n "$(endpoint_links_marked "$root")" ]; then
        echo "what brings the endpoint back at a start"
    fi
}

# Takes the link LINK back from being one of the endpoint's: the mark that tells the host's network manager to leave it
# alone goes. The link is left up, as a card with nothing on it.
endpoint_take_back_link() {
    rm -f "$endpoint_root/etc/systemd/network/05-virtax-endpoint-$1.network"
    say "the link $1 is no longer one of the endpoint's"
}

# Takes a host that no longer has an endpoint back from it, under the drain the worker is changed under: the speaker
# stopped and its unit gone, the endpoint address taken off, and everything written for the endpoint removed, so that
# after the host's next start nothing of an endpoint is left. The links stay up with nothing on them, and what the other
# cards were given as their own check of a packet's way back stays. A host that never had one is left as it is.
take_back_endpoint() {
    local link address unit had=0
    for unit in virtax-speaker.service virtax-endpoint.service; do
        if [ -e "$endpoint_root/etc/systemd/system/$unit" ]; then
            systemctl disable --now "$unit" >/dev/null 2>&1 || true
            rm -f "$endpoint_root/etc/systemd/system/$unit"
            had=1
        fi
    done
    for link in $(endpoint_links_marked "$endpoint_root"); do
        endpoint_take_back_link "$link"
        had=1
    done
    for address in $(ip -o -4 addr show label lo:virtax | awk '{print $4}'); do
        ip addr del "$address" dev lo label lo:virtax
        had=1
    done
    for unit in /usr/local/lib/virtax/virtax-endpoint /etc/sysctl.d/60-virtax-endpoint.conf \
        /etc/NetworkManager/conf.d/virtax-endpoint.conf /etc/udev/rules.d/99-virtax-endpoint.rules; do
        if [ -e "$endpoint_root$unit" ]; then
            rm -f "$endpoint_root$unit"
            had=1
        fi
    done
    if [ "$had" -eq 1 ]; then
        systemctl daemon-reload
        say "the host is taken back from its endpoint in a fabric"
    fi
}

# Where the files that bring a host back to its endpoint are written: the host's own root, or a directory a test
# gives.
endpoint_root=${VIRTAX_ENDPOINT_ROOT:-}

# The functions the host's own start runs, as they stand.
endpoint_program_functions() {
    declare -f endpoint_settings endpoint_set endpoint_take_in endpoint_link_up endpoint_up
}

# The program the host runs at each start for an endpoint at ENDPOINT with links of MTU bytes at least, LINK...: the
# whole endpoint, or with a link's name the one link whose card has just appeared.
endpoint_program() {
    local endpoint="$1" mtu="$2"
    shift 2
    printf '#!/bin/bash\n# virtax: brings this host back to its endpoint in a fabric at each start; written by virtax-install\nset -euo pipefail\n'
    # The functions as they stand here, or as a dry run kept them before it put its own in their place.
    if [ -n "${endpoint_functions:-}" ]; then
        printf '%s\n' "$endpoint_functions"
    else
        endpoint_program_functions
    fi
    # shellcheck disable=SC2016 # expanded by the program
    printf 'if [ "$#" -eq 0 ]; then\n    endpoint_up %s %s %s\nelse\n    endpoint_link_up %s "$1"\nfi\n' \
        "$endpoint" "$mtu" "$*" "$mtu"
}

# Lets NetworkManager, when it runs, go of each link LINK... at once: it lets go of one card alone, with nothing else
# changed. systemd-networkd is never reloaded, since a reload applies whatever else of the host's waits to be applied: a
# link it configures was refused (endpoint_networkd), and its mark only keeps a later start from taking the link.
endpoint_release() {
    local link
    if pidof NetworkManager >/dev/null 2>&1; then
        for link in "$@"; do
            nmcli device set "$link" managed no
        done
    fi
}

# Brings this host to what the endpoint /etc/virtax/endpoint.env gives needs, before the speaker starts, so that it is
# so again after each start without the installer; a host that already is so is left as it is. Links in use are
# refused, and nothing else of the host's network is touched: no network manager is restarted or reloaded, and only one
# that lets go of one link alone is asked to; then no route of the host's own may go by a link.
ensure_endpoint() {
    local refused carried link unit marked=0
    # shellcheck source=/dev/null
    . "${endpoint_env:-$endpoint_root/etc/virtax/endpoint.env}"
    # shellcheck disable=SC2086 # the links are words
    refused=$(endpoint_refused "$VIRTAX_NODE_AT" "$VIRTAX_ENDPOINT" $VIRTAX_LINKS)
    if [ -n "$refused" ]; then
        echo "the host cannot be this worker's endpoint in a fabric, and nothing of its network is changed: $refused" >&2
        exit 1
    fi
    carried=$(endpoint_carried "$VIRTAX_NODE_AT")
    for link in $(endpoint_links_marked "$endpoint_root"); do
        case " $VIRTAX_LINKS " in
        *" $link "*) ;;
        *) endpoint_take_back_link "$link" ;;
        esac
    done
    # shellcheck disable=SC2086 # the links are words
    put_text "$endpoint_root/etc/sysctl.d/60-virtax-endpoint.conf" 0644 "$(endpoint_sysctl $VIRTAX_LINKS)"$'\n'
    for link in $VIRTAX_LINKS; do
        unit="$endpoint_root/etc/systemd/network/05-virtax-endpoint-$link.network"
        [ -e "$unit" ] || marked=1
        put_text "$unit" 0644 "[Match]"$'\n'"Name=$link"$'\n\n'"[Link]"$'\n'"Unmanaged=yes"$'\n'
    done
    if [ -d "$endpoint_root/etc/NetworkManager" ]; then
        # shellcheck disable=SC2086 # the links are words
        put_text "$endpoint_root/etc/NetworkManager/conf.d/virtax-endpoint.conf" 0644 "$(endpoint_networkmanager $VIRTAX_LINKS)"$'\n'
    fi
    if [ "$marked" -eq 1 ]; then
        # shellcheck disable=SC2086 # the links are words
        endpoint_release $VIRTAX_LINKS
    fi
    # shellcheck disable=SC2086 # the links are words
    put_text "$endpoint_root/usr/local/lib/virtax/virtax-endpoint" 0755 "$(endpoint_program "$VIRTAX_ENDPOINT" "$carried" $VIRTAX_LINKS)"$'\n'
    # shellcheck disable=SC2086 # the links are words
    put_text "$endpoint_root/etc/udev/rules.d/99-virtax-endpoint.rules" 0644 "$(endpoint_udev $VIRTAX_LINKS)"$'\n'
    unit=$(endpoint_unit)$'\n'
    if ! cmp -s <(printf '%s' "$unit") "$endpoint_root/etc/systemd/system/virtax-endpoint.service"; then
        put_text "$endpoint_root/etc/systemd/system/virtax-endpoint.service" 0644 "$unit"
        systemctl daemon-reload
    fi
    # The speaker's unit of an installed worker; `installer/try/endpoint up` brings a host to its endpoint alone, for
    # a speaker that is run another way (worker/try/rollout's), and writes none.
    if [ "${endpoint_speaker:-1}" = 1 ]; then
        unit=$(endpoint_speaker_unit)$'\n'
        if ! cmp -s <(printf '%s' "$unit") "$endpoint_root/etc/systemd/system/virtax-speaker.service"; then
            put_text "$endpoint_root/etc/systemd/system/virtax-speaker.service" 0644 "$unit"
            systemctl daemon-reload
            restart_speaker=1
        fi
    fi
    systemctl enable virtax-endpoint.service >/dev/null 2>&1
    # shellcheck disable=SC2086 # the links are words
    endpoint_up "$VIRTAX_ENDPOINT" "$carried" $VIRTAX_LINKS
    systemctl start virtax-endpoint.service
    for link in $VIRTAX_LINKS; do
        refused=$(endpoint_routes "$link" | head -n 3 | tr '\n' ';')
        if [ -n "$refused" ]; then
            echo "routes of the host's own still go by the link $link (${refused%;}): the speaker is not started" >&2
            exit 1
        fi
    done
    say "the host is as its endpoint $VIRTAX_ENDPOINT needs, on the links $VIRTAX_LINKS"
}

# A drained worker that still holds anything of a machine (a machine held still for a move another worker has not
# run yet, a region, a tap) is refused before anything on it is stopped or changed.
if [ "$role" = "worker" ] && [ "$drained" -eq 1 ]; then
    holds=$(worker_holds)
    if ! holds_nothing "$holds"; then
        echo "the worker is drained but still holds something of a machine; nothing on it is changed: $(tr '\n\t' '; ' <<<"$holds")" >&2
        exit 1
    fi
fi

# A worker the host module cannot be built on from the release's package, or a release without one, is refused before
# anything on it is changed.
if [ "$role" = worker ]; then
    kernel_new_enough "$(uname -r)" || exit 1
fi

# Check the exact release before installing files. virtax-install has
# already checked every host, including those that still need curl.
check_release() {
    fetch_sums
    fetch_verified "manifest.json" "$scratch/manifest.json"
    check_architecture "$(manifest_string linux_arch)" "$role" || exit 1
    if [ "$role" = worker ]; then check_worker_kernel; fi
}
checked=0
if command -v curl >/dev/null 2>&1; then
    check_release
    checked=1
fi

mkdir -p /etc/virtax /var/lib/virtax /usr/share/virtax
chmod 0700 /etc/virtax
ensure_packages
if [ "$checked" -eq 0 ]; then check_release; fi
install_server_bundle

if [ "$role" = "worker" ]; then
    put_text /etc/modules-load.d/virtax.conf 0644 $'virtax_host\n'
    if ! grep -q '^virtax_host ' /proc/modules; then
        /sbin/modprobe virtax_host
    fi
    if [ "$linux_arch" = x86_64 ]; then
        ensure_amd_avic
        ensure_intel_apicv
    fi
    ensure_bpffs
    install_guest_bundle
    if [ -s /etc/virtax/endpoint.env ]; then
        ensure_endpoint
    else
        take_back_endpoint
    fi
fi

if [ "$role" = "ingress" ]; then
    ensure_bpffs
fi

if [ -s /etc/virtax/single-node.env ]; then
    ensure_bpffs
    ensure_single_node
else
    take_back_single_node
fi

if [ "$daemon_reload" -eq 1 ]; then
    systemctl daemon-reload
fi

# Whether UNIT runs another program than FILE: its main process's program is not FILE's bytes. A run before, or another
# node's run on the same host, may have put FILE in place under it without starting it again.
runs_another() {
    local pid
    pid=$(systemctl show -p MainPID --value "$1" 2>/dev/null || true)
    [ -n "$pid" ] && [ "$pid" != 0 ] && [ -e "/proc/$pid/exe" ] && ! cmp -s "/proc/$pid/exe" "$2"
}

# Says that UNIT runs another program than FILE, and whether it does.
restarts_for_its_program() {
    if runs_another "$1" "$2"; then
        say "$1 runs another program than the release's $2"
        return 0
    fi
    return 1
}


ensure_service() {
    local unit=$1 should_restart=$2
    systemctl enable "$unit" >/dev/null
    if ! systemctl is-active --quiet "$unit"; then
        systemctl start "$unit"
        say "$unit started"
    elif [ "$should_restart" -eq 1 ]; then
        systemctl restart "$unit"
        say "$unit restarted"
    else
        say "$unit is already up to date"
    fi
}

# A service is started again by what it runs, not by whether this run changed its file: on a single node each node's
# run puts the ingress node's program in place for the network, and only the ingress node's run starts it again.
case "$role" in
control)
    if restarts_for_its_program virtax-control.service /usr/local/bin/virtax-control; then
        restart_control=1
    fi
    if restarts_for_its_program virtax-console.service /usr/local/bin/virtax-console; then
        restart_console=1
    fi
    ;;
worker)
    if restarts_for_its_program virtax-storage.service /usr/local/bin/virtax-worker; then
        restart_storage=1
        restart_worker=1
    fi
    if restarts_for_its_program virtax-worker.service /usr/local/bin/virtax-worker; then
        restart_worker=1
    fi
    if restarts_for_its_program virtax-speaker.service /usr/local/bin/virtax-worker; then
        restart_speaker=1
    fi
    ;;
ingress)
    if restarts_for_its_program virtax-ingress.service /usr/local/bin/virtax-ingress; then
        restart_ingress=1
    fi
    ;;
esac

case "$role" in
control)
    ensure_service virtax-control.service "$restart_control"
    ensure_service virtax-console.service "$restart_console"
    ;;
worker)
    systemctl enable virtax-storage.service virtax-worker.service >/dev/null
    if [ "$restart_storage" -eq 1 ]; then
        if systemctl is-active --quiet virtax-worker.service; then
            systemctl stop virtax-worker.service
        fi
        if [ "$drained" -eq 1 ] && [ "$vmm_changed" -eq 1 ]; then
            end_spare_vmms
        fi
        if systemctl is-active --quiet virtax-storage.service; then
            systemctl restart virtax-storage.service
        else
            systemctl start virtax-storage.service
        fi
        systemctl start virtax-worker.service
        say "virtax-storage and virtax-worker restarted"
    else
        ensure_service virtax-storage.service 0
        if [ "$drained" -eq 1 ] && [ "$vmm_changed" -eq 1 ]; then
            if systemctl is-active --quiet virtax-worker.service; then
                systemctl stop virtax-worker.service
            fi
            end_spare_vmms
            systemctl start virtax-worker.service
            say "virtax-worker restarted (refreshed spare VMMs)"
        else
            ensure_service virtax-worker.service "$restart_worker"
        fi
    fi
    # The speaker is one of the worker's programs: the same program, given the same configuration, so it is
    # changed when the worker is; a worker without an endpoint has none.
    if [ -s /etc/virtax/endpoint.env ]; then
        ensure_service virtax-speaker.service "$((restart_worker | restart_speaker))"
    fi
    programs_down=0
    ;;
ingress)
    ensure_service virtax-ingress.service "$restart_ingress"
    ;;
esac
