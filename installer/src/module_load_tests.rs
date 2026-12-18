//! install-node.sh's two ways of installing the host module, run with
//! stand-ins that behave as a host does: modprobe resolves virtax_host to
//! DKMS's module (updates/) before extra/'s and loads that one, insmod loads
//! the file it is given, and srcversion follows a file's bytes.

use std::path::{Path, PathBuf};
use std::process::Command;

use tempfile::TempDir;

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");
const NOTHING_HELD: &str = "held\\t\\nregions\\t0\\ntaps\\t\\n";
const KERNEL: &str = "7.0.0-44-generic";
const SOURCE: &str = "5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5ce5c";
const OTHER: &str = "07e707e707e707e707e707e707e707e707e707e707e707e707e707e707e707e7";

fn install_node_function(name: &str) -> &'static str {
    let start = INSTALL_NODE
        .find(&format!("\n{name}() {{"))
        .unwrap_or_else(|| panic!("install-node.sh has {name}"))
        + 1;
    let end = start
        + INSTALL_NODE[start..]
            .find("\n}\n")
            .unwrap_or_else(|| panic!("{name} ends"))
        + 3;
    &INSTALL_NODE[start..end]
}

fn sha256(text: &str) -> String {
    crate::up::sha256_hex(text)
}

/// A host, as the run finds it. A module file is its bytes, short text here.
#[derive(Clone, Copy)]
struct Host {
    /// Something the package's install restarts loads the module it just built, as systemd-modules-load does when a
    /// package of Fedora's transaction restarts it.
    loads_on_install: bool,
    /// extra/virtax_host.ko, a module a release before 0.1.11 built ahead of
    /// time and installed.
    extra: Option<&'static str>,
    /// DKMS's module in updates/dkms, and the source it says.
    dkms: Option<(&'static str, &'static str)>,
    /// The bytes of the module loaded.
    loaded: Option<&'static str>,
    /// A line of the record a release before 0.1.11 kept: a file's bytes and
    /// their source.
    recorded: Option<(&'static str, &'static str)>,
    /// virtax-host-dkms is installed, at this version and status.
    package: Option<(&'static str, &'static str)>,
    /// DKMS has a module of the package installed for another kernel too.
    other_kernel: bool,
    /// dkms remove and apt-get purge do take DKMS's module away.
    removal_works: bool,
    /// modprobe loads what it resolves to; or it fails.
    modprobe_works: bool,
    /// The package's build fails (apt-get install of the .deb).
    build_fails: bool,
    /// apt-get purge removes the module's files and then fails.
    purge_fails: bool,
    /// Asked again once the worker's programs are stopped, the loaded module
    /// holds a memory layer (an undrain between the wait and the stop).
    holds_after_stop: bool,
    /// rmmod cannot unload the module.
    rmmod_fails: bool,
    /// What apt says, asked first (-s), installing the package would do.
    plan: Option<&'static str>,
}

const BARE: Host = Host {
    extra: None,
    dkms: None,
    loaded: None,
    recorded: None,
    package: None,
    other_kernel: false,
    removal_works: true,
    modprobe_works: true,
    build_fails: false,
    purge_fails: false,
    holds_after_stop: false,
    rmmod_fails: false,
    plan: None,
    loads_on_install: false,
};

/// What a run came to.
struct Ran {
    ok: bool,
    calls: Vec<String>,
    /// The bytes of the module loaded after the run.
    loaded: Option<String>,
    /// DKMS still keeps the earlier module it found in extra/, to put back.
    original_kept: bool,
    extra: Option<String>,
    dkms_left: bool,
    /// The worker's program and unit after the run (both "old" before it).
    programs: (String, String),
    said: String,
}

impl Ran {
    fn changed(&self) -> Vec<&str> {
        self.calls
            .iter()
            .map(String::as_str)
            .filter(|call| !call.starts_with("depmod "))
            .collect()
    }

    fn unloaded(&self) -> bool {
        self.calls.iter().any(|call| call.starts_with("rmmod "))
    }
}

/// Runs install_package_module on `host`, the package's build making DKMS's
/// module `rebuilt` of source SOURCE, the release's.
fn package(host: Host) -> Ran {
    package_then(host, "")
}

/// As [`package`], then `then`, as the rest of a run would go on.
fn package_then(host: Host, then: &str) -> Ran {
    let dir = TempDir::new().expect("temp dir");
    let path = |name: &str| dir.path().join(name);
    let bin = path("bin");
    for made in ["bin", "programs", "updates/dkms", "modules-of-kernel"] {
        std::fs::create_dir_all(path(made)).expect("a directory");
    }
    let write = |name: &str, text: &str| std::fs::write(path(name), text).expect("a file");
    write("auto.conf", "CONFIG_CC_IS_GCC=y\n");
    write("programs/virtax-worker", "old");
    write("programs/virtax-worker.service", "old");
    if let Some(bytes) = host.extra {
        write("extra.ko", bytes);
        // DKMS, installing its own, keeps the file it found as the original.
        std::fs::create_dir_all(path("original_module/x86_64")).expect("DKMS's original");
        write("original_module/x86_64/virtax_host.ko", bytes);
    }
    let dkms_file = path("updates/dkms/virtax_host.ko");
    let mut status = String::new();
    if let Some((bytes, source)) = host.dkms {
        write("updates/dkms/virtax_host.ko", bytes);
        write("updates/dkms/virtax_host.ko.source", source);
        status.push_str(&format!("virtax-host/0.1.9, {KERNEL}, x86_64: installed\n"));
    }
    if host.other_kernel {
        status.push_str("virtax-host/0.1.9, 6.17.0-42-generic, x86_64: installed\n");
    }
    write("dkms-status", &status);
    if let Some(bytes) = host.loaded {
        write("modules", "virtax_host 1 0 - Live 0x0\n");
        write("srcversion", &format!("SV-{bytes}\n"));
    } else {
        write("modules", "");
    }
    if let Some((bytes, source)) = host.recorded {
        write("sources", &format!("{} {source} {KERNEL}\n", sha256(bytes)));
    }
    if let Some((version, state)) = host.package {
        write("package", "");
        write("dpkg-version", version);
        write("dpkg-status", state);
    }
    if let Some(plan) = host.plan {
        write("plan", plan);
    }
    let calls = path("calls").display().to_string();
    let d = dir.path().display().to_string();
    let dkms = dkms_file.display().to_string();
    let resolve = format!(
        "resolve() {{ if [ -f {dkms} ]; then echo {dkms}; elif [ -f {d}/extra.ko ]; then echo {d}/extra.ko; else return 1; fi; }}\n"
    );
    let load = format!(
        "printf 'virtax_host 1 0 - Live 0x0\\n' > {d}/modules; printf 'SV-%s\\n' \"$(cat \"$1\")\" > {d}/srcversion\n"
    );
    let removal = if host.removal_works {
        format!("rm -f {dkms} {d}/package; : > {d}/dkms-status\n")
    } else {
        String::new()
    };
    let stubs = [
        (
            "modinfo",
            format!(
                "{resolve}case \"$1\" in\n\
                 -k) shift 2; resolve ;;\n\
                 -n) resolve ;;\n\
                 -F) case \"$2\" in\n\
                     srcversion) [ -f \"$3\" ] && printf 'SV-%s\\n' \"$(cat \"$3\")\" ;;\n\
                     virtax_source) cat \"$3.source\" 2>/dev/null; true ;;\n\
                     vermagic) echo {KERNEL} ;;\n\
                     *) ;;\n\
                     esac ;;\n\
                 esac\n"
            ),
        ),
        ("uname", format!("echo {KERNEL}\n")),
        ("systemctl", format!("echo \"systemctl $*\" >> {calls}\n")),
        ("depmod", format!("echo \"depmod $*\" >> {calls}\n")),
        (
            "rmmod",
            format!(
                "echo \"rmmod $*\" >> {calls}\n{}: > {d}/modules; rm -f {d}/srcversion\n",
                if host.rmmod_fails { "exit 1\n" } else { "" }
            ),
        ),
        (
            "modprobe",
            format!(
                "{resolve}file=$(resolve) || exit 1\necho \"modprobe $* $(cat \"$file\")\" >> {calls}\n{}set -- \"$file\"\n{load}",
                if host.modprobe_works { "" } else { "exit 1\n" }
            ),
        ),
        (
            "insmod",
            format!("echo \"insmod $(cat \"$1\")\" >> {calls}\n{load}"),
        ),
        (
            "dkms",
            format!(
                "case \"$1\" in\n\
                 status) cat {d}/dkms-status ;;\n\
                 remove) echo \"dkms $*\" >> {calls}; {removal} ;;\n\
                 *) echo \"dkms $*\" >> {calls} ;;\n\
                 esac\n"
            ),
        ),
        (
            "dpkg-query",
            format!(
                "case \"$*\" in\n\
                 *Version*) cat {d}/dpkg-version 2>/dev/null || exit 1 ;;\n\
                 *Status*) cat {d}/dpkg-status 2>/dev/null || exit 1 ;;\n\
                 esac\n"
            ),
        ),
        ("dpkg-deb", "echo 0.2.0\n".to_owned()),
        (
            "apt-get",
            format!(
                "echo \"apt-get $*\" >> {calls}\n\
                 case \"$*\" in\n\
                 \"-s \"* | *\" -s \"*) cat {d}/plan 2>/dev/null || true ;;\n\
                 *purge*) {removal} {} ;;\n\
                 *install*.deb*) {} printf 'rebuilt' > {dkms}; printf '{SOURCE}' > {dkms}.source; echo 0.2.0 > {d}/dpkg-version; echo 'install ok installed' > {d}/dpkg-status; : > {d}/package; {} ;;\n\
                 esac\n",
                if host.purge_fails { "exit 100;" } else { "" },
                if host.build_fails {
                    format!(
                        "echo 0.2.0 > {d}/dpkg-version; echo 'install ok half-configured' > {d}/dpkg-status; exit 100;"
                    )
                } else {
                    String::new()
                },
                if host.loads_on_install {
                    format!(
                        "printf 'virtax_host 1 0 - Live 0x0\\n' > {d}/modules; printf 'SV-rebuilt\\n' > {d}/srcversion"
                    )
                } else {
                    String::from(":")
                }
            ),
        ),
    ];
    for (name, body) in stubs {
        crate::stubs::executable(&bin.join(name), &format!("#!/bin/sh\n{body}"));
    }
    // dpkg answers -s from the package's being here, and --configure ends
    // the package's install.
    crate::stubs::executable(
        &bin.join("dpkg"),
        &format!(
            "#!/bin/sh\ncase \"$1\" in\n-s) [ -e {d}/package ] ;;\n--configure) echo \"dpkg $*\" >> {calls}; echo 'install ok installed' > {d}/dpkg-status ;;\nesac\n"
        ),
    );
    let here = |text: &str| {
        text.replace("/sbin/", "")
            .replace(
                "/lib/modules/$running/extra/virtax_host.ko",
                &format!("{d}/extra.ko"),
            )
            .replace(
                "/lib/modules/$(uname -r)/extra/virtax_host.ko",
                &format!("{d}/extra.ko"),
            )
            .replace(
                "/lib/modules/$1/extra/virtax_host.ko",
                &format!("{d}/extra.ko"),
            )
            .replace(
                "/var/lib/dkms/virtax-host/original_module/$1",
                &format!("{d}/original_module"),
            )
            .replace(
                "/lib/modules/$running/build/include/config/auto.conf",
                &format!("{d}/auto.conf"),
            )
            .replace("/lib/modules/$kernel", &format!("{d}/modules-of-kernel"))
            .replace("/proc/modules", &format!("{d}/modules"))
            .replace(
                "/sys/module/virtax_host/srcversion",
                &format!("{d}/srcversion"),
            )
            .replace(
                "/sys/module/virtax_host/parameters/abi",
                &format!("{d}/abi"),
            )
            .replace(
                "/etc/modules-load.d/virtax.conf",
                &format!("{d}/virtax.conf"),
            )
    };
    let functions = [
        "holds_nothing",
        "end_spare_vmms",
        "keep_worker_programs",
        "put_back_worker_programs",
        "put_whole",
        "put_text",
        "swap_put_back",
        "loaded_module_source",
        "module_kept_for_source",
        "module_swap_holds",
        "module_swap_refused",
        "loaded_module_is",
        "keep_loaded_module",
        "drop_prebuilt_module",
        "package_plan_others",
        "apt_get",
        "packaging",
        "side_upgrades",
        "no_side_upgrade",
        "module_package_for_host",
        "install_module_rpm",
        "rpm_plan_others",
        "install_package_module",
    ]
    .map(|name| here(install_node_function(name)))
    .join("\n");
    let holds = if host.holds_after_stop {
        "0 1 0"
    } else {
        "0 0 0"
    };
    let script = format!(
        "set -euo pipefail\nversion=r2\nscratch='{d}'\nmodule_sources='{d}/sources'\nrestart_storage=0\nrestart_worker=0\ndaemon_reload=0\nswap_armed=0\nswap_old_file=''\nswap_new_loaded=0\nprograms_down=0\napt_lock_wait=300\napt_lock_again=0\nexec 4>&1\nsay() {{ echo \"$*\" >&2; }}\nfetch_verified() {{ : > \"$2\"; }}\nmodule_compiler_package() {{ :; }}\nworker_holds() {{ printf '{NOTHING_HELD}'; }}\nmodule_holds() {{ echo '{holds}'; }}\nvmms_left() {{ return 1; }}\nworker_program_files() {{ printf '%s\\n' \"$scratch/programs/virtax-worker\" \"$scratch/programs/virtax-worker.service\"; }}\n{functions}\ntrap swap_put_back EXIT\ninstall_package_module virtax-host-dkms_0.2.0_all.deb {SOURCE}\n{then}\nswap_armed=0\nprograms_down=0\n"
    );
    let output = Command::new("bash")
        .arg("-c")
        .arg(script)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("bash runs");
    let read = |file: PathBuf| std::fs::read_to_string(file).ok();
    Ran {
        ok: output.status.success(),
        calls: read(path("calls"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect(),
        loaded: read(path("srcversion"))
            .map(|said| said.trim().trim_start_matches("SV-").to_owned()),
        extra: read(path("extra.ko")),
        dkms_left: Path::new(&dkms_file).exists(),
        original_kept: path("original_module").exists(),
        programs: (
            read(path("programs/virtax-worker")).unwrap_or_default(),
            read(path("programs/virtax-worker.service")).unwrap_or_default(),
        ),
        said: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

#[test]
fn the_package_path_decides_the_keep_before_the_package_replaces_the_file() {
    let ran = package(Host {
        dkms: Some(("built", SOURCE)),
        loaded: Some("built"),
        package: Some(("0.1.9", "install ok installed")),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert!(
        ran.calls
            .iter()
            .any(|call| call.starts_with("apt-get install") && call.ends_with(".deb")),
        "{:?}",
        ran.calls
    );
    assert!(
        !ran.unloaded(),
        "the module loaded, of the release's source, stays though DKMS's file is another's now: {:?}",
        ran.calls
    );
    assert_eq!(ran.loaded.as_deref(), Some("built"));
}

#[test]
fn a_failed_build_leaves_the_module_loaded_and_says_so() {
    let ran = package(Host {
        extra: Some("old"),
        loaded: Some("old"),
        recorded: Some(("old", OTHER)),
        build_fails: true,
        ..BARE
    });
    assert!(!ran.ok);
    assert!(ran.said.contains("could not be built"), "{}", ran.said);
    assert!(!ran.unloaded(), "{:?}", ran.calls);
    assert_eq!(ran.loaded.as_deref(), Some("old"));
}

#[test]
fn a_half_configured_package_is_configured_again() {
    let ran = package(Host {
        dkms: Some(("rebuilt", SOURCE)),
        package: Some(("0.2.0", "install ok half-configured")),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert!(
        ran.calls
            .contains(&"dpkg --configure virtax-host-dkms".to_owned()),
        "{:?}",
        ran.calls
    );
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
}

#[test]
fn a_module_dkms_built_that_does_not_load_puts_the_very_file_before_back() {
    let ran = package(Host {
        extra: Some("old"),
        loaded: Some("old"),
        recorded: Some(("old", OTHER)),
        modprobe_works: false,
        ..BARE
    });
    assert!(!ran.ok);
    assert!(
        ran.calls.contains(&"insmod old".to_owned()),
        "{:?}",
        ran.calls
    );
    assert_eq!(ran.loaded.as_deref(), Some("old"));
    assert!(
        ran.said.contains("the host module before is loaded again"),
        "{}",
        ran.said
    );
}

#[test]
fn dkms_s_module_takes_the_place_of_a_module_built_ahead_of_time() {
    let ran = package(Host {
        extra: Some("old"),
        recorded: Some(("old", OTHER)),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert!(ran.extra.is_none(), "extra/'s module is gone");
    assert!(
        !ran.original_kept,
        "DKMS keeps no copy of it to put back when its own is uninstalled"
    );
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
}

#[test]
fn a_package_swap_refused_after_the_stop_leaves_the_earlier_releases_module_on_disk() {
    let ran = package(Host {
        extra: Some("old"),
        loaded: Some("old"),
        recorded: Some(("old", OTHER)),
        holds_after_stop: true,
        ..BARE
    });
    assert!(!ran.ok, "the run is refused");
    assert_eq!(ran.extra.as_deref(), Some("old"), "extra/ is as it was");
    assert!(!ran.unloaded(), "{:?}", ran.calls);
    assert_eq!(ran.loaded.as_deref(), Some("old"));
}

#[test]
fn a_module_dkms_kept_that_is_not_ours_stays_where_dkms_kept_it() {
    let ran = package(Host {
        extra: Some("a distribution's own"),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert!(ran.original_kept, "{}", ran.said);
    assert!(
        ran.said
            .contains("the module DKMS kept there is not one of virtax's releases"),
        "{}",
        ran.said
    );
}

#[test]
fn a_module_an_earlier_release_built_ahead_of_time_is_another_source_though_it_recorded_the_releases()
 {
    // A worker of 0.1.10 on a kernel that release built the module for: the
    // module is in extra/, loaded, and that release recorded the very source
    // the package of this one is of. It counts as another (it says no source
    // itself): the package is installed, DKMS builds the module, extra/'s and
    // DKMS's kept copy of it go, and DKMS's module is loaded in its place.
    let ran = package(Host {
        extra: Some("old"),
        loaded: Some("old"),
        recorded: Some(("old", SOURCE)),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert!(
        ran.calls
            .iter()
            .any(|call| call.starts_with("apt-get install") && call.ends_with(".deb")),
        "{:?}",
        ran.calls
    );
    assert!(ran.unloaded(), "{:?}", ran.calls);
    assert!(ran.extra.is_none(), "extra/'s module is gone");
    assert!(!ran.original_kept, "and so is DKMS's kept copy of it");
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
    assert!(
        ran.said.contains(&format!("source {SOURCE}")),
        "{}",
        ran.said
    );
}

#[test]
fn dkms_s_module_of_another_source_is_swapped_with_the_spare_vmms_ended_first_and_loaded_at_once() {
    let ran = package(Host {
        dkms: Some(("built", OTHER)),
        loaded: Some("built"),
        package: Some(("0.1.9", "install ok installed")),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    let after_build: Vec<&str> = ran
        .changed()
        .into_iter()
        .skip_while(|call| !(call.ends_with(".deb") && call.contains(" install -y ")))
        .skip(1)
        .collect();
    assert_eq!(
        after_build,
        vec![
            "systemctl stop virtax-worker.service virtax-storage.service",
            "systemctl kill --kill-who=all --signal=SIGTERM virtax-worker.service",
            "rmmod virtax_host",
            "modprobe virtax_host rebuilt",
        ]
    );
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
}

#[test]
fn a_host_module_that_cannot_be_unloaded_leaves_the_worker_running_as_it_was() {
    let ran = package(Host {
        extra: Some("old"),
        loaded: Some("old"),
        rmmod_fails: true,
        ..BARE
    });
    assert!(!ran.ok, "the run stops");
    assert!(
        ran.said.contains("could not be unloaded to be replaced"),
        "{}",
        ran.said
    );
    assert_eq!(ran.loaded.as_deref(), Some("old"));
    assert_eq!(ran.extra.as_deref(), Some("old"), "extra/ is as it was");
    assert_eq!(
        ran.calls.last().map(String::as_str),
        Some("systemctl start virtax-storage.service virtax-worker.service")
    );
}

#[test]
fn a_failure_before_the_workers_programs_are_installed_puts_the_module_and_the_programs_before_back()
 {
    let ran = package_then(
        Host {
            dkms: Some(("built", OTHER)),
            loaded: Some("built"),
            package: Some(("0.1.9", "install ok installed")),
            ..BARE
        },
        "printf new > \"$scratch/programs/virtax-worker\"; printf new > \"$scratch/programs/virtax-worker.service\"; false",
    );
    assert!(!ran.ok, "the run stops");
    assert_eq!(
        ran.programs,
        ("old".to_owned(), "old".to_owned()),
        "the worker's program and unit before are put back"
    );
    let after_load: Vec<&str> = ran
        .changed()
        .into_iter()
        .skip_while(|call| !call.starts_with("modprobe "))
        .collect();
    assert_eq!(
        after_load,
        vec![
            "modprobe virtax_host rebuilt",
            "rmmod virtax_host",
            "insmod built",
            "systemctl daemon-reload",
            "systemctl start virtax-storage.service virtax-worker.service",
        ],
        "the new module is unloaded and the very file before loaded before the programs start"
    );
    assert_eq!(ran.loaded.as_deref(), Some("built"));
    assert!(
        ran.said.contains("the host module before is loaded again"),
        "{}",
        ran.said
    );
}

#[test]
fn a_loaded_module_whose_file_cannot_be_told_is_not_swapped_and_nothing_is_changed() {
    let ran = package(Host {
        dkms: Some(("built", OTHER)),
        loaded: Some("something else"),
        package: Some(("0.1.9", "install ok installed")),
        ..BARE
    });
    assert!(!ran.ok);
    assert!(ran.calls.is_empty(), "{:?}", ran.calls);
    assert!(
        ran.said.contains("nothing on the worker is changed"),
        "{}",
        ran.said
    );
    assert!(ran.dkms_left);
}

#[test]
fn a_host_with_a_higher_dated_package_takes_the_releases_package() {
    let ran = package(Host {
        dkms: Some(("dated", OTHER)),
        loaded: Some("dated"),
        package: Some(("0.0.0~20261216.gdb57f30c056f", "install ok installed")),
        plan: Some(
            "The following packages will be DOWNGRADED:\n  virtax-host-dkms\n0 upgraded, 0 newly installed, 1 downgraded, 0 to remove and 0 not upgraded.\n",
        ),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert!(
        ran.calls
            .iter()
            .any(|call| call.contains(" -s ") && call.contains("--allow-downgrades")),
        "{:?}",
        ran.calls
    );
    assert!(
        ran.calls
            .iter()
            .any(|call| call.contains("install -y") && call.contains("--allow-downgrades")),
        "{:?}",
        ran.calls
    );
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
}

#[test]
fn a_host_with_a_higher_dated_package_takes_the_releases_package_by_apt_3s_plan_too() {
    let ran = package(Host {
        dkms: Some(("dated", OTHER)),
        loaded: Some("dated"),
        package: Some(("0.0.0~20261216.gdb57f30c056f", "install ok installed")),
        plan: Some(
            "Installing:\n  dkms\nDowngrading:\n  virtax-host-dkms\n\nSummary:\n  Upgrading: 0, Installing: 1, Removing: 0, Not Upgrading: 0\n  Downgrading: 1\n",
        ),
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
}

#[test]
fn a_held_package_is_said_held_with_how_to_release_it_and_nothing_changes() {
    for plan in [
        "The following held packages will be changed:\n  virtax-host-dkms\nThe following packages will be DOWNGRADED:\n  virtax-host-dkms\n",
        "Changing held packages:\n  virtax-host-dkms\nDowngrading:\n  virtax-host-dkms\n",
    ] {
        let ran = package(Host {
            dkms: Some(("dated", OTHER)),
            loaded: Some("dated"),
            package: Some(("0.0.0~20261216.gdb57f30c056f", "install ok installed")),
            plan: Some(plan),
            ..BARE
        });
        assert!(!ran.ok, "{plan}");
        assert!(
            ran.said.contains("held on this host (virtax-host-dkms)")
                && ran.said.contains("apt-mark unhold virtax-host-dkms"),
            "{}",
            ran.said
        );
        assert!(
            !ran.calls.iter().any(|call| call.contains("install -y")),
            "{:?}",
            ran.calls
        );
        assert_eq!(ran.loaded.as_deref(), Some("dated"));
    }
}

#[test]
fn a_package_install_that_would_downgrade_or_remove_another_package_changes_nothing() {
    for plan in [
        "The following packages will be DOWNGRADED:\n  dkms virtax-host-dkms\n",
        "The following packages will be REMOVED:\n  gcc-13\nThe following packages will be DOWNGRADED:\n  virtax-host-dkms\n",
        // apt 3's (Debian 13, Ubuntu 25.04 and later).
        "Downgrading:\n  dkms virtax-host-dkms\n",
        "REMOVING:\n  gcc-13\nDowngrading:\n  virtax-host-dkms\n",
    ] {
        let ran = package(Host {
            dkms: Some(("dated", OTHER)),
            loaded: Some("dated"),
            package: Some(("0.0.0~20261216.gdb57f30c056f", "install ok installed")),
            plan: Some(plan),
            ..BARE
        });
        assert!(!ran.ok, "{plan}");
        assert!(
            ran.said
                .contains("would downgrade or remove other packages too"),
            "{}",
            ran.said
        );
        assert!(
            !ran.calls.iter().any(|call| call.contains("install -y")),
            "{:?}",
            ran.calls
        );
        assert_eq!(ran.loaded.as_deref(), Some("dated"));
    }
}

#[test]
fn a_module_loaded_while_its_package_installs_is_the_new_one_and_nothing_is_swapped() {
    let ran = package(Host {
        loads_on_install: true,
        ..BARE
    });
    assert!(ran.ok, "{}", ran.said);
    assert_eq!(ran.loaded.as_deref(), Some("rebuilt"));
    assert!(
        !ran.said.contains("stopping worker services"),
        "no swap of a module that was not loaded before: {}",
        ran.said
    );
    assert!(
        !ran.changed()
            .iter()
            .any(|call| call.starts_with("rmmod") || call.starts_with("systemctl stop")),
        "{:?}",
        ran.changed()
    );
}
