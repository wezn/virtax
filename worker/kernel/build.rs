use std::path::{Path, PathBuf};
use std::process::Command;

#[path = "src/externs.rs"]
mod externs;
#[path = "src/frames.rs"]
mod frames;

const MODULE: &str = "virtax_host";
/// What the module is built from beside host.c: the Makefile and compiler
/// script are those a package carries, so that the module is built one way.
const SOURCES: [&str; 6] = ["Makefile", "compiler", "Kbuild", "c", "zig-kernel", "zig.c"];
const HEADERS: &str = "VIRTAX_KERNEL_HEADERS";
/// Set to 1 by the module's test rigs only: the module is built with the
/// parameters its tests drive (`fail_writebacks`, `hold_writebacks`). Unset,
/// it has neither; a release never sets it.
const TEST_HOOKS: &str = "VIRTAX_MODULE_TEST_HOOKS";
/// The Zig whose zig.h is in zig-kernel: the C it writes out needs that
/// zig.h, so no other Zig writes it.
const ZIG_VERSION: &str = "0.17.1";
/// How the module's Zig is written out as C (`host.c`), as release/build-host-dkms
/// writes it too: the words of zig-as-c.
const ZIG_AS_C: &str = include_str!("zig-as-c");

fn zig_as_c() -> impl Iterator<Item = &'static str> {
    ZIG_AS_C
        .lines()
        .filter(|line| !line.starts_with('#'))
        .flat_map(str::split_whitespace)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ARM64 uses file-backed storage and RAM. The out-of-tree host module targets x86 only.
    if std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("aarch64") {
        return Ok(());
    }
    println!("cargo::rerun-if-env-changed={HEADERS}");
    println!("cargo::rerun-if-env-changed={TEST_HOOKS}");
    let hooks = match std::env::var_os(TEST_HOOKS) {
        None => false,
        Some(set) if set == "1" => true,
        Some(other) => {
            return Err(format!("{TEST_HOOKS} is 1 or unset, not {}", other.display()).into());
        }
    };
    let out = PathBuf::from(std::env::var("OUT_DIR")?).join("module");
    std::fs::create_dir_all(&out)?;
    println!("cargo::rerun-if-changed=src/frames.rs");
    println!("cargo::rerun-if-changed=src/externs.rs");
    println!("cargo::rerun-if-changed=zig");
    println!("cargo::rerun-if-changed=zig-as-c");
    for source in SOURCES {
        println!("cargo::rerun-if-changed={source}");
        copy(Path::new(source), &out.join(source))?;
    }
    for stale in ["zig.o", ".zig.o.cmd", "host.c"] {
        match std::fs::remove_file(out.join(stale)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    let zig = Command::new("zig").arg("version").output()?;
    let version = String::from_utf8(zig.stdout)?;
    if !zig.status.success() || version.trim() != ZIG_VERSION {
        return Err(format!(
            "zig-kernel/zig.h is the one of zig {ZIG_VERSION}, and the zig here is {}: {MODULE}'s Zig is written out as C only by zig {ZIG_VERSION}",
            if zig.status.success() { version.trim() } else { "none that says its version" }
        )
        .into());
    }
    let written = Command::new("zig")
        .args(zig_as_c())
        .arg(format!("-femit-bin={}", out.join("host.c").display()))
        .arg("zig/host.zig")
        .status()?;
    if !written.success() {
        return Err(format!("zig did not write {MODULE}'s Zig out as C: {written}").into());
    }
    let host_c = std::fs::read_to_string(out.join("host.c"))?;
    let header = std::fs::read_to_string(out.join("c/virtax.h"))?;
    let crossing = externs::compare(&host_c, &header).map_err(|mismatches| {
        format!(
            "the functions between {MODULE}'s Zig and its C do not match: {}",
            mismatches
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        )
    })?;
    std::fs::write(
        out.join("externs"),
        format!(
            "{crossing} functions between {MODULE}'s Zig and its C, each as c/virtax.h has it\n"
        ),
    )?;
    let headers = headers()?;
    for built in [
        "include/config/kernel.release",
        "include/config/auto.conf",
        "Module.symvers",
    ] {
        println!("cargo::rerun-if-changed={}", headers.join(built).display());
    }
    // The Makefile chooses the kernel's own compiler (compiler) and reads the
    // test hooks only from its command line, so the builder's environment
    // cannot set them: empty unless the rig asked for them.
    let status = Command::new("make")
        .arg("-C")
        .arg(&out)
        .arg(format!("KERNELDIR={}", headers.display()))
        .arg(format!(
            "VIRTAX_TEST_HOOKS={}",
            if hooks { "y" } else { "" }
        ))
        .arg("modules")
        .status()?;
    if !status.success() {
        return Err(format!(
            "building {MODULE} against {} failed: {status}",
            headers.display()
        )
        .into());
    }
    let module = out.join(format!("{MODULE}.ko"));
    if !module.exists() {
        return Err(format!("{} was not built", module.display()).into());
    }
    // Every build reads the frames of the module it made, and fails on one
    // larger than the kernels' mark or one it cannot read (src/frames.rs);
    // what it read is said in `frames` beside the module.
    let read = frames::read(&disassembled(&module, &objdumps(&headers)?)?)
        .map_err(|unreadable| format!("{}: {unreadable}", module.display()))?;
    let said = format!(
        "{MODULE}.ko: {} functions read, {} with a frame, {} of them moving the stack pointer, largest {}\n",
        read.functions,
        read.taken.len(),
        read.moving,
        read.largest()
            .map_or("none".to_owned(), |(name, bytes)| format!("{name} {bytes}"))
    );
    let mut every = read.taken.clone();
    every.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let listed: String = every
        .iter()
        .map(|(name, bytes)| format!("{bytes} {name}\n"))
        .collect();
    std::fs::write(out.join("frames"), format!("{said}{listed}"))?;
    let larger = read.larger();
    if !larger.is_empty() {
        return Err(format!(
            "{} has functions whose stack frame is larger than {} bytes: {}",
            module.display(),
            frames::MOST_FRAME,
            larger
                .iter()
                .map(|(name, bytes)| format!("{name} {bytes}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
        .into());
    }
    Ok(())
}

/// The disassembly of `module`, by the first of `objdumps` that is here.
fn disassembled(module: &Path, objdumps: &[String]) -> Result<String, Box<dyn std::error::Error>> {
    let output = objdumps
        .iter()
        .find_map(|tool| {
            Command::new(tool)
                .args(["-d", "--no-show-raw-insn"])
                .arg(module)
                .output()
                .ok()
                .filter(|output| output.status.success())
        })
        .ok_or_else(|| {
            format!(
                "no objdump here reads the module's frames ({})",
                objdumps.join(" or ")
            )
        })?;
    Ok(String::from_utf8(output.stdout)?)
}

/// The objdumps that read the code of the compiler that built the kernel at
/// `headers`, the one of its own version first.
fn objdumps(headers: &Path) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let config =
        std::fs::read_to_string(headers.join("include/config/auto.conf")).map_err(|error| {
            format!(
                "{} has no include/config/auto.conf: {error}",
                headers.display()
            )
        })?;
    let value = |key: &str| {
        config
            .lines()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
            .map(|value| value.trim_matches('"').to_owned())
    };
    if value("CONFIG_CC_IS_CLANG").as_deref() != Some("y") {
        return Ok(vec!["objdump".to_owned()]);
    }
    let major = value("CONFIG_CLANG_VERSION")
        .and_then(|number| number.parse::<u32>().ok())
        .map(|number| number / 10000)
        .ok_or_else(|| format!("{} says no CONFIG_CLANG_VERSION", headers.display()))?;
    Ok(vec![
        format!("llvm-objdump-{major}"),
        "llvm-objdump".to_owned(),
        "objdump".to_owned(),
    ])
}

fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    if !from.is_dir() {
        return std::fs::copy(from, to).map(drop);
    }
    if to.exists() {
        std::fs::remove_dir_all(to)?;
    }
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        copy(&entry.path(), &to.join(entry.file_name()))?;
    }
    Ok(())
}

fn headers() -> Result<PathBuf, Box<dyn std::error::Error>> {
    if let Some(chosen) = std::env::var_os(HEADERS) {
        return Ok(PathBuf::from(chosen));
    }
    let running = std::fs::read_to_string("/proc/sys/kernel/osrelease")?;
    let modules = Path::new("/lib/modules");
    let own = modules.join(running.trim()).join("build");
    if own.exists() {
        return Ok(own);
    }
    let mut installed: Vec<PathBuf> = std::fs::read_dir(modules)?
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("build"))
        .filter(|build| build.exists())
        .collect();
    installed.sort();
    installed.pop().ok_or_else(|| {
        format!(
            "no kernel headers under {}; set {HEADERS}",
            modules.display()
        )
        .into()
    })
}
