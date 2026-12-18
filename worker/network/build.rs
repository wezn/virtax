use std::path::{Path, PathBuf};
use std::process::Command;

struct Programs {
    directory: &'static str,
    name: &'static str,
}

const OBJECTS: [Programs; 3] = [
    Programs {
        directory: "../ebpf",
        name: "virtax-worker-ebpf",
    },
    Programs {
        directory: "../../ingress/ebpf",
        name: "virtax-ingress-ebpf",
    },
    Programs {
        directory: "../../ingress/ebpf/single-node",
        name: "virtax-single-node-ebpf",
    },
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out = PathBuf::from(std::env::var("OUT_DIR")?);
    println!("cargo::rerun-if-changed=maps/src");
    for programs in OBJECTS {
        build(&programs, &out)?;
    }
    Ok(())
}

fn build(programs: &Programs, out: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let crate_dir = Path::new(programs.directory);
    for watched in [
        "src",
        "Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
        ".cargo",
    ] {
        println!(
            "cargo::rerun-if-changed={}",
            crate_dir.join(watched).display()
        );
    }
    let target = out.join("target").join(programs.name);
    let mut cargo = Command::new("cargo");
    cargo
        .current_dir(crate_dir)
        .args(["build", "--release", "--target-dir"])
        .arg(&target)
        .env(
            "CARGO_ENCODED_RUSTFLAGS",
            "-Cdebuginfo=2\x1f-Clink-arg=--btf",
        );
    for inherited in [
        "RUSTUP_TOOLCHAIN",
        "RUSTC",
        "RUSTC_WRAPPER",
        "RUSTC_WORKSPACE_WRAPPER",
        "CARGO_TARGET_DIR",
        // The BPF crates need their own release profile. Splitting a program
        // into host-sized codegen units can leave calls with stack arguments
        // that the kernel's BPF calling convention does not support.
        "CARGO_PROFILE_RELEASE_CODEGEN_UNITS",
        "CARGO_PROFILE_RELEASE_LTO",
        "CARGO_PROFILE_RELEASE_OPT_LEVEL",
        "CARGO_PROFILE_RELEASE_PANIC",
    ] {
        cargo.env_remove(inherited);
    }
    let status = cargo.status()?;
    if !status.success() {
        return Err(format!("building {} failed: {status}", programs.name).into());
    }
    std::fs::copy(
        target
            .join("bpfel-unknown-none/release")
            .join(programs.name),
        out.join(programs.name),
    )?;
    Ok(())
}
