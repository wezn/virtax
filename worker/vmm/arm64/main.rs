#[cfg(not(target_arch = "aarch64"))]
fn main() {
    eprintln!("Requires an ARM64 Linux KVM host");
    std::process::exit(1)
}

#[cfg(target_arch = "aarch64")]
#[path = "../src/vm/bus.rs"]
#[allow(dead_code)]
mod bus;
#[cfg(target_arch = "aarch64")]
#[path = "../src/vm/serial.rs"]
#[allow(dead_code)]
mod serial;
#[cfg(target_arch = "aarch64")]
#[allow(dead_code)]
mod proto {
    pub mod saved {
        include!(concat!(env!("OUT_DIR"), "/virtax.vmm.saved.rs"));
    }
}
#[cfg(target_arch = "aarch64")]
mod boot;
#[cfg(target_arch = "aarch64")]
fn main() -> anyhow::Result<()> {
    boot::run()
}
