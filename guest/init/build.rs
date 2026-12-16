fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if std::env::var_os("CARGO_FEATURE_GUEST").is_some() {
        let loader = match std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() {
            Ok("aarch64") => "ld-linux-aarch64.so.1",
            Ok("x86_64") => "ld-linux-x86-64.so.2",
            _ => panic!("no dynamic loader configured for this guest architecture"),
        };
        println!("cargo::rustc-link-arg-bins=-Wl,--dynamic-linker=/init/lib/{loader}");
        println!("cargo::rustc-link-arg-bins=-Wl,-rpath,/init/lib:/virtax/init/lib");
        println!("cargo::rustc-link-arg-cdylib=-Wl,-rpath,/init/lib:/virtax/init/lib");
    }
}
