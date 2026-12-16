fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=../proto/virtax/vmm/saved.proto");
    let files = protox::compile(["virtax/vmm/saved.proto"], ["../proto"])?;
    tonic_prost_build::configure()
        .extern_path(".virtax.cluster", "::virtax_cluster_proto")
        .compile_fds(files)?;
    Ok(())
}
