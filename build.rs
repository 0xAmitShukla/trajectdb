//! Compress the padded LEB relocations emitted by `wasm-ld` on size-optimized wasm32 cdylibs.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("TARGET").as_deref() == Ok("wasm32-unknown-unknown")
        && std::env::var("OPT_LEVEL").as_deref() == Ok("z")
        && std::env::var("DEBUG").as_deref() == Ok("false")
    {
        println!("cargo:rustc-link-arg-cdylib=--compress-relocations");
    }
}
