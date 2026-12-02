#![forbid(unsafe_code)]

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if cfg!(feature = "mcp-duckdb")
        && std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows")
    {
        // Bundled DuckDB uses Restart Manager to report file locks on Windows.
        println!("cargo:rustc-link-lib=dylib=rstrtmgr");
    }
}
