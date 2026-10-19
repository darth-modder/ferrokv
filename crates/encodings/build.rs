//! Builds the vendored Valkey listpack.c as a test-only differential oracle.
//! Does nothing unless the `c-oracle` feature is on, and is skipped on Windows (MSVC cannot
//! build the POSIX-flavoured C; the oracle tests are cfg'd out there).
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=oracle");
    #[cfg(feature = "c-oracle")]
    {
        let os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
        if os != "windows" {
            cc::Build::new()
                .include("oracle")
                .file("oracle/listpack.c")
                .file("oracle/oracle_shim.c")
                .flag_if_supported("-std=gnu11")
                .warnings(false)
                .compile("valkey_listpack_oracle");
        }
    }
}
