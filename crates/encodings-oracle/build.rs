//! Builds the vendored Valkey listpack.c, quicklist.c, ziplist.c and LZF sources as a test-only
//! differential oracle. Skipped on Windows (MSVC cannot build the POSIX-flavoured C; the oracle
//! tests are cfg'd out there).
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=oracle");
    let os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if os != "windows" {
        cc::Build::new()
            .include("oracle")
            .file("oracle/listpack.c")
            .file("oracle/quicklist.c")
            .file("oracle/ziplist.c")
            .file("oracle/lzf_d.c")
            .file("oracle/oracle_shim.c")
            .flag_if_supported("-std=gnu11")
            .warnings(false)
            .compile("valkey_listpack_oracle");
        // Valkey builds lzf_c.c with INIT_HTAB 0, so its hash table starts as stack garbage and
        // the compressed bytes can vary. The oracle forces INIT_HTAB on (the table is zeroed),
        // which is what the Rust port does, so the two can be compared byte for byte.
        cc::Build::new()
            .include("oracle")
            .file("oracle/lzf_c.c")
            .define("INIT_HTAB", "1")
            .flag_if_supported("-std=gnu11")
            .warnings(false)
            .compile("valkey_lzf_c_oracle");
    }
}
