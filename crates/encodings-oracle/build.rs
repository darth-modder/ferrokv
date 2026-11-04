//! Builds the vendored Valkey listpack.c, quicklist.c, ziplist.c, intset.c, hashtable.c,
//! entry.c and LZF sources as a test-only differential oracle. Skipped on Windows (MSVC
//! cannot build the POSIX-flavoured C; the oracle tests are cfg'd out there).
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
            .file("oracle/intset.c")
            .file("oracle/lzf_d.c")
            .file("oracle/oracle_shim.c")
            .flag_if_supported("-std=gnu11")
            .warnings(false)
            .compile("valkey_listpack_oracle");
        // Hashtable/entry oracle: vendored Valkey 9.1.2 hashtable.c, entry.c, siphash.c,
        // sds.c and mt19937-64.c plus the ht_shim.c test harness. A separate library so
        // the x86-64 SIMD define below cannot leak into the listpack/quicklist objects.
        cc::Build::new()
            .include("oracle")
            .file("oracle/hashtable.c")
            .file("oracle/entry.c")
            .file("oracle/siphash.c")
            .file("oracle/sds.c")
            .file("oracle/mt19937-64.c")
            .file("oracle/ht_shim.c")
            .flag_if_supported("-std=gnu11")
            .warnings(false)
            .compile("valkey_hashtable_oracle");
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
        // Zset oracle (ADR-0012 step 1, M5): t_zset.c is #included verbatim by
        // zsl_oracle.c (so its static helpers are reachable), plus the verbatim
        // util.c / valkey_strtod.c / fpconv_dtoa.c / sha256.c and the zsl_shim.c
        // harness. hashtable/listpack/sds/mt19937/intset objects come from the
        // libraries above. Built with -fwrapv -O1 like the C differential expects.
        cc::Build::new()
            .include("oracle")
            .file("oracle/zsl_oracle.c")
            .file("oracle/zsl_shim.c")
            .file("oracle/util.c")
            .file("oracle/valkey_strtod.c")
            .file("oracle/fpconv_dtoa.c")
            .file("oracle/sha256.c")
            .flag_if_supported("-std=gnu11")
            .flag_if_supported("-fwrapv")
            .opt_level(1)
            .warnings(false)
            .compile("valkey_zsl_oracle");
    }
}
