//! Hand-rolled compile-fail runner for the step-1a funnel REDs.
//!
//! There is deliberately no `trybuild` dependency: the PC builds run with
//! `CARGO_NET_OFFLINE=true`, so no new crate can be fetched there. This runner
//! compiles each case in `tests/ui/` with the ambient `rustc` against the just
//! built rlibs and asserts the compilation FAILS with the pinned diagnostic.
//! Recorded deviation from ADR-0010 (c) Appendix A: mechanism only (direct
//! `rustc` instead of the trybuild crate); every named 1a RED exists here, plus
//! `delete_bypasses_release` as a unit test in `src/hashtable.rs`. Each RED was
//! additionally shown failing with its guard removed (see the step report).

use std::path::PathBuf;
use std::process::Command;

struct Case {
    file: &'static str,
    expect: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        file: "raw_bucket_write.rs",
        expect: &["private", "E0616"],
    },
    Case {
        file: "find_result_mutation.rs",
        expect: &["EntryMut", "E0308"],
    },
    Case {
        file: "handle_from_raw_ptr.rs",
        expect: &["private"],
    },
    Case {
        // The gated raw-pointer seams do not exist downstream: each use is
        // an E0599 (the cfg gate holding). Removing a gate lets this file
        // compile and the runner fails on the success.
        file: "gated_seam.rs",
        expect: &["E0599"],
    },
    Case {
        file: "lifetime_forge.rs",
        expect: &["may not live long enough"],
    },
    Case {
        file: "stealing_send.rs",
        expect: &["cannot be sent between threads", "E0277"],
    },
];

/// The profile dir (`<target>/<profile>`) this test binary was built into.
/// It is derived from the running executable (`<profile>/deps/ui_1a-*`), so it
/// holds under any `CARGO_TARGET_DIR`, profile or target triple; joining
/// `debug`/`release` onto `CARGO_TARGET_DIR` by hand missed the profile
/// component on the PC CI runs.
fn profile_dir() -> PathBuf {
    let exe = std::env::current_exe().expect("test exe path");
    let deps = exe.parent().expect("deps dir of test exe");
    deps.parent().expect("profile dir").to_path_buf()
}

/// Newest `lib{name}-*.rlib` in `deps/`: the top-level `lib{name}.rlib` may be a
/// stale hardlink to an older feature-set build, while the test-profile build
/// cargo just produced (the one this runner links) is the newest hashed file.
fn newest_rlib(deps: &PathBuf, name: &str) -> PathBuf {
    let prefix = format!("lib{name}-");
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    for entry in std::fs::read_dir(deps).expect("deps dir") {
        let entry = entry.expect("deps entry");
        let path = entry.path();
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !fname.starts_with(&prefix) || !fname.ends_with(".rlib") {
            continue;
        }
        let mtime = entry
            .metadata()
            .expect("rlib metadata")
            .modified()
            .expect("mtime");
        if best.as_ref().is_none_or(|(t, _)| mtime > *t) {
            best = Some((mtime, path));
        }
    }
    best.map(|(_, p)| p)
        .unwrap_or_else(|| panic!("no lib{name}-*.rlib in deps/"))
}

fn run_case(c: &Case) {
    let profile = profile_dir();
    let deps = profile.join("deps");
    let out = profile.join("ui-1a");
    std::fs::create_dir_all(&out).expect("ui-1a out dir");
    let encodings_rlib = newest_rlib(&deps, "encodings");
    let case_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/ui")
        .join(c.file);
    let mut cmd = Command::new("rustc");
    cmd.arg("--edition=2024")
        .arg("--crate-type=lib")
        .arg("--crate-name")
        .arg(c.file.trim_end_matches(".rs"))
        .arg(&case_path)
        .arg("--out-dir")
        .arg(&out);
    cmd.arg("--extern")
        .arg(format!("encodings={}", encodings_rlib.display()));
    cmd.arg("-L").arg(format!("dependency={}", deps.display()));
    let output = cmd.output().expect("rustc must run");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "UI case {} compiled successfully, expected failure\nstderr:\n{}",
        c.file,
        stderr
    );
    for needle in c.expect {
        assert!(
            stderr.contains(needle),
            "UI case {}: expected diagnostic {:?} not found\nstderr:\n{}",
            c.file,
            needle,
            stderr
        );
    }
}

// Compile-fail runner: spawns rustc against the built rlibs, which Miri can
// neither emulate nor locate (`cargo miri test` runs every test target).
#[cfg_attr(miri, ignore)]
#[test]
fn ui_1a_funnel_reds() {
    // H1: a `--workspace` test build unifies `oracle-seams` (via
    // `encodings-oracle`) into the `encodings` rlib this runner links, so the
    // gated seams exist and `gated_seam.rs` compiles. That configuration is
    // pinned instead by `scripts/ci-1a-forge-red.sh` run B (clippy denies the
    // seams where they exist) and run A2 (E0599 where they do not); skip the
    // E0599 case here when the seams are compiled in.
    let skip_gated = cfg!(feature = "oracle-seams");
    for c in CASES {
        if skip_gated && c.file == "gated_seam.rs" {
            continue;
        }
        run_case(c);
    }
}
