//! Hand-rolled compile-fail runner for the step-1a keyspace REDs.
//!
//! Same mechanism as `encodings/tests/ui_1a.rs` (direct `rustc`, no trybuild
//! dependency so offline PC builds keep working). `handle_across_db_call` goes
//! through the real path (`HashWrite::table` -> `chain_mut`), then a `Db` call,
//! and must fail with E0499. `write_held` isolates the transitive borrow edge
//! (`drop(hw)` while `cm` is live, no `Db` call involved). `seam_forge` tries
//! to forge a `TableMut` from production keyspace code and must fail with
//! E0451/E0521. (The same-scope `mint(ht, &mut ())` forge compiles under
//! rustc by design; it is a clippy RED pinned by scripts/ci-1a-forge-red.sh.)
//! `owned_object_send` (fix2 H1) sends a `take_object` result to another
//! thread and must fail with E0277: `OwnedObject` is `!Send`, so a marked
//! table cannot leave the thread that holds its clone.

use std::path::PathBuf;
use std::process::Command;

struct Case {
    file: &'static str,
    expect: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        file: "handle_across_db_call.rs",
        expect: &["cannot borrow", "more than once at a time", "E0499"],
    },
    Case {
        file: "write_held.rs",
        expect: &["cannot move out of", "borrowed"],
    },
    Case {
        file: "seam_forge.rs",
        expect: &["private"],
    },
    Case {
        file: "lifetime_forge.rs",
        expect: &["may not live long enough"],
    },
    Case {
        file: "pump_with_live_handle.rs",
        expect: &["cannot borrow", "more than once at a time", "E0499"],
    },
    Case {
        file: "wait_with_live_handle.rs",
        expect: &["private", "E0624"],
    },
    Case {
        file: "owned_object_send.rs",
        expect: &["cannot be sent", "E0277"],
    },
];

/// The profile dir (`<target>/<profile>`) this test binary was built into,
/// derived from the running executable (`<profile>/deps/ui_1a-*`) so it holds
/// under any `CARGO_TARGET_DIR` (see `encodings/tests/ui_1a.rs`).
fn profile_dir() -> PathBuf {
    let exe = std::env::current_exe().expect("test exe path");
    let deps = exe.parent().expect("deps dir of test exe");
    deps.parent().expect("profile dir").to_path_buf()
}

/// Newest `lib{name}-*.rlib` in `deps/` (see `encodings/tests/ui_1a.rs`): the
/// top-level rlib may be a stale hardlink to an older feature-set build.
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

/// All `libencodings-*.rlib` in `deps/`, newest first. The case needs
/// `--extern encodings` for `chain_mut`/`TableMut`; under feature-unified
/// builds several encodings rlibs can coexist, so the runner retries older
/// ones when the newest is a build keyspace was not compiled against (rustc
/// E0514/E0460/E0461/E0463 version-skew markers).
fn encodings_rlib_candidates(deps: &PathBuf) -> Vec<PathBuf> {
    let mut all: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(deps).expect("deps dir") {
        let entry = entry.expect("deps entry");
        let path = entry.path();
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !fname.starts_with("libencodings-") || !fname.ends_with(".rlib") {
            continue;
        }
        let mtime = entry
            .metadata()
            .expect("rlib metadata")
            .modified()
            .expect("mtime");
        all.push((mtime, path));
    }
    assert!(!all.is_empty(), "no libencodings-*.rlib in deps/");
    all.sort_by_key(|a| std::cmp::Reverse(a.0));
    all.into_iter().map(|(_, p)| p).collect()
}

fn is_skew(stderr: &str) -> bool {
    [
        "E0514",
        "E0460",
        "E0461",
        "E0463",
        "possibly newer version",
        "can't find crate",
        // E0308 across two `encodings` builds (different feature sets) in one
        // graph: the case's types come from the wrong candidate, so try the
        // next one ("multiple/two different versions of crate").
        "different versions of crate",
    ]
    .iter()
    .any(|n| stderr.contains(n))
}

fn run_case(
    c: &Case,
    keyspace_rlib: &std::path::Path,
    encodings_candidates: &[PathBuf],
    out: &PathBuf,
) {
    let case_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/ui")
        .join(c.file);
    let deps = out.parent().expect("profile dir").join("deps");
    let mut last_stderr = String::new();
    for encodings_rlib in encodings_candidates {
        let output = Command::new("rustc")
            .arg("--edition=2024")
            .arg("--crate-type=lib")
            .arg("--crate-name")
            .arg(c.file.trim_end_matches(".rs"))
            .arg(&case_path)
            .arg("--out-dir")
            .arg(out)
            .arg("--extern")
            .arg(format!("keyspace={}", keyspace_rlib.display()))
            .arg("--extern")
            .arg(format!("encodings={}", encodings_rlib.display()))
            .arg("-L")
            .arg(format!("dependency={}", deps.display()))
            .output()
            .expect("rustc must run");
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        if is_skew(&stderr) {
            last_stderr = stderr;
            continue;
        }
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
        return;
    }
    panic!(
        "UI case {}: every libencodings candidate skew-mismatched keyspace\nlast stderr:\n{}",
        c.file, last_stderr
    );
}

// Compile-fail runner: spawns rustc against the built rlibs, which Miri can
// neither emulate nor locate (`cargo miri test` runs every test target).
#[cfg_attr(miri, ignore)]
#[test]
fn ui_1a_keyspace_reds() {
    let profile = profile_dir();
    let deps = profile.join("deps");
    let out = profile.join("ui-1a");
    std::fs::create_dir_all(&out).expect("ui-1a out dir");
    // Only the keyspace rlib is passed explicitly for keyspace itself: its
    // transitive `encodings` dependency is resolved by SVH from `deps/`, so no
    // version skew is possible. The case additionally names `encodings`
    // directly (for `chain_mut`/`TableMut`), which needs its own `--extern`;
    // candidates are retried on skew (see `encodings_rlib_candidates`).
    let keyspace_rlib = newest_rlib(&deps, "keyspace");
    let encodings_candidates = encodings_rlib_candidates(&deps);
    for c in CASES {
        run_case(c, &keyspace_rlib, &encodings_candidates, &out);
    }
}
