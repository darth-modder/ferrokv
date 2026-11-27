#!/usr/bin/env bash
# ADR-0010 (c) step 1a H1 clippy REDs: downstream forges of the funnel boundary
# must FAIL `clippy -D warnings`.
#
# Run A (production rlibs): `crates/keyspace/tests/ui/mint_forge.rs` compiles
# under rustc — the witness accepts any `&mut T` — but clippy must deny every
# production ban, in every spelling: direct, alias (`use ... as TM`), and
# `<Type>::` calls, plus each of those as a *value* (`let f = TM::mint;
# f(...)`), for `TableMut::mint`, `hashtable_add`, `hashtable_add_or_find`,
# and `chain_mut`. Measured on this toolchain (1.99.0): `disallowed_methods`
# fires on bare path expressions too, so there is NO function-pointer gap —
# all three mint spellings as values are denied (see
# `artifacts/.../step1a/scratch-1103c/probe*.log` in the fix report). The
# value-position grep in `ci-1a-seams.sh` (§G) stays as a backstop in case a
# future toolchain narrows the lint back to call expressions.
#
# Run A also pins the cfg gates: `gated_seam_forge.rs` against the same rlibs
# must fail with an E0599 per gated seam (`__mint`, `__mint_unchecked`,
# `__from_raw` do not exist downstream without `oracle-seams`).
#
# Run B (oracle-seams `encodings` rlib, built into an isolated target dir so
# the production rlibs above are untouched): `gated_seam_forge.rs` links
# ONLY that rlib and each gated seam must be a `disallowed` denial — i.e. even
# where the seams exist, unsanctioned downstream code cannot use them.
#
# Usage: scripts/ci-1a-forge-red.sh (from anywhere; it cds to the worktree root).
set -u
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
cd "$root"
export PATH="$HOME/.cargo/bin:$PATH"

forge=$root/crates/keyspace/tests/ui/mint_forge.rs
gated=$root/crates/keyspace/tests/ui/gated_seam_forge.rs
[ -f "$forge" ] || { echo "ci-1a-forge-red: missing $forge"; exit 2; }
[ -f "$gated" ] || { echo "ci-1a-forge-red: missing $gated"; exit 2; }

# Build the rlibs the forges link against (default members; no oracle-seams)
# into an ISOLATED target dir: the shared `target/` may hold a stale
# oracle-seams `encodings` rlib (e.g. from run B below or a manual
# `--features oracle-seams` build), and newest-first selection there could
# silently test the wrong configuration. Isolation makes run A hermetic.
out="${CARGO_TARGET_DIR:-$root/target}/debug/forge-red"
prod_target=$out/prod-target
CARGO_TARGET_DIR="$prod_target" cargo build -p keyspace 2>&1 | tail -1
profile_dir=$prod_target/debug
deps=$profile_dir/deps
mkdir -p "$out"

sysroot=$(rustc --print sysroot)
driver=$sysroot/bin/clippy-driver
# Windows names the binary clippy-driver.exe.
[ -x "$driver" ] || driver=$sysroot/bin/clippy-driver.exe
[ -x "$driver" ] || { echo "ci-1a-forge-red: no clippy-driver in $sysroot"; exit 2; }

keyspace_rlib=$(ls -t "$deps"/libkeyspace-*.rlib 2>/dev/null | head -1)
[ -n "${keyspace_rlib:-}" ] || { echo "ci-1a-forge-red: no libkeyspace rlib in $deps"; exit 2; }

need_disallowed() {
    # $1 = log, $2.. = banned paths whose `disallowed` denial must appear.
    log=$1; shift
    miss=0
    for path in "$@"; do
        if ! grep -q "use of a disallowed method \`$path\`" "$log"; then
            echo "ci-1a-forge-red: expected a disallowed denial for \`$path\`:"
            cat "$log"
            miss=1
        fi
    done
    return $miss
}

# --- Run A: production bans, every spelling --------------------------------
fail=0
ran=0
for enc in $(ls -t "$deps"/libencodings-*.rlib 2>/dev/null); do
    log=$out/clippy.log
    if "$driver" --edition=2024 --crate-type=lib --crate-name mint_forge \
        "$forge" --out-dir "$out" \
        --extern "keyspace=$keyspace_rlib" --extern "encodings=$enc" \
        -L "dependency=$deps" --deny warnings >"$log" 2>&1; then
        echo "ci-1a-forge-red: FORGE COMPILED CLEAN with $enc — funnel boundary broken"
        cat "$log"
        exit 1
    fi
    if grep -q "E0514\|E0460\|E0461\|E0463\|possibly newer version\|can't find crate" "$log"; then
        continue # rlib version skew; try the next encodings candidate
    fi
    ran=1
    if ! need_disallowed "$log" \
        "encodings::hashtable::TableMut::mint" \
        "encodings::hashtable::chain_mut" \
        "encodings::hashtable::hashtable_add" \
        "encodings::hashtable::hashtable_add_or_find" \
        "encodings::hashtable::view::set_copy_step_sleep_us" \
        "encodings::hashtable::view::set_copy_step_spin_us" \
        "keyspace::Db::start_snapshot_run"; then
        exit 1
    fi
    echo "ci-1a-forge-red: ok run A (production bans denied in all spellings)"
    fail=0
    break
done
if [ "$ran" != 1 ]; then
    echo "ci-1a-forge-red: every libencodings candidate skew-mismatched keyspace"
    exit 1
fi

# --- Run A2: cfg gates hold downstream ----------------------------------------
# `gated_seam_forge.rs` against the SAME production rlibs: none of the three
# seams resolve, so each must be an E0599. (Separate file from run A because
# resolution failures suppress clippy's lint pass.)
alog=$out/clippy-gate.log
if "$driver" --edition=2024 --crate-type=lib --crate-name gated_seam_forge \
    "$gated" --out-dir "$out" \
    --extern "keyspace=$keyspace_rlib" --extern "encodings=$enc" \
    -L "dependency=$deps" --deny warnings >"$alog" 2>&1; then
    echo "ci-1a-forge-red: GATED SEAMS RESOLVED downstream without oracle-seams — cfg gate broken"
    cat "$alog"
    exit 1
fi
e0599=$(grep -c "error\[E0599\]" "$alog" || true)
if [ "$e0599" -lt 3 ] \
    || ! grep "error\[E0599\]" "$alog" | grep -q "__mint" \
    || ! grep "error\[E0599\]" "$alog" | grep -q "__mint_unchecked" \
    || ! grep "error\[E0599\]" "$alog" | grep -q "__from_raw"; then
    echo "ci-1a-forge-red: expected E0599 gate failures for __mint/__mint_unchecked/__from_raw:"
    cat "$alog"
    exit 1
fi
echo "ci-1a-forge-red: ok run A2 (gated seams E0599 downstream: cfg gate holds)"

# --- Run B: gated seams denied where they exist ------------------------------
oracle_target=$out/oracle-target
CARGO_TARGET_DIR="$oracle_target" cargo build -p encodings --features oracle-seams 2>&1 | tail -1
oracle_rlib=$(ls -t "$oracle_target/debug/deps"/libencodings-*.rlib 2>/dev/null | head -1)
[ -n "${oracle_rlib:-}" ] || { echo "ci-1a-forge-red: no oracle-seams libencodings rlib"; exit 2; }
glog=$out/clippy-gated.log
if "$driver" --edition=2024 --crate-type=lib --crate-name gated_seam_forge \
    "$gated" --out-dir "$out" \
    --extern "encodings=$oracle_rlib" \
    -L "dependency=$oracle_target/debug/deps" --deny warnings >"$glog" 2>&1; then
    echo "ci-1a-forge-red: GATED FORGE COMPILED CLEAN — gated seams usable downstream"
    cat "$glog"
    exit 1
fi
if ! need_disallowed "$glog" \
    "encodings::hashtable::TableMut::__mint" \
    "encodings::hashtable::EntryMut::__mint_unchecked" \
    "encodings::entry::OwnedEntry::__from_raw"; then
    exit 1
fi
echo "ci-1a-forge-red: ok run B (gated seams denied under oracle-seams)"
