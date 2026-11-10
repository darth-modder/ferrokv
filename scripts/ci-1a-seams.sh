#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI: funnel seam pins (§3.2 H2, §3.3 M4, M6).
#
# Three content- and count-keyed pin sets (file + normalized line + occurrence
# count, like `ci-1a-free-sites.sh`); any added/removed/changed seam line fails
# until triaged. With REGEN=1, rewrites the allowlist (review the diff).
#
# A. Hidden mint seams. `TableMut` is obtainable in production only via
#    `HashWrite::table`/`SetWrite::table` (which call the token-bound
#    `TableMut::mint`, binding the witness lifetime to the write-handle
#    borrow), and `ChainMut` only from a funnelled `TableMut` via `chain_mut`.
#    The raw-pointer seams — `__mint` (unconstrained lifetime),
#    `__mint_unchecked`, `__from_raw` — exist only under `cfg(test)` or the
#    `oracle-seams` cargo feature (never enabled in production). This grep pins
#    the exact definition lines, the sanctioned `table()` bodies and `chain_mut`
#    call sites, and the oracle/test call sites; a rogue `TableMut::mint`/
#    `__mint`/`chain_mut` anywhere else — e.g. production keyspace minting a
#    witness from a raw pointer, or a server-side forge — fails. The grep
#    scans `encodings/src`, `encodings/tests`, `keyspace/src`,
#    `keyspace/tests`, `server/src` and `encodings-oracle` alike.
# B. `hashtable_add` call sites (M4). `hashtable_add`/`hashtable_add_or_find`
#    take a bare `ht` with no witness (the funnel exception for unattached
#    tables: conversions building a fresh table, and tests). Every call site is
#    pinned: a new production use fails until triaged as unattached-only.
# C. Direct bucket writes (M6). Bucket mutation goes through `BucketMut`; the
#    only internal exception is `slot_mut` (the private scan-emit path, which
#    hands the slot address out as `*const`). Any new direct write fails.
#    `BucketMut::raw` / `ChainMut::raw` / `EntryMut::mint_at` are the raw
#    constructors behind the funnel: every use is pinned, so a new internal
#    raw-write path fails until triaged.
# D. Clippy-ban allow sites (H1). The workspace clippy.toml denies the forge
#    paths by resolved callee; each sanctioned `#[allow
#    (clippy::disallowed_methods)]` (with its FUNNEL comment) is pinned here,
#    so a new allow fails until triaged. That includes module- and crate-level
#    `#![allow(clippy::disallowed_methods)]`: any new one anywhere in the
#    scanned roots changes the allowlist diff and fails.
# D2. Defrag mutation sites (F7). `hashtable_defrag_tables` rewrites table
#    blocks and `emit_chain`'s defrag path rewrites a child link, both with no
#    minted `ChainMut` seam — 1b's `touch` cannot see these moves, so step 1b
#    must REFUSE a marked (attached/pinned) table at both sites (see the
#    1b-discipline comments there). Pinned here until 1b lands that refusal.
# E. Clippy ban list pins (H1/F1). Every `encodings::` and `keyspace::` ban
#    entry in `clippy.toml` (including the 2a-ii `keyspace::Db::
#    start_snapshot_run` attach ban) is pinned by exact resolved path:
#    deleting or renaming a ban entry changes this diff and fails. (The ban
#    list itself is what makes renames and
#    `<Type>::` / alias / as-value spellings deny the same callee; the RED
#    coverage lives in `ci-1a-forge-red.sh`.)
# F. Broad-allow backstop (H1/F1, hard fail, not allowlisted). Silencing the
#    bans workspace-wide — `#![allow(warnings)]`, `#[allow(clippy::all)]`,
#    `#[allow(clippy::style)]` (`disallowed_methods` is in the style group),
#    `#[allow(clippy::restriction)]`, and the `expect` counterparts (including
#    `cfg_attr` spellings, matched as substrings) — would neutralize every ban
#    while leaving §D's rows untouched. Any occurrence in the scanned roots
#    fails outright.
# F2. Ban-override backstop (H1/F1, hard fail, not allowlisted). The bans live
#    only in the root `clippy.toml`: a second `clippy.toml` / `.clippy.toml`
#    anywhere else would silently override the ban list for its directory
#    subtree, and a `disallowed` entry in any `[lints]` table (Cargo.toml) or
#    in `.cargo/config*` would do the same for its package. Any occurrence
#    fails outright.
# G. Value-position backstop (F2, hard fail, not allowlisted). Measured on
#    this toolchain (1.99.0) `disallowed_methods` fires on bare path
#    expressions too, so `let f = TM::mint` is denied like the call — but if a
#    future toolchain narrows the lint back to call expressions, an as-value
#    forge would slip past both the lint and the call-position greps above.
#    This fails on any banned path (`::mint`, `::__mint`,
#    `::__mint_unchecked`, `::__from_raw`, `::hashtable_add`,
#    `::hashtable_add_or_find`, `::chain_mut`, `::start_snapshot_run`,
#    `::attach`, `::attach_in`, `::pump` — alias-aware: any identifier may
#    precede the `::`) in a non-call position in production code.
#    `//` comments are stripped before matching (docs name these paths
#    freely); the forge RED files under `tests/` are intentionally NOT
#    scanned (they are the RED, pinned by `ci-1a-forge-red.sh` instead).
#    The trailer is `([^A-Za-z0-9_]|$)`, never `\b` (gawk/mawk read `\b` as a
#    backspace). `value_uses_selftest` feeds a planted as-value row through
#    the same matcher on every run, so the guard cannot go dead again (M1).
set -u
# Byte-wise sort order: under a UTF-8 locale, `sort` collation can order two
# byte-identical lines apart from their twins (observed: a 4-group split into
# 3+1 on an en_US.UTF-8 laptop while the PC-generated allowlist held 4), so
# the allowlist would spuriously fail on machines with a different locale.
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
allow=$here/ci-1a-seams.allowlist
TAB=$(printf '\t')
actual() {
    {
        grep -rEn "__mint|__mint_unchecked|__from_raw|TableMut::mint|chain_mut *\(" \
            "$root/crates/encodings/src" "$root/crates/encodings/tests" \
            "$root/crates/keyspace/src" "$root/crates/keyspace/tests" \
            "$root/crates/server/src" "$root/crates/encodings-oracle" 2>/dev/null || true
        grep -rEn "hashtable_add *\(|hashtable_add_or_find *\(" \
            "$root/crates/encodings/src" "$root/crates/keyspace/src" \
            "$root/crates/server/src" "$root/crates/encodings-oracle" 2>/dev/null || true
        grep -rEn "\.set_filled *\(|\.set_chained *\(|slot_mut *\(|BucketMut::raw|ChainMut::raw|EntryMut::mint_at" \
            "$root/crates/encodings/src" 2>/dev/null || true
        grep -rEn "hashtable_defrag_tables|emit_chain" \
            "$root/crates/encodings/src" 2>/dev/null || true
        grep -rEn "disallowed_methods" \
            "$root/crates/encodings/src" "$root/crates/encodings/tests" \
            "$root/crates/keyspace/src" "$root/crates/keyspace/tests" \
            "$root/crates/server/src" "$root/crates/encodings-oracle" \
            "$root/crates/platform/src" "$root/crates/resp/src" \
            "$root/crates/alloc-acct/src" \
            "$root/clippy.toml" 2>/dev/null || true
        grep -En 'path = "(encodings|keyspace)::' \
            "$root/clippy.toml" 2>/dev/null | sed -E 's/^/clippy.toml:/' || true
    } | sed -E "s|^$root/||" \
      | sed -E 's/^([^:]+):[0-9]+:[[:space:]]*/\1\'"$TAB"'/' \
      | sort \
      | uniq -c \
      | awk '{c=$1+0; sub(/^ *[0-9]+ /, ""); print c"\t"$0}' \
      | sort -t "$TAB" -k2,2 -k3,3
}
broad_allow() {
    # Matches `allow`/`expect` alike, including `cfg_attr(..., allow(...))`
    # spellings (matched as substrings). The `-z` multiline form also catches
    # a split attribute (`#[allow(\n clippy::all\n)]`), which a line grep
    # would miss (1b carry: multi-line `allow`). Scans the funnel crates plus
    # platform/resp/alloc-acct (1b carry: those crates could silence the
    # workspace bans for code the funnel depends on).
    grep -rPzo '(allow|expect)\s*\([^)]*(warnings|clippy::(all|style|restriction))' \
        "$root/crates/encodings/src" "$root/crates/encodings/tests" \
        "$root/crates/keyspace/src" "$root/crates/keyspace/tests" \
        "$root/crates/server/src" "$root/crates/encodings-oracle" \
        "$root/crates/platform/src" "$root/crates/resp/src" \
        "$root/crates/alloc-acct/src" \
        "$root/clippy.toml" 2>/dev/null | tr '\0' '\n' || true
}
# Any clippy.toml other than the root one (M1: a nested config would override
# the ban list for its subtree).
extra_clippy_toml() {
    find "$root" -path "$root/target" -prune -o \( -name "clippy.toml" -o -name ".clippy.toml" \) -print 2>/dev/null \
    | grep -vx "$root/clippy.toml" || true
}
# Any `disallowed` entry in a `[lints]` table or cargo config (M1: a
# per-package override of the bans).
lints_disallowed() {
    {
        grep -rEn "disallowed" "$root/Cargo.toml" "$root/crates"/*/Cargo.toml 2>/dev/null || true
        grep -rEn "disallowed" "$root/.cargo"/config* 2>/dev/null || true
    }
}
# A `[lints] style/all = "allow"` silencing in any manifest (1b carry): a
# `[lints.clippy] style = "allow"` (or `all`/`warnings`) would neutralize the
# style-group bans per package without touching the ban list.
lints_allow() {
    grep -rEn '(style|all|warnings)[[:space:]]*=[[:space:]]*"allow"' \
        "$root/Cargo.toml" "$root"/crates/*/Cargo.toml 2>/dev/null || true
}
# A `-A clippy::style` (or `--allow`, or `--cap-lints`) in cargo config
# (1b carry): RUSTFLAGS in `.cargo/config*` would silence the bans for every
# build from that checkout.
cargo_config_allow() {
    {
        grep -rEn -e '-A[[:space:]]*(clippy::(all|style|restriction)|warnings)' \
            -e '--allow[[:space:]]+(clippy::(all|style|restriction)|warnings)' \
            "$root/.cargo"/config* 2>/dev/null || true
        grep -rEn 'cap-lints' "$root/.cargo"/config* 2>/dev/null || true
    }
}
value_uses_filter() {
    # Shared by the scan and its self-test. Banned path in a non-call position:
    # strip `//` comments, keep rows where a banned `::ident` is NOT followed
    # by `(`. The trailer is `([^A-Za-z0-9_]|$)`, never `\b`: in gawk and mawk
    # `\b` inside a regex is a backspace, not a word boundary, so a `\b`
    # trailer silently matches nothing and kills this whole guard (M1).
    sed -E 's|//.*$||' \
    | awk -F: '{line=$0; sub(/^[^:]+:[0-9]+:/,"",line); \
        if (line ~ /::(__mint_unchecked|__from_raw|hashtable_add_or_find|hashtable_add|__mint|chain_mut|mint|start_snapshot_run|attach_in|attach|pump_in_wait|wait_sink_pumping|pump)([^A-Za-z0-9_]|$)/ && \
            line !~ /::(__mint_unchecked|__from_raw|hashtable_add_or_find|hashtable_add|__mint|chain_mut|mint|start_snapshot_run|attach_in|attach|pump_in_wait|wait_sink_pumping|pump)[[:space:]]*\(/) print $0}'
}
value_uses() {
    # Scans the funnel crates plus platform/resp/alloc-acct (1b carry).
    grep -rEn "::(__mint_unchecked|__from_raw|hashtable_add_or_find|hashtable_add|__mint|chain_mut|mint|start_snapshot_run|attach_in|attach|pump_in_wait|wait_sink_pumping|pump)([^A-Za-z0-9_]|$)" \
        "$root/crates/encodings/src" "$root/crates/keyspace/src" \
        "$root/crates/server/src" "$root/crates/encodings-oracle" \
        "$root/crates/platform/src" "$root/crates/resp/src" \
        "$root/crates/alloc-acct/src" 2>/dev/null \
    | value_uses_filter \
    || true
}
# RED that cannot go dead: feed the exact as-value forge shape to the shared
# matcher on every run. With the old `\b` trailer the two planted rows match
# nothing, so this fails instead of letting §G rot silently (M1).
value_uses_selftest() {
    local planted count
    planted=$(printf '%s\n' \
        'server/src/snapshot.rs:1:    let _f = keyspace::Db::start_snapshot_run;' \
        'server/src/snapshot.rs:2:    let _g = encodings::hashtable::view::pump;' \
        | value_uses_filter)
    count=$(printf '%s\n' "$planted" | sed '/^$/d' | wc -l)
    if [ "$count" -ne 2 ]; then
        echo "value_uses_selftest: the planted as-value rows were not detected (got $count, want 2)"
        return 1
    fi
    planted=$(printf '%s\n' \
        'server/src/snapshot.rs:3:    keyspace::Db::start_snapshot_run(sink, cap, run);' \
        | value_uses_filter)
    if [ -n "$planted" ]; then
        echo "value_uses_selftest: a call-position use was misreported as an as-value"
        return 1
    fi
    return 0
}
if [ "${REGEN:-0}" = 1 ]; then
    actual > "$allow"
    echo "ci-1a-seams: allowlist regenerated ($(wc -l < "$allow") rows)"
    exit 0
fi
fail=0
if ! value_uses_selftest; then
    echo "ci-1a-seams: VALUE-POSITION SELF-TEST failed (the as-value guard is dead; fix the matcher)"
    fail=1
fi
if hits=$(broad_allow); [ -n "$hits" ]; then
    echo "ci-1a-seams: BROAD ALLOW silences the funnel bans (fails CI until removed):"
    printf '%s\n' "$hits"
    fail=1
fi
if hits=$(extra_clippy_toml); [ -n "$hits" ]; then
    echo "ci-1a-seams: EXTRA CLIPPY.TOML overrides the root ban list (fails CI until removed):"
    printf '%s\n' "$hits"
    fail=1
fi
if hits=$(lints_disallowed); [ -n "$hits" ]; then
    echo "ci-1a-seams: DISALLOWED in [lints]/.cargo overrides the root ban list (fails CI until removed):"
    printf '%s\n' "$hits"
    fail=1
fi
if hits=$(lints_allow); [ -n "$hits" ]; then
    echo "ci-1a-seams: [lints] style/all = allow silences the funnel bans (fails CI until removed):"
    printf '%s\n' "$hits"
    fail=1
fi
if hits=$(cargo_config_allow); [ -n "$hits" ]; then
    echo "ci-1a-seams: -A/--cap-lints in .cargo silences the funnel bans (fails CI until removed):"
    printf '%s\n' "$hits"
    fail=1
fi
if hits=$(value_uses); [ -n "$hits" ]; then
    echo "ci-1a-seams: BANNED PATH AS A VALUE outside a call (as-value forge?):"
    printf '%s\n' "$hits"
    fail=1
fi
[ -f "$allow" ] || { echo "ci-1a-seams: missing $allow"; exit 2; }
if diff_out=$(diff "$allow" <(actual)); then
    :
else
    echo "ci-1a-seams: seam set changed (new forge path, add site, or direct bucket write?)"
    printf '%s\n' "$diff_out"
    fail=1
fi
exit $fail
