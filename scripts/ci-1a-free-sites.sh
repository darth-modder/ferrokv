#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI: free-site table (§3.1(2)).
# Fails on any `ht_free(`/`dealloc(` in crates/encodings/src/hashtable.rs outside
# the allowlisted rows: the `ht_free` definition itself, `BucketMut::
# free_child_block` (the only child-block free), `free_root_block` (root-block
# frees), `hashtable_release` (header free), and the single `alloc::dealloc`
# inside `ht_free`.
#
# Notes on the review hardening (step 1a fix round 1):
# - the call paren may not hide behind whitespace (`ht_free (x, y)` matches);
# - the scan stays hashtable.rs-scoped on purpose: `ht_free` is a file-private
#   `fn`, so no other file can add an `ht_free` site, and widening the scan to
#   the whole crate would conflate the other modules' unrelated allocators.
#   The single `dealloc` in this file is the one inside `ht_free`.
# With REGEN=1, rewrites the allowlist (review the diff).
set -u
# Byte-wise sort order (see ci-1a-seams.sh): locale collation can split
# byte-identical rows, so the allowlist would spuriously fail on machines
# with a different locale.
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
allow=$here/ci-1a-free-sites.allowlist
actual() {
    # Single-file grep prints `line:content` (no filename); strip the line
    # number so the keys are content-only and immune to line drift.
    grep -rEn "ht_free *\(|dealloc *\(" "$root/crates/encodings/src/hashtable.rs" \
    | sed -E 's/^[0-9]+:[[:space:]]*//' \
    | sort \
    | uniq -c \
    | awk '{c=$1+0; sub(/^ *[0-9]+ /, ""); print c"\t"$0}' \
    | sort -t "$(printf '\t')" -k2,2
}
if [ "${REGEN:-0}" = 1 ]; then
    actual > "$allow"
    echo "ci-1a-free-sites: allowlist regenerated ($(wc -l < "$allow") rows)"
    exit 0
fi
[ -f "$allow" ] || { echo "ci-1a-free-sites: missing $allow"; exit 2; }
if diff_out=$(diff "$allow" <(actual)); then
    exit 0
else
    echo "ci-1a-free-sites: free sites changed (new free outside §3.1(2)?)"
    printf '%s\n' "$diff_out"
    exit 1
fi
