#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI: `as *mut` allowlist (§3.1(3)).
# Every `as *mut` in keyspace/src/** and server/src/** must be allowlisted: a
# table-resident entry or bucket is reachable only as `*const`, so freeing or
# mutating one needs a reviewed cast. The allowlist is content-keyed
# (file + normalized line + occurrence count), so added/removed/changed casts
# fail until triaged.
#
# Hardening (step 1a fix round 1): the pattern also covers the `as *mut`-free
# spellings of the same conversion, `NonNull::as_ptr` (`*const` -> `*mut` via a
# `NonNull`) and `.cast_mut()` — the only other ways to gain a `*mut` from a
# `*const` without a cast. Their (few, triaged) uses are allowlisted below.
#
# Speed-bump note (step 1a final): this grep is textual, not semantic — an
# `as _` cast whose target type infers to `*mut T` is not matched, so a
# deliberately evasive cast could slip past it. It stays as a speed bump
# (every new explicit cast fails until triaged); the semantic boundary is the
# funnel itself (`*const` reads, `EntryMut`-gated mutators).
# With REGEN=1, rewrites the allowlist (review the diff).
set -u
# Byte-wise sort order (see ci-1a-seams.sh): locale collation can split
# byte-identical rows, so the allowlist would spuriously fail on machines
# with a different locale.
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
allow=$here/ci-1a-ptr-casts.allowlist
actual() {
    grep -rEn "as \*mut|NonNull::as_ptr|cast_mut\(\)" "$root/crates/keyspace/src" "$root/crates/server/src" \
    | sed -E 's/^([^:]+):[0-9]+:[[:space:]]*/\1\t/' \
    | sed "s|^$root/||" \
    | sort \
    | uniq -c \
    | awk '{c=$1+0; sub(/^ *[0-9]+ /, ""); print c"\t"$0}' \
    | sort -t "$(printf '\t')" -k2,2 -k3,3
}
if [ "${REGEN:-0}" = 1 ]; then
    actual > "$allow"
    echo "ci-1a-ptr-casts: allowlist regenerated ($(wc -l < "$allow") rows)"
    exit 0
fi
[ -f "$allow" ] || { echo "ci-1a-ptr-casts: missing $allow"; exit 2; }
if diff_out=$(diff "$allow" <(actual)); then
    exit 0
else
    echo "ci-1a-ptr-casts: unallowlisted \`as *mut\` cast (triage, then REGEN=1)"
    printf '%s\n' "$diff_out"
    exit 1
fi
