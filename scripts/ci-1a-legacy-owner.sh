#!/usr/bin/env bash
# ADR-0010 (c) step 3-i / MED-1: `LEGACY_OWNER` is test-only.
#
# `encodings::hashtable::view::LEGACY_OWNER` (owner id 1) exists only for the
# legacy `view::attach(ht, run, head)` entry point the encodings unit tests
# use. Production must attach through `view::attach_in(ht, run, owner, head)`
# with the store's fresh owner, so a production clone can never carry owner 1
# (it would escape every store-scoped pump). This grep fails if
# `LEGACY_OWNER` appears anywhere outside:
#   * its own definition, and
#   * the legacy `attach` body that forwards it to `attach_impl`, and
#   * the `#[cfg(test)] mod tests` below them in `hashtable_view.rs`.
#
# The production region is the part of `hashtable_view.rs` before `mod tests`.
# Any other tracked file under `crates/` that *uses* it, or any third production
# occurrence, fails. `//` comments are stripped before matching (a doc/text
# mention is not a use), and occurrences are counted, not lines: a third
# `LEGACY_OWNER` appended to an otherwise allowed line still fails.
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
cd "$root" || exit 2
file=crates/encodings/src/hashtable_view.rs
fail=0

# Every tracked file under `crates/`, via `git grep`. `awk` strips `//`
# comments, then keeps only lines that still mention `LEGACY_OWNER` outside the
# one allowed file.
#
# L5: capture `git grep`'s status. Outside a git checkout it exits > 1 (e.g.
# 128, "not a git repository"); the old `2>/dev/null | awk` pipeline saw empty
# input and exited 0, failing open. Never accept > 1 as "no matches".
grep_out=$(git grep -n "LEGACY_OWNER" -- crates 2>&1)
grep_rc=$?
if [ "$grep_rc" -gt 1 ]; then
    echo "ci-1a-legacy-owner: git grep failed (rc=$grep_rc); refusing to fail open:" >&2
    printf '%s\n' "$grep_out" >&2
    exit 2
fi
outside=$(
    printf '%s\n' "$grep_out" | awk -v allowed="$file" '
        {
            orig = $0
            line = $0
            # L5: never strip `//` on a line containing a double quote: the
            # pair may sit inside a string literal, and stripping would hide a
            # real use after it. A false positive fails closed.
            if (index(line, "\"") == 0) sub(/\/\/.*/, "", line)
            if (index(line, "LEGACY_OWNER") == 0) next
            if (index(orig, allowed ":") == 1) next
            print orig
        }'
)
if [ -n "$outside" ]; then
    echo "ci-1a-legacy-owner: LEGACY_OWNER used outside hashtable_view.rs (production must use a store owner):"
    printf '%s\n' "$outside"
    fail=1
fi

if [ ! -f "$file" ]; then
    echo "ci-1a-legacy-owner: missing $file"
    exit 2
fi
# The production region, `//`-stripped, with a COUNT of occurrences (not
# matching lines).
prod=$(
    awk '
        /^mod tests \{/ { exit }
        {
            line = $0
            # L5: same rule as the `outside` pass: a line with a `"` may hold
            # `//` inside a string, so do not strip it.
            if (index(line, "\"") == 0) sub(/\/\/.*/, "", line)
            n = gsub(/LEGACY_OWNER/, "&", line)
            if (n > 0) { printf "%d: %s\n", FNR, line }
            total += n
        }
        END { printf "COUNT=%d\n", total }
    ' "$file"
)
n=$(printf '%s\n' "$prod" | sed -n 's/^COUNT=//p')
if [ "$n" -ne 2 ]; then
    echo "ci-1a-legacy-owner: expected exactly 2 production uses (definition + legacy attach), found $n:"
    printf '%s\n' "$prod"
    fail=1
fi
if ! printf '%s\n' "$prod" | grep -q "pub const LEGACY_OWNER"; then
    echo "ci-1a-legacy-owner: the LEGACY_OWNER definition moved or was renamed:"
    printf '%s\n' "$prod"
    fail=1
fi
if ! printf '%s\n' "$prod" | grep -q "attach_impl(ht, run, LEGACY_OWNER"; then
    echo "ci-1a-legacy-owner: the sanctioned legacy attach use moved or changed:"
    printf '%s\n' "$prod"
    fail=1
fi

exit $fail
