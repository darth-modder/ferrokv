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
# Any other file that mentions it, or any third production occurrence, fails.
# The RED (`ci-1a-legacy-owner.sh` after planting a production use) is in the
# step-3-i report.
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
file=$root/crates/encodings/src/hashtable_view.rs
fail=0

outside=$(
    grep -rn "LEGACY_OWNER" \
        "$root"/crates/*/src "$root"/crates/*/tests 2>/dev/null \
        | grep -v "^$file:" || true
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
prod=$(
    awk '/^mod tests \{/ { exit } /LEGACY_OWNER/ { print FNR ": " $0 }' "$file"
)
n=$(printf '%s\n' "$prod" | grep -c "LEGACY_OWNER" || true)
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
