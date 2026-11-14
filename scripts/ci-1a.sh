#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI greps. Runs all five checks; exits non-zero on the
# first failure. Usage: scripts/ci-1a.sh  (from the worktree root)
# With REGEN=1, the content-keyed data files are regenerated instead of
# checked (review the git diff before committing).
set -u
here=$(cd "$(dirname "$0")" && pwd)
fail=0
for check in free-sites ptr-casts blocking-calls seams kill-snapshot forge-red legacy-owner; do
    if ! "$here/ci-1a-$check.sh"; then
        echo "ci-1a: $check FAILED"
        fail=1
    else
        echo "ci-1a: $check ok"
    fi
done
exit $fail
