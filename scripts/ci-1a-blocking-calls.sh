#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI: blocking-call inventory (§2.5, Appendix B).
#
# The grep covers the call-shaped blocking primitives in keyspace/src,
# server/src and encodings/src (the ADR pattern `sleep|yield_now|park|
# spin_loop|wait(|wait_timeout(|join(`, operationalized to call shapes so doc
# prose does not match; recorded deviation, see the step report) plus the ADR
# M3 carry `.lock(`/`recv(`/`drain(` and (2b M2) a synchronous
# `.sync_data(`, plus (2b fix2 M1) the over-cap wait primitives `.park_not_hard_blocked(` and
# `.wait_not_hard_blocked(` so a new non-pumping executor wait loop (the A3
# deadlock shape) needs an explicit tag. Every hit
# is keyed by file + enclosing fn + normalized line + occurrence count (M7:
# `uniq -c`, like the free-sites/ptr-casts greps, so a second identical line in
# the same function is its own key instead of inheriting the first line's tag)
# and must carry exactly one tag: `executor-pumps`, `executor-fsync`,
# `executor-test-sleep`, `not-executor`, `after-open()==0` or `abort-no-pump`.
# An untagged hit, a stale entry, or a bad tag fails CI. The 2b-era
# `step3-pump` tag was retired in 3-iii: the thread-build waits now either
# pump (`executor-pumps`, `wait_claim` / `wait_below_limit` / the executor
# over-cap loops) or are
# reader-only (`not-executor`), and `abort_and_wait` runs after the caller
# aborts its own clones first.
#
# Tags: `executor-pumps` is a §2.5(b) executor wait site that pumps open
# clones; `executor-fsync` is a finite synchronous executor fsync that never
# waits on a clone (so it needs no pump); `executor-test-sleep` is a test-only
# artificial delay on the executor path (the BGSAVE-start and copy-step
# negative-proof hooks; zero in every production build), listed so the wait is
# explicit rather than silently outside the inventory; `not-executor` covers
# the reader/writer/bio/main/test threads, bounded spins and scoped
# locks/channels/iterator drains; `after-open()==0` covers post-run/shutdown joins, the AOF shutdown
# sync (now after the snapshot abort, M2), and the public `abort_and_wait`
# caller; `abort-no-pump` covers an abort wait that must never pump and is never
# entered with a clone of its own run open: the public `abort_thread_snapshot`
# runs `abort_all` first, and `Db::drop` -> `abort_thread_snapshot_only` runs
# `abort_run(this control's run)` first (`run_open(run)==0`; the writer
# re-checks `aborted` every 10 ms and the reader exits on abort).
#
# With REGEN=1, rebuilds the inventory, preserving tags+reasons for surviving
# keys and marking new keys UNTAGGED (triage them; UNTAGGED fails the check).
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
inv=$here/ci-1a-blocking-calls.inventory
TAB=$(printf '\t')
PATTERN='sleep\(|yield_now|thread::park|\.park\(|spin_loop|wait_timeout\(|\.wait\(|\.join\(\)|\.lock\(|\.recv\(|\.drain\(|\.sync_data\(|(\.|::)[[:space:]]*(park|wait)_not_hard_blocked([^A-Za-z0-9_]|$)'

current_keys() {
    for f in $(cd "$root" && grep -rEl "$PATTERN" crates/keyspace/src crates/server/src crates/encodings/src | sort); do
        awk -v file="$f" '
            /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?(unsafe[[:space:]]+)?(async[[:space:]]+)?fn[[:space:]]+[A-Za-z0-9_]+/ {
                line=$0; sub(/.*fn[[:space:]]+/, "", line); sub(/[^A-Za-z0-9_].*/, "", line); fn=line
            }
            /^[[:space:]]*\/\// { next }
            /'"$PATTERN"'/ {
                line=$0; sub(/^[[:space:]]+/, "", line); sub(/[[:space:]]+$/, "", line)
                print file "'"$TAB"'" fn "'"$TAB"'" line
            }' "$root/$f"
    done | sort | uniq -c | awk '{c=$1+0; sub(/^ *[0-9]+ /, ""); print c"\t"$0}' \
        | sort -t "$TAB" -k2,2 -k3,3 -k4,4 -k1,1n
}

if [ "${REGEN:-0}" = 1 ]; then
    merged=$(awk -F'\t' '
        # old inventory columns: tag, count, file, fn, line, reason
        NR == FNR { old[$3 SUBSEP $4 SUBSEP $5] = $1 SUBSEP $6; next }
        {
            count=$1; file=$2; fn=$3; line=$4
            k=(file SUBSEP fn SUBSEP line)
            oldk=(k SUBSEP count)
            if (!(oldk in seen)) { seen[oldk]=1; order[++n]=oldk }
            key2fields[oldk]=count "\t" file "\t" fn "\t" line
            if (k in old) { keytag[oldk]=old[k] }
        }
        END {
            for (i=1; i<=n; i++) {
                k=order[i]
                if (k in keytag) {
                    split(keytag[k], q, SUBSEP)
                    print q[1] "\t" key2fields[k] "\t" q[2]
                } else {
                    print "UNTAGGED\t" key2fields[k] "\t"
                }
            }
        }' <(tail -n +2 "$inv" 2>/dev/null || true) <(current_keys) \
        | sort -t "$TAB" -k3,3 -k4,4 -k5,5 -k2,2n)
    {
        printf 'tag\tcount\tfile\tfn\tline\treason\n'
        printf '%s\n' "$merged"
    } > "$inv"
    echo "ci-1a-blocking-calls: inventory regenerated ($(($(wc -l < "$inv") - 1)) entries)"
    exit 0
fi
[ -f "$inv" ] || { echo "ci-1a-blocking-calls: missing $inv"; exit 2; }
fail=0
invkeys=$(tail -n +2 "$inv" | cut -f2-5 | sort -u)
curkeys=$(current_keys | sort -u)
if missing=$(comm -23 <(printf '%s\n' "$curkeys") <(printf '%s\n' "$invkeys")); [ -n "$missing" ]; then
    echo "ci-1a-blocking-calls: untagged blocking calls (triage, then REGEN=1):"
    printf '%s\n' "$missing"
    fail=1
fi
if stale=$(comm -13 <(printf '%s\n' "$curkeys") <(printf '%s\n' "$invkeys")); [ -n "$stale" ]; then
    echo "ci-1a-blocking-calls: stale inventory entries (REGEN=1):"
    printf '%s\n' "$stale"
    fail=1
fi
if bad=$(tail -n +2 "$inv" | awk -F'\t' '$1 !~ /^(executor-pumps|executor-fsync|executor-test-sleep|not-executor|after-open\(\)==0|abort-no-pump)$/'); [ -n "$bad" ]; then
    echo "ci-1a-blocking-calls: bad or UNTAGGED tags:"
    printf '%s\n' "$bad"
    fail=1
fi
# 4c-B B7 (4e-2h carry (c)): `executor-test-sleep` is a closed set of
# (file, fn) pairs. A new tagged sleep/spin in any other function fails until
# it is triaged here (the spin lives in the same pair as the sleep).
allowed_test_sleep=$(printf '%s\n' \
    "crates/encodings/src/hashtable_view.rs${TAB}maybe_delay_copy_step" \
    "crates/encodings/src/hashtable_view.rs${TAB}test_l1_stall_delay" \
    "crates/server/src/gate_negative.rs${TAB}sleep_attach_start")
if bad=$(tail -n +2 "$inv" \
    | awk -F'\t' '$1 == "executor-test-sleep" {print $3 "\t" $4}' \
    | sort -u \
    | comm -23 - <(printf '%s\n' "$allowed_test_sleep" | sort -u)); [ -n "$bad" ]; then
    echo "ci-1a-blocking-calls: executor-test-sleep outside the sanctioned (file, fn) pairs:"
    printf '%s\n' "$bad"
    fail=1
fi
exit $fail
