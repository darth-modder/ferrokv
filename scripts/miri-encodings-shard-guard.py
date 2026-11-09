#!/usr/bin/env python3
"""ADR-0010 (c) 2a-i: coverage guard for the sharded encodings Miri step.

Reads test names (one per line) on stdin and computes, for every test, the
exact set of shards whose `miri-encodings-shard.sh` invocation would run it.
The predicates mirror libtest's substring filter/skip semantics, so the guard
cannot drift from the shell:

  shard 1: contains "hashtable::view::tests::retire_"
  shard 2: contains "hashtable::view::tests::partial_"
  shard 3: contains any shard-3 pattern (passed as arguments)
  shard 4: contains any shard-4 pattern (the heavy abort-shrink/shrink family)
  shard 7: contains any shard-7 pattern (the block-by-index/copy-step family)
  shard 8: contains "hashtable::view::tests::" and none of the shard 1/2/3/4/7
           substrings, and does not contain the proptest skip
  shard 5: contains "hashtable::" and not "hashtable::view::tests::"
  shard 6: does not contain "hashtable::"

Shard 4 (the old catch-all) is split into shards 4/7/8 by test-name group so
each invocation fits its own MIRI_TIMEOUT. The split is by laptop per-test Miri
timings (2026-11-09; shard 4 ~1745 s, shard 7 ~957 s, shard 8 ~300 s).

It fails if a test would run in more than one shard (a double-match), if a
test would run in none (an escape), if the documented
`proptest_exactly_once` skip is not actually skipped, or if any shard is
empty.

The shard name groups for 4/7/8 are passed as arguments, so the shell and this
guard share them; the retire, partial, view-root and proptest literals are
still duplicated here and in miri-encodings-shard.sh, so keep the two in step.
"""
import argparse
import sys

parser = argparse.ArgumentParser()
for shard in (3, 4, 7):
    parser.add_argument(f"--shard{shard}", nargs="+", required=True)
args = parser.parse_args()
SHARD3 = args.shard3
SHARD4 = args.shard4
SHARD7 = args.shard7
SHARDS = (1, 2, 3, 4, 5, 6, 7, 8)

tests = [line.strip() for line in sys.stdin if line.strip()]
if not tests:
    print("miri-encodings-shard-guard: no tests listed", file=sys.stderr)
    raise SystemExit(2)

VIEW_RETIRE = "hashtable::view::tests::retire_"
VIEW_PARTIAL = "hashtable::view::tests::partial_"
VIEW_ROOT = "hashtable::view::tests::"
PROPTEST = "hashtable::view::tests::proptest_exactly_once"


def run_shards(t):
    """The shards whose shell query would run `t`, exactly (substring rules)."""
    shards = set()
    if VIEW_RETIRE in t:
        shards.add(1)
    if VIEW_PARTIAL in t:
        shards.add(2)
    if any(p in t for p in SHARD3):
        shards.add(3)
    if any(p in t for p in SHARD4):
        shards.add(4)
    if any(p in t for p in SHARD7):
        shards.add(7)
    if (
        VIEW_ROOT in t
        and VIEW_RETIRE not in t
        and VIEW_PARTIAL not in t
        and not any(p in t for p in SHARD3)
        and not any(p in t for p in SHARD4)
        and not any(p in t for p in SHARD7)
        and PROPTEST not in t
    ):
        shards.add(8)
    if "hashtable::" in t and VIEW_ROOT not in t:
        shards.add(5)
    if "hashtable::" not in t:
        shards.add(6)
    return shards


counts = {n: 0 for n in SHARDS}
errors = []
for t in tests:
    shards = run_shards(t)
    if t == PROPTEST:
        # The documented PC tree-borrows gate: shard 8 deliberately skips it,
        # so it must be in no shard. Anything else with the same name would be
        # skipped by the same substring rule and must be reported below.
        if shards:
            errors.append(f"{t}: documented skip must run in no shard, got {sorted(shards)}")
        continue
    if not shards:
        errors.append(f"{t}: no shard matches")
    elif len(shards) > 1:
        errors.append(f"{t}: matched by more than one shard {sorted(shards)}")
    else:
        counts[shards.pop()] += 1

for shard, count in counts.items():
    if count == 0:
        errors.append(f"shard {shard} is empty")

print(
    "miri-encodings-shard-guard: "
    + " ".join(f"s{n}={counts[n]}" for n in SHARDS)
    + f" (proptest skip: {'yes' if PROPTEST in tests else 'absent'})"
)
if errors:
    for e in errors:
        print(e, file=sys.stderr)
    raise SystemExit(1)
