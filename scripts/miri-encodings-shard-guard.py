#!/usr/bin/env python3
"""ADR-0010 (c) 2a-i: coverage guard for the sharded encodings Miri step.

Reads test names (one per line) on stdin, assigns every test to exactly one
shard by the same ordered rules `miri-encodings-shard.sh` uses, and fails if a
test escapes every shard, if the documented `proptest_exactly_once` skip is
not in shard 4, or if any shard is empty.

The shard-3 patterns are passed as arguments so the shell and this guard cannot
drift apart.
"""
import sys

SHARD3 = sys.argv[1:]
if not SHARD3:
    print("miri-encodings-shard-guard: no shard-3 patterns", file=sys.stderr)
    raise SystemExit(2)

tests = [line.strip() for line in sys.stdin if line.strip()]
if not tests:
    print("miri-encodings-shard-guard: no tests listed", file=sys.stderr)
    raise SystemExit(2)

VIEW_RETIRE = "hashtable::view::tests::retire_"
VIEW_PARTIAL = "hashtable::view::tests::partial_"
VIEW_ROOT = "hashtable::view::tests::"
PROPTEST = "hashtable::view::tests::proptest_exactly_once"

counts = {n: 0 for n in range(1, 7)}
seen = {}
for t in tests:
    if VIEW_RETIRE in t:
        shard = 1
    elif VIEW_PARTIAL in t:
        shard = 2
    elif any(p in t for p in SHARD3):
        shard = 3
    elif VIEW_ROOT in t:
        shard = 4
    elif t.startswith("hashtable::"):
        shard = 5
    else:
        shard = 6
    seen[t] = shard
    counts[shard] += 1

errors = []
for t, shard in seen.items():
    if shard not in counts:  # defensive: every branch assigns 1..6
        errors.append(f"{t}: no shard")
if PROPTEST in seen and seen[PROPTEST] != 4:
    errors.append(f"{PROPTEST}: expected shard 4, got {seen[PROPTEST]}")
for shard, count in counts.items():
    if count == 0:
        errors.append(f"shard {shard} is empty")

print(
    "miri-encodings-shard-guard: "
    + " ".join(f"s{n}={counts[n]}" for n in range(1, 7))
    + f" (proptest skip: {'yes' if PROPTEST in seen else 'absent'})"
)
if errors:
    for e in errors:
        print(e, file=sys.stderr)
    raise SystemExit(1)
