#!/usr/bin/env python3
"""Compare INCRBYFLOAT parsing, x87 addition, and output with live Valkey."""
import random
import sys

from compare import RespSocket


def main() -> int:
    valkey = RespSocket(int(sys.argv[1]))
    ferro = RespSocket(int(sys.argv[2]))
    rng = random.Random(0xF3A06A)
    mismatches = 0
    samples = []
    try:
        for endpoint in (valkey, ferro):
            endpoint.command([b"FLUSHALL"])
        for index in range(10_000):
            key = f"float:{index}".encode()
            family = index % 5
            if family == 0:
                initial = str(rng.randint(-(2**63), 2**63 - 1)).encode()
                increment = rng.choice([b"0.5", b"-0.5", b"1.25", b"-1.25"])
            elif family == 1:
                initial = f"{rng.choice(['-', ''])}{rng.random():.17f}".encode()
                increment = f"{rng.choice(['-', ''])}{rng.random():.17f}".encode()
            elif family == 2:
                initial = f"{rng.randint(1, 999999)}e{rng.randint(-4900, 4900)}".encode()
                increment = f"{rng.randint(1, 999999)}e{rng.randint(-4900, 4900)}".encode()
            elif family == 3:
                initial = f"-{rng.randint(1, 999999)}.{rng.randint(0, 99999999999999999):017d}e{rng.randint(-30, 30)}".encode()
                increment = f"{rng.choice(['-', ''])}{rng.randint(0, 99999999999999999):017d}e{rng.randint(-30, 30)}".encode()
            else:
                initial = rng.choice([b"1e-4900", b"-1e-4900", b"1e400", b"-1e400", b"0"])
                increment = rng.choice([b"1e-4900", b"-1e-4900", b"1e400", b"-1e400", b"0.00000000000000001"])
            for endpoint in (valkey, ferro):
                endpoint.command([b"SET", key, initial])
            left = valkey.command([b"INCRBYFLOAT", key, increment])
            right = ferro.command([b"INCRBYFLOAT", key, increment])
            if left != right:
                mismatches += 1
                if len(samples) < 20:
                    samples.append((index, initial, increment, left, right))
        print(f"targeted_incrbyfloat operations=10000 mismatches={mismatches} seeds=1 families=integer,binary_fraction,wide_exponent,negative_fraction,tiny_huge")
        for sample in samples:
            print(f"DIFF {sample!r}")
        return 1 if mismatches else 0
    finally:
        valkey.close()
        ferro.close()


if __name__ == "__main__":
    raise SystemExit(main())
