#!/usr/bin/env python3
"""Generate crates/server/src/command_flags.rs from Valkey 9.1.2 commands/*.json.

Flags only (no key specs). The output is a full command table plus the
lookup_valkey entry point; routing stays in command_table.rs.

Usage: gen-command-flags.py [--commands DIR] [--out FILE]
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import subprocess

FLAGS = [
    "ADMIN",
    "ALLOW_BUSY",
    "ALL_DBS",
    "ASKING",
    "BLOCKING",
    "DENYOOM",
    "FAST",
    "LOADING",
    "MAY_REPLICATE",
    "NOSCRIPT",
    "NO_ASYNC_LOADING",
    "NO_AUTH",
    "NO_MANDATORY_KEYS",
    "NO_MULTI",
    "ONLY_SENTINEL",
    "PROTECTED",
    "PUBSUB",
    "READONLY",
    "SENTINEL",
    "SKIP_COMMANDLOG",
    "SKIP_MONITOR",
    "STALE",
    "TOUCHES_ARBITRARY_KEYS",
    "WRITE",
]


def main() -> None:
    here = os.path.dirname(os.path.abspath(__file__))
    default_commands = os.path.normpath(
        os.path.join(here, "..", "..", "reference", "valkey-9.1.2", "src", "commands")
    )
    default_out = os.path.normpath(
        os.path.join(here, "..", "crates", "server", "src", "command_flags.rs")
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--commands", default=default_commands)
    parser.add_argument("--out", default=default_out)
    args = parser.parse_args()
    args.out = os.path.abspath(args.out)

    entries: dict[str, tuple[str, int, list[str]]] = {}
    for path in sorted(glob.glob(os.path.join(args.commands, "*.json"))):
        with open(path) as handle:
            spec = json.load(handle)
        for name, cmd in spec.items():
            container = cmd.get("container")
            full = f"{container}|{name}" if container else name
            full = full.lower()
            base = full.split("|")[0] if "|" in full else full
            flags = cmd.get("command_flags", [])
            unknown = [f for f in flags if f not in FLAGS]
            if unknown:
                raise SystemExit(f"{path}: unknown flags {unknown}")
            if full in entries:
                raise SystemExit(f"duplicate entry {full}")
            entries[full] = (base, int(cmd["arity"]), flags)

    lines = [
        "// Generated from valkey-9.1.2 src/commands/*.json by",
        "// scripts/gen-command-flags.py. DO NOT EDIT. Flags only, no key specs.",
        "",
    ]
    for bit, flag in enumerate(FLAGS):
        lines.append(f"pub(super) const CMD_{flag}: u32 = 1 << {bit};")
    lines += [
        "",
        "/// (full lower-case name, base, arity, flags) for every 9.1.2 command.",
        "pub(super) const COMMAND_FLAGS: &[(&str, &str, i32, u32)] = &[",
    ]
    for full in sorted(entries):
        base, arity, flags = entries[full]
        mask = " | ".join(f"CMD_{f}" for f in flags) or "0"
        lines.append(f'    ("{full}", "{base}", {arity}, {mask}),')
    lines += ["];", ""]
    lines += [
        "/// Full-table lookup (script_call, GETKEYS): every 9.1.2 command, routed or not.",
        "pub(super) fn lookup_valkey(name: &[u8]) -> Option<(&'static str, i32, u32)> {",
        "    COMMAND_FLAGS",
        "        .iter()",
        "        .find(|(full, _, _, _)| full.as_bytes() == name)",
        "        .map(|(_, base, arity, flags)| (*base, *arity, *flags))",
        "}",
    ]
    with open(args.out, "w") as handle:
        handle.write("\n".join(lines) + "\n")
    print(f"wrote {len(entries)} entries to {args.out}")
    # Keep the checked-in file rustfmt-clean (the table lines exceed the width).
    # cwd = the workspace root so `cargo fmt` works regardless of where the
    # script is invoked from.
    try:
        subprocess.run(
            ["cargo", "fmt", "--", args.out], check=True,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            cwd=os.path.join(here, ".."),
        )
        print("cargo fmt applied")
    except (OSError, subprocess.CalledProcessError):
        print("warning: cargo fmt not applied; run it manually")


if __name__ == "__main__":
    main()
