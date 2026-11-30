// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! CONFIG GET / CONFIG SET over a typed parameter table.
use super::*;

#[derive(Clone, Copy)]
enum Kind {
    Bool,
    Int(i64, i64),
    /// A memory size (`maxmemory`, `proto-max-bulk-len`) with its lower bound.
    Memory(u64),
    Enum(&'static [&'static str]),
    String,
    Notify,
    /// `save <seconds> <changes> ...` (config.c:setConfigSaveOption).
    Save,
    /// `shutdown-on-sigterm` / `shutdown-on-sigint` bit flags
    /// (config.c:shutdown_on_sig_enum with MULTI_ARG_CONFIG).
    ShutdownFlags,
}

struct Def {
    name: &'static str,
    alias: Option<&'static str>,
    kind: Kind,
    immutable: bool,
}

const MAXMEMORY_POLICIES: &[&str] = &[
    "volatile-lru",
    "volatile-lfu",
    "volatile-random",
    "volatile-ttl",
    "allkeys-lru",
    "allkeys-lfu",
    "allkeys-random",
    "noeviction",
];
const APPENDFSYNC_POLICIES: &[&str] = &["always", "everysec", "no"];
const RDB_COMPRESSION: &[&str] = &["yes", "no"];
const RDB_CHECKSUM: &[&str] = &["yes"];
const RDB_VERSION_CHECK: &[&str] = &["strict", "relaxed"];
const LOG_LEVELS: &[&str] = &["debug", "verbose", "notice", "warning", "nothing"];

// server.h:SHUTDOWN_* and config.c:shutdown_on_sig_enum.
pub(super) const SHUTDOWN_NOFLAGS: i32 = 0;
pub(super) const SHUTDOWN_SAVE: i32 = 1 << 0;
pub(super) const SHUTDOWN_NOSAVE: i32 = 1 << 1;
pub(super) const SHUTDOWN_NOW: i32 = 1 << 2;
pub(super) const SHUTDOWN_FORCE: i32 = 1 << 3;
pub(super) const SHUTDOWN_SAFE: i32 = 1 << 4;
pub(super) const SHUTDOWN_FAILOVER: i32 = 1 << 5;

/// (name, bit) in `config.c:shutdown_on_sig_enum` order. `default` is 0.
const SHUTDOWN_ON_SIG_ENUM: &[(&str, i32)] = &[
    ("default", SHUTDOWN_NOFLAGS),
    ("save", SHUTDOWN_SAVE),
    ("nosave", SHUTDOWN_NOSAVE),
    ("now", SHUTDOWN_NOW),
    ("force", SHUTDOWN_FORCE),
    ("safe", SHUTDOWN_SAFE),
    ("failover", SHUTDOWN_FAILOVER),
];

// The parameters of the pinned Valkey 9.1.2 `config.c` table (standardConfig static_configs)
// that this server stores, with their types and bounds.
const PROTECTED_ACTIONS: &[&str] = &["no", "yes", "local"];

const DEFS: &[Def] = &[
    // port of valkey-9.1.2 config.c:standardConfig (enable-protected-configs, enable-debug-command)
    Def {
        name: "enable-protected-configs",
        alias: None,
        kind: Kind::Enum(PROTECTED_ACTIONS),
        immutable: true,
    },
    Def {
        name: "enable-debug-command",
        alias: None,
        kind: Kind::Enum(PROTECTED_ACTIONS),
        immutable: true,
    },
    // port of valkey-9.1.2 config.c:standardConfig ("dir" is a PROTECTED_CONFIG special config)
    Def {
        name: "dir",
        alias: None,
        kind: Kind::String,
        immutable: false,
    },
    // port of valkey-9.1.2 config.c:setConfigSaveOption. FerroKV has no
    // periodic save scheduler yet; the points are honoured by the signal
    // shutdown path (`prepareForShutdown` semantics) and BGSAVE/SAVE are
    // explicit.
    Def {
        name: "save",
        alias: None,
        kind: Kind::Save,
        immutable: false,
    },
    // port of valkey-9.1.2 config.c:standardConfig (shutdown-on-sigint/sigterm)
    Def {
        name: "shutdown-on-sigint",
        alias: None,
        kind: Kind::ShutdownFlags,
        immutable: false,
    },
    Def {
        name: "shutdown-on-sigterm",
        alias: None,
        kind: Kind::ShutdownFlags,
        immutable: false,
    },
    Def {
        name: "dbfilename",
        alias: None,
        kind: Kind::String,
        immutable: false,
    },
    Def {
        name: "rdbcompression",
        alias: None,
        kind: Kind::Enum(RDB_COMPRESSION),
        immutable: false,
    },
    Def {
        name: "rdbchecksum",
        alias: None,
        kind: Kind::Enum(RDB_CHECKSUM),
        immutable: false,
    },
    // port of valkey-9.1.2 config.c:standardConfig (loglevel)
    Def {
        name: "loglevel",
        alias: None,
        kind: Kind::Enum(LOG_LEVELS),
        immutable: false,
    },
    // port of valkey-9.1.2 config.c:standardConfig (rdb-version-check, MODIFIABLE_CONFIG)
    Def {
        name: "rdb-version-check",
        alias: None,
        kind: Kind::Enum(RDB_VERSION_CHECK),
        immutable: false,
    },
    Def {
        name: "snapshot-slice-us",
        alias: None,
        kind: Kind::Int(1, 1_000_000),
        immutable: false,
    },
    // FerroKV-specific (ADR-0007 section 3): values above this many bytes are serialised
    // outside the sink lock under a per-value claim, and objects above it are recorded
    // before a write instead of cloned. Valkey has no such option.
    Def {
        name: "snapshot-clone-max-bytes",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    // ADR-0010 (c) 2b M8: the operator rollback for the copy-on-write clone
    // snapshot. `yes` (default) attaches clones at BGSAVE start; `no` uses the
    // 2a-iii attach-off path (no clones, the save still succeeds).
    Def {
        name: "snapshot-clone-attach",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    // Valkey's hidden DEBUG_CONFIG of the same name: microseconds the snapshot writer sleeps per
    // saved key. Used by the big-list latency harness to model a slow disk.
    Def {
        name: "rdb-key-save-delay",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    // G9 only (ADR-0010 (c) step 4e-2i): the writer-thread RDB byte-rate throttle.
    // 0 = unthrottled. Present only with the `gate-g9-throttle` feature, so
    // without it `lookup` rejects the name with Valkey's "Unknown option"
    // error and no other code path is compiled in.
    #[cfg(feature = "gate-g9-throttle")]
    Def {
        name: "snapshot-test-writer-bytes-per-sec",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "snapshot-min-duty-pct",
        alias: None,
        kind: Kind::Int(0, 100),
        immutable: false,
    },
    // ADR §2.5(a) (M9): the per-tick pump budget cap, independent of
    // `MAX_SLICES_PER_TICK`. FerroKV-specific. Stored as set; the tick uses
    // `max(cap, snapshot-slice-us)` (M1/L6/L1), so a smaller cap cannot starve
    // the save on a busy executor.
    Def {
        name: "snapshot-pump-cap-us",
        alias: None,
        kind: Kind::Int(1, 1_000_000),
        immutable: false,
    },
    // ADR §2.5(a) Q1(b) (4c-A O3): the hard ceiling on the head-remainder
    // budget, `max(slice, min(deficit, max(cap, min(ceiling, k*T_last))))`.
    // FerroKV-specific. Stored as set; a ceiling below `snapshot-pump-cap-us`
    // is inert (`max(cap, ·)` wins). The gate runs shipped defaults, so no
    // upper clamp ties it to the G10 invariant.
    Def {
        name: "snapshot-pump-max-us",
        alias: None,
        kind: Kind::Int(1, 1_000_000),
        immutable: false,
    },
    Def {
        name: "databases",
        alias: None,
        kind: Kind::Int(1, i32::MAX as i64),
        immutable: true,
    },
    // port of valkey-9.1.2 config.c:standardConfig (io-threads). FerroKV has no
    // I/O threads, so the real count is always 1. Unlike Valkey's runtime
    // MODIFIABLE_CONFIG entry, it is immutable here: a value above 1 could not
    // be honoured, so CONFIG SET refuses every value and startup accepts only
    // `--io-threads 1`.
    Def {
        name: "io-threads",
        alias: None,
        kind: Kind::Int(1, 256),
        immutable: true,
    },
    Def {
        name: "hz",
        alias: None,
        kind: Kind::Int(0, i32::MAX as i64),
        immutable: false,
    },
    Def {
        name: "proto-max-bulk-len",
        alias: None,
        kind: Kind::Memory(1024 * 1024),
        immutable: false,
    },
    Def {
        name: "maxmemory",
        alias: None,
        kind: Kind::Memory(0),
        immutable: false,
    },
    Def {
        name: "maxmemory-policy",
        alias: None,
        kind: Kind::Enum(MAXMEMORY_POLICIES),
        immutable: false,
    },
    Def {
        name: "repl-ping-replica-period",
        alias: Some("repl-ping-slave-period"),
        kind: Kind::Int(1, i32::MAX as i64),
        immutable: false,
    },
    Def {
        name: "replica-read-only",
        alias: Some("slave-read-only"),
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "notify-keyspace-events",
        alias: None,
        kind: Kind::Notify,
        immutable: false,
    },
    Def {
        name: "lazyfree-lazy-eviction",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "lazyfree-lazy-expire",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "lazyfree-lazy-server-del",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "lazyfree-lazy-user-del",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "lazyfree-lazy-user-flush",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "replica-lazy-flush",
        alias: Some("slave-lazy-flush"),
        kind: Kind::Bool,
        immutable: false,
    },
    // port of valkey-9.1.2 config.c:standardConfig (AOF parameters)
    Def {
        name: "appendonly",
        alias: None,
        kind: Kind::Bool,
        immutable: true,
    },
    Def {
        name: "appendfsync",
        alias: None,
        kind: Kind::Enum(APPENDFSYNC_POLICIES),
        immutable: false,
    },
    Def {
        name: "appenddirname",
        alias: None,
        kind: Kind::String,
        immutable: true,
    },
    Def {
        name: "appendfilename",
        alias: None,
        kind: Kind::String,
        immutable: true,
    },
    Def {
        name: "aof-load-truncated",
        alias: None,
        kind: Kind::Bool,
        immutable: false,
    },
    Def {
        name: "aof-use-rdb-preamble",
        alias: None,
        kind: Kind::Bool,
        immutable: true,
    },
    Def {
        name: "hash-max-listpack-entries",
        alias: Some("hash-max-ziplist-entries"),
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "hash-max-listpack-value",
        alias: Some("hash-max-ziplist-value"),
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "list-max-listpack-size",
        alias: Some("list-max-ziplist-size"),
        kind: Kind::Int(i32::MIN as i64, i32::MAX as i64),
        immutable: false,
    },
    Def {
        name: "list-compress-depth",
        alias: None,
        kind: Kind::Int(0, i32::MAX as i64),
        immutable: false,
    },
    Def {
        name: "zset-max-listpack-entries",
        alias: Some("zset-max-ziplist-entries"),
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "set-max-intset-entries",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "set-max-listpack-entries",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "set-max-listpack-value",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
];

/// ADR-0010 (c) step 4e-2h: the DEBUG CONFIG surface of the gate negative
/// proofs. Compiled only under the non-default `gate-negative-hooks` feature;
/// an empty slice otherwise, so the names are rejected as unknown options.
#[cfg(feature = "gate-negative-hooks")]
const GATE_NEGATIVE_DEFS: &[Def] = &[
    Def {
        name: "snapshot-test-disable-counter",
        alias: None,
        kind: Kind::String,
        immutable: false,
    },
    Def {
        name: "snapshot-test-attach-sleep-us",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "snapshot-test-copy-step-sleep-us",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
    Def {
        name: "snapshot-test-copy-step-spin-us",
        alias: None,
        kind: Kind::Int(0, i64::MAX),
        immutable: false,
    },
];
#[cfg(not(feature = "gate-negative-hooks"))]
const GATE_NEGATIVE_DEFS: &[Def] = &[];

/// Every registered parameter, including the feature-gated DEBUG surface.
fn all_defs() -> impl Iterator<Item = &'static Def> {
    DEFS.iter().chain(GATE_NEGATIVE_DEFS.iter())
}

// port of valkey-9.1.2 config.c:lookupConfig
/// PROTECTED_CONFIG flag of config.c's table: only `dbfilename` and `dir` carry it here.
fn is_protected(def: &Def) -> bool {
    matches!(def.name, "dbfilename" | "dir")
}

// port of valkey-9.1.2 config.c:isValidDBfilename (with util.c:pathIsBaseName)
pub(super) fn is_valid_dbfilename(value: &[u8]) -> Result<(), &'static str> {
    if value.is_empty() {
        return Err("dbfilename can't be empty");
    }
    if value.iter().any(|c| matches!(c, b'/' | b'\\')) {
        return Err("dbfilename can't be a path, just a filename");
    }
    Ok(())
}

fn lookup(name: &[u8]) -> Option<&'static Def> {
    all_defs().find(|def| {
        eq(name, def.name.as_bytes()) || def.alias.is_some_and(|alias| eq(name, alias.as_bytes()))
    })
}

// NOTIFY_* bits of server.h
pub(super) const NOTIFY_KEYSPACE: u32 = 1 << 0;
pub(super) const NOTIFY_KEYEVENT: u32 = 1 << 1;
pub(super) const NOTIFY_GENERIC: u32 = 1 << 2;
pub(super) const NOTIFY_STRING: u32 = 1 << 3;
pub(super) const NOTIFY_LIST: u32 = 1 << 4;
pub(super) const NOTIFY_SET: u32 = 1 << 5;
pub(super) const NOTIFY_HASH: u32 = 1 << 6;
pub(super) const NOTIFY_ZSET: u32 = 1 << 7;
pub(super) const NOTIFY_EXPIRED: u32 = 1 << 8;
pub(super) const NOTIFY_EVICTED: u32 = 1 << 9;
pub(super) const NOTIFY_STREAM: u32 = 1 << 10;
pub(super) const NOTIFY_KEY_MISS: u32 = 1 << 11;
pub(super) const NOTIFY_MODULE: u32 = 1 << 13;
pub(super) const NOTIFY_NEW: u32 = 1 << 14;
pub(super) const NOTIFY_ALL: u32 = NOTIFY_GENERIC
    | NOTIFY_STRING
    | NOTIFY_LIST
    | NOTIFY_SET
    | NOTIFY_HASH
    | NOTIFY_ZSET
    | NOTIFY_EXPIRED
    | NOTIFY_EVICTED
    | NOTIFY_STREAM
    | NOTIFY_MODULE;

// port of valkey-9.1.2 notify.c:keyspaceEventsStringToFlags
pub(super) fn keyspace_events_string_to_flags(classes: &[u8]) -> Option<u32> {
    let mut flags = 0;
    for class in classes {
        flags |= match class {
            b'A' => NOTIFY_ALL,
            b'g' => NOTIFY_GENERIC,
            b'$' => NOTIFY_STRING,
            b'l' => NOTIFY_LIST,
            b's' => NOTIFY_SET,
            b'h' => NOTIFY_HASH,
            b'z' => NOTIFY_ZSET,
            b'x' => NOTIFY_EXPIRED,
            b'e' => NOTIFY_EVICTED,
            b'K' => NOTIFY_KEYSPACE,
            b'E' => NOTIFY_KEYEVENT,
            b't' => NOTIFY_STREAM,
            b'm' => NOTIFY_KEY_MISS,
            b'd' => NOTIFY_MODULE,
            b'n' => NOTIFY_NEW,
            _ => return None,
        };
    }
    Some(flags)
}

// port of valkey-9.1.2 notify.c:keyspaceEventsFlagsToString
fn keyspace_events_flags_to_string(flags: u32) -> Vec<u8> {
    let mut res = Vec::new();
    if flags & NOTIFY_ALL == NOTIFY_ALL {
        res.push(b'A');
    } else {
        for (bit, ch) in [
            (NOTIFY_GENERIC, b'g'),
            (NOTIFY_STRING, b'$'),
            (NOTIFY_LIST, b'l'),
            (NOTIFY_SET, b's'),
            (NOTIFY_HASH, b'h'),
            (NOTIFY_ZSET, b'z'),
            (NOTIFY_EXPIRED, b'x'),
            (NOTIFY_EVICTED, b'e'),
            (NOTIFY_STREAM, b't'),
            (NOTIFY_MODULE, b'd'),
            (NOTIFY_NEW, b'n'),
        ] {
            if flags & bit != 0 {
                res.push(ch);
            }
        }
    }
    for (bit, ch) in [
        (NOTIFY_KEYSPACE, b'K'),
        (NOTIFY_KEYEVENT, b'E'),
        (NOTIFY_KEY_MISS, b'm'),
    ] {
        if flags & bit != 0 {
            res.push(ch);
        }
    }
    res
}

// port of valkey-9.1.2 util.c:memtoull (the unit suffixes of memory parameters)
pub(super) fn memtoull(value: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(value).ok()?;
    let digits_end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(digits_end);
    let multiplier: u64 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return None,
    };
    if number.is_empty() {
        return None;
    }
    number.parse::<u64>().ok()?.checked_mul(multiplier)
}

/// Which shutdown flags a `shutdown-on-sig*` value holds
/// (config.c:configEnumGetValue with `bitflags`). The stored value is the
/// canonical single-space text, so splitting on any whitespace is equivalent.
pub(super) fn shutdown_flags(value: &[u8]) -> i32 {
    let mut flags = SHUTDOWN_NOFLAGS;
    for word in split_config_args(value) {
        if let Some((_, bit)) = SHUTDOWN_ON_SIG_ENUM
            .iter()
            .find(|(name, _)| eq(word, name.as_bytes()))
        {
            flags |= bit;
        }
    }
    flags
}

/// Split a MULTI_ARG_CONFIG value the way `loadServerConfigFromString` does for
/// a config file / command-line option: `sdssplitargs`, i.e. any ASCII
/// whitespace separates words and empty words are dropped
/// (`config.c:loadServerConfigFromString`). Used by the CLI and config-file
/// (wrapper) paths.
fn split_config_args(value: &[u8]) -> Vec<&[u8]> {
    value
        .split(ascii_isspace)
        .filter(|word| !word.is_empty())
        .collect()
}

/// C `isspace` for the ASCII range: unlike Rust's `is_ascii_whitespace`, it
/// also treats vertical tab (`\v`, 0x0B) as whitespace. `sdssplitargs`,
/// `sdstrim` and `strtoll` all use it.
fn ascii_isspace(byte: &u8) -> bool {
    *byte == b'\x0b' || byte.is_ascii_whitespace()
}

/// Split a MULTI_ARG_CONFIG value the way `configSetCommand` does:
/// `sdssplitlen(value, " ", 1)` (`config.c:performInterfaceSet`), i.e. literal
/// single spaces, keeping empty tokens. An empty value has zero tokens because
/// `sdssplitlen` returns an empty array for length 0.
fn split_config_set_args(value: &[u8]) -> Vec<&[u8]> {
    if value.is_empty() {
        Vec::new()
    } else {
        value.split(|b| *b == b' ').collect()
    }
}

/// Validate a `shutdown-on-sig*` token list and return its canonical text
/// (config.c:configEnumGetValue + `isValidShutdownOnSigFlags`).
fn shutdown_flags_from_tokens(tokens: &[&[u8]]) -> Result<Vec<u8>, String> {
    // configEnumGetValue: `argc == 0` (and an empty token, which matches no
    // enum name) is invalid for a bitflags enum.
    if tokens.is_empty() {
        return Err(shutdown_flags_error());
    }
    let mut flags = SHUTDOWN_NOFLAGS;
    for word in tokens {
        let Some((_, bit)) = SHUTDOWN_ON_SIG_ENUM
            .iter()
            .find(|(name, _)| eq(word, name.as_bytes()))
        else {
            return Err(shutdown_flags_error());
        };
        flags |= bit;
    }
    if flags & SHUTDOWN_NOSAVE != 0 && flags & SHUTDOWN_SAVE != 0 {
        return Err("shutdown options SAVE and NOSAVE can't be used simultaneously".to_string());
    }
    Ok(shutdown_flags_text(flags))
}

/// Canonical `shutdown-on-sig*` text from the CLI/config-file grammar
/// (`sdssplitargs`: any whitespace, empty words dropped).
pub(super) fn canonical_shutdown_flags(value: &[u8]) -> Result<Vec<u8>, String> {
    shutdown_flags_from_tokens(&split_config_args(value))
}

/// Canonical `shutdown-on-sig*` text from the CONFIG SET grammar
/// (`sdssplitlen` on literal single spaces, empty tokens kept).
fn canonical_shutdown_flags_set(value: &[u8]) -> Result<Vec<u8>, String> {
    shutdown_flags_from_tokens(&split_config_set_args(value))
}

fn shutdown_flags_error() -> String {
    format!(
        "argument(s) must be one of the following: {}",
        SHUTDOWN_ON_SIG_ENUM
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Canonical text for a shutdown flag set (config.c:configEnumGetName): the
/// enum table order, `default` for 0 (config.c:shutdown_on_sig_enum).
fn shutdown_flags_text(flags: i32) -> Vec<u8> {
    if flags == SHUTDOWN_NOFLAGS {
        return b"default".to_vec();
    }
    let mut names = Vec::new();
    let mut unmatched = flags;
    for (name, bit) in SHUTDOWN_ON_SIG_ENUM {
        if *bit != 0 && *bit == (unmatched & *bit) {
            if !names.is_empty() {
                names.push(b' ');
            }
            names.extend_from_slice(name.as_bytes());
            unmatched &= !*bit;
        }
    }
    if unmatched != 0 || names.is_empty() {
        return b"unknown".to_vec();
    }
    names
}

/// Parse a `save` token list exactly as `config.c:setConfigSaveOption` does:
/// the token count must be even, every token must be fully consumed by
/// `strtoll(.., 10)`, seconds must be `>= 1` and changes `>= 0`.
fn save_points_from_tokens(tokens: &[&[u8]]) -> Option<Vec<(i64, i64)>> {
    if !tokens.len().is_multiple_of(2) {
        return None;
    }
    let mut values = Vec::with_capacity(tokens.len());
    for (index, token) in tokens.iter().enumerate() {
        let value = strtoll_full(token)?;
        if (index & 1 == 0 && value < 1) || (index & 1 == 1 && value < 0) {
            return None;
        }
        values.push(value);
    }
    Some(values.chunks(2).map(|pair| (pair[0], pair[1])).collect())
}

/// Parse the canonical/stored `save` text (single spaces); `Some([])` is
/// `save ""` (config.c:setConfigSaveOption). Used by the signal shutdown path
/// and the config-file/CLI grammar.
pub(super) fn parse_save_points(value: &[u8]) -> Option<Vec<(i64, i64)>> {
    save_points_from_tokens(&split_config_args(value))
}

/// C `strtoll(value, &end, 10)`: skip leading ASCII whitespace, take an
/// optional sign, then decimal digits. Returns the parsed value and the end
/// offset. `setConfigSaveOption` ignores `errno`, so an out-of-range value
/// clamps to `i64::MAX`/`i64::MIN` instead of failing. `None` when no digits
/// were consumed (C leaves `end` at the start; the caller then rejects because
/// `*end != '\0'`). The empty token is the exception: C returns 0 with
/// `end` pointing at its `'\0'`.
fn strtoll(value: &[u8]) -> Option<(i64, usize)> {
    let mut index = 0;
    while index < value.len() && ascii_isspace(&value[index]) {
        index += 1;
    }
    let negative = match value.get(index) {
        Some(b'+') => {
            index += 1;
            false
        }
        Some(b'-') => {
            index += 1;
            true
        }
        _ => false,
    };
    let digits_start = index;
    let mut magnitude: u128 = 0;
    while index < value.len() && value[index].is_ascii_digit() {
        magnitude = magnitude
            .saturating_mul(10)
            .saturating_add(u128::from(value[index] - b'0'));
        index += 1;
    }
    if index == digits_start {
        return if value.is_empty() { Some((0, 0)) } else { None };
    }
    let limit = if negative {
        i64::MAX as u128 + 1
    } else {
        i64::MAX as u128
    };
    let clamped = magnitude.min(limit);
    let parsed = if negative {
        if clamped == i64::MAX as u128 + 1 {
            i64::MIN
        } else {
            -(clamped as i64)
        }
    } else {
        clamped as i64
    };
    Some((parsed, index))
}

/// `strtoll` restricted to a token the parser consumed completely
/// (`*end == '\0'`, the check in `setConfigSaveOption`).
fn strtoll_full(value: &[u8]) -> Option<i64> {
    match strtoll(value) {
        Some((parsed, end)) if end == value.len() => Some(parsed),
        _ => None,
    }
}

/// Canonical `save` text from the config-file/CLI grammar (`sdssplitargs`:
/// any whitespace, empty words dropped).
pub(super) fn canonical_save_points(value: &[u8]) -> Result<Vec<u8>, &'static str> {
    save_points_from_tokens(&split_config_args(value))
        .map(|points| save_points_text(&points))
        .ok_or("Invalid save parameters")
}

/// Canonical `save` text from the command-line/config-file argument vector.
/// Valkey's `loadServerConfigFromString` re-splits a MULTI_ARG value only when
/// the line has exactly one value argument (`--save "900 1 300 10"`); with two
/// or more (`--save "900 1" "300 10"`) each argument is one token, so an
/// embedded space makes `strtoll` leave a non-terminator and the value is
/// rejected. An empty vector or a single empty argument is `save ""`.
pub(super) fn canonical_save_points_args(args: &[&[u8]]) -> Result<Vec<u8>, &'static str> {
    if args.len() == 1 {
        canonical_save_points(args[0])
    } else {
        save_points_from_tokens(args)
            .map(|points| save_points_text(&points))
            .ok_or("Invalid save parameters")
    }
}

/// Canonical `save` text from the CONFIG SET grammar (`sdssplitlen` on literal
/// single spaces, empty tokens kept).
fn canonical_save_points_set(value: &[u8]) -> Result<Vec<u8>, &'static str> {
    save_points_from_tokens(&split_config_set_args(value))
        .map(|points| save_points_text(&points))
        .ok_or("Invalid save parameters")
}

pub(super) fn save_points_text(points: &[(i64, i64)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (index, (seconds, changes)) in points.iter().enumerate() {
        if index > 0 {
            out.push(b' ');
        }
        out.extend_from_slice(format!("{seconds} {changes}").as_bytes());
    }
    out
}

impl Server {
    // port of valkey-9.1.2 config.c:allowProtectedAction (`config` is the stored enum text)
    pub(super) fn allow_protected_action(&self, name: &[u8], client_is_local: bool) -> bool {
        match self.config.get(name).map(Vec::as_slice) {
            Some(b"yes") => true,
            Some(b"local") => client_is_local,
            _ => false,
        }
    }

    // port of valkey-9.1.2 config.c:configGetCommand
    pub(super) fn config_get(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        let mut matches: Vec<(Vec<u8>, &'static Def)> = Vec::new();
        for pattern in &a[2..] {
            if !pattern.iter().any(|c| matches!(c, b'[' | b'*' | b'?')) {
                if matches.iter().any(|(name, _)| eq(name, pattern)) {
                    continue;
                }
                if let Some(def) = lookup(pattern) {
                    matches.push((pattern.clone(), def));
                }
                continue;
            }
            for def in all_defs() {
                for key in std::iter::once(def.name).chain(def.alias) {
                    if matches.iter().any(|(name, _)| eq(name, key.as_bytes())) {
                        continue;
                    }
                    if glob(&pattern.to_ascii_lowercase(), key.as_bytes()) {
                        matches.push((key.as_bytes().to_vec(), def));
                    }
                }
            }
        }
        matches.sort_by(|left, right| left.0.cmp(&right.0));
        let mut out = format!("*{}\r\n", matches.len() * 2).into_bytes();
        for (name, def) in matches {
            let value = self
                .config
                .get(def.name.as_bytes())
                .cloned()
                .unwrap_or_default();
            out.extend(bulk(&name));
            out.extend(bulk(&value));
        }
        out
    }

    // port of valkey-9.1.2 config.c:configSetCommand
    pub(super) fn config_set(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        // configSetCommand requires an even number of name/value arguments
        // (`c->argc & 1`). A MULTI_ARG_CONFIG value is still one argument in
        // that grammar: `CONFIG SET shutdown-on-sigterm "nosave now"`.
        if a.len() & 1 == 1 {
            return syntax();
        }
        let count = (a.len() - 2) / 2;
        let mut found: Vec<&'static Def> = Vec::with_capacity(count);
        let mut invalid_arg_name: Option<&[u8]> = None;
        let mut errstr: Option<String> = None;
        let mut err_arg_name: Option<Vec<u8>> = None;
        for i in 0..count {
            let name = &a[2 + i * 2];
            let Some(def) = lookup(name) else {
                invalid_arg_name.get_or_insert(name);
                continue;
            };
            if invalid_arg_name.is_some() || errstr.is_some() {
                continue;
            }
            if def.immutable
                || (is_protected(def)
                    && !self.allow_protected_action(b"enable-protected-configs", self.caller_local))
            {
                errstr = Some(
                    if def.immutable {
                        "can't set immutable config"
                    } else {
                        "can't set protected config"
                    }
                    .to_string(),
                );
                err_arg_name = Some(name.clone());
                continue;
            }
            if found.iter().any(|earlier| std::ptr::eq(*earlier, def)) {
                errstr = Some("duplicate parameter".to_string());
                err_arg_name = Some(name.clone());
                continue;
            }
            found.push(def);
        }
        if let Some(name) = invalid_arg_name {
            return err(format!(
                "ERR Unknown option or number of arguments for CONFIG SET - '{}'",
                String::from_utf8_lossy(name)
            )
            .as_bytes());
        }
        if let Some(message) = errstr {
            return Self::config_set_failed(&err_arg_name.unwrap_or_default(), Some(&message));
        }
        // Set all new values; restore the previous ones when one of them is refused.
        let backup: Vec<(Vec<u8>, Vec<u8>)> = found
            .iter()
            .map(|def| {
                (
                    def.name.as_bytes().to_vec(),
                    self.config
                        .get(def.name.as_bytes())
                        .cloned()
                        .unwrap_or_default(),
                )
            })
            .collect();
        for (i, def) in found.iter().enumerate() {
            match Self::parse_config_value(def, &a[3 + i * 2]) {
                Ok(value) => {
                    if def.name == "dir" {
                        // port of valkey-9.1.2 config.c:setConfigDirOption (the working directory
                        // that holds the RDB file; the process keeps its own directory)
                        let path =
                            std::path::PathBuf::from(String::from_utf8_lossy(&value).as_ref());
                        let target = self.snapshot_dir.join(&path);
                        if !target.is_dir() {
                            for (name, value) in backup {
                                self.config.insert(name, value);
                            }
                            return Self::config_set_failed(
                                def.name.as_bytes(),
                                Some("No such file or directory"),
                            );
                        }
                        self.snapshot_dir = target;
                    }
                    self.config.insert(def.name.as_bytes().to_vec(), value);
                }
                Err(message) => {
                    for (name, value) in backup {
                        self.config.insert(name, value);
                    }
                    return Self::config_set_failed(def.name.as_bytes(), Some(&message));
                }
            }
        }
        // ADR-0010 (c) 4c-B B6 fix round 1: validate the gate-negative hook
        // combination BEFORE any derived state is applied, so a refused SET
        // cannot leave `snapshot_pump_max_us`, the hash limits or any other
        // derived field holding the new values.
        #[cfg(feature = "gate-negative-hooks")]
        if let Err((name, message)) = self.validate_gate_negative_config() {
            for (name, value) in backup {
                self.config.insert(name, value);
            }
            return Self::config_set_failed(name, Some(message));
        }
        // Apply functions: hz is clamped to [1, 500] (config.c:updateHZ).
        if let Some(hz) = self.config.get(b"hz".as_slice()).and_then(|v| i64v(v)) {
            self.config
                .insert(b"hz".to_vec(), hz.clamp(1, 500).to_string().into_bytes());
        }
        if let Some(slice) = self
            .config
            .get(b"snapshot-slice-us".as_slice())
            .and_then(|v| i64v(v))
        {
            self.snapshot_slice_us = slice as u64;
        }
        if let Some(delay) = self
            .config
            .get(b"rdb-key-save-delay".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::snapshot_stream::WRITER_CHUNK_DELAY_US
                .store(delay as u64, std::sync::atomic::Ordering::Relaxed);
        }
        // G9 only: latch the writer-thread RDB byte rate. The writer reads it
        // when it starts, so the value applies to the next BGSAVE (like
        // `snapshot-clone-attach`). 0 restores unthrottled.
        #[cfg(feature = "gate-g9-throttle")]
        if let Some(rate) = self
            .config
            .get(b"snapshot-test-writer-bytes-per-sec".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                .store(rate as u64, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(pct) = self
            .config
            .get(b"snapshot-min-duty-pct".as_slice())
            .and_then(|v| i64v(v))
        {
            self.snapshot_min_duty_pct = pct as u64;
        }
        if let Some(cap) = self
            .config
            .get(b"snapshot-pump-cap-us".as_slice())
            .and_then(|v| i64v(v))
        {
            // M1/L6/L1: store the operator's value as set. A cap below
            // `snapshot-slice-us` cannot starve the duty floor because the
            // effective cap is `max(cap, slice)`, computed at use in
            // `snapshot_tick`. CONFIG GET therefore reports the operator's
            // value, and a later slice change does not rewrite it.
            self.snapshot_pump_cap_us = cap as u64;
        }
        if let Some(max_us) = self
            .config
            .get(b"snapshot-pump-max-us".as_slice())
            .and_then(|v| i64v(v))
        {
            // Stored as set (CONFIG GET reports the operator's value). The
            // ceiling is enforced at use by `pump_budget_us`.
            self.snapshot_pump_max_us = max_us as u64;
        }
        // M8: the clone-attach rollback. `start_bgsave` also re-reads it so the
        // next save honours an operator SET.
        if let Some(value) = self.config.get(b"snapshot-clone-attach".as_slice()) {
            self.clone_attach = eq(value, b"yes");
        }
        // port of valkey-9.1.2 config.c:standardConfig (hash limits are plain ints
        // read when a hash is created or converted): they apply to new hashes only.
        if let Some(entries) = self
            .config
            .get(b"hash-max-listpack-entries".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::hash::set_max_listpack_entries(entries);
        }
        if let Some(value) = self
            .config
            .get(b"hash-max-listpack-value".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::hash::set_max_listpack_value(value);
        }
        // port of valkey-9.1.2 config.c:standardConfig (set limits are plain ints
        // read when a set is created or converted): they apply to new sets only.
        if let Some(entries) = self
            .config
            .get(b"set-max-intset-entries".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::set::set_max_intset_entries(entries);
        }
        if let Some(entries) = self
            .config
            .get(b"set-max-listpack-entries".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::set::set_max_listpack_entries(entries);
        }
        if let Some(value) = self
            .config
            .get(b"set-max-listpack-value".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::set::set_max_listpack_value(value);
        }
        // port of valkey-9.1.2 config.c:standardConfig (list-max-listpack-size and
        // list-compress-depth are plain ints read when a list is created or converted):
        // they apply to new lists only, a live list keeps the fill and depth it was built with.
        if let Some(fill) = self
            .config
            .get(b"list-max-listpack-size".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::list::set_max_listpack_size(fill as i32);
        }
        if let Some(depth) = self
            .config
            .get(b"list-compress-depth".as_slice())
            .and_then(|v| i64v(v))
        {
            keyspace::list::set_compress_depth(depth as i32);
        }
        // port of valkey-9.1.2 config.c:setConfigNotifyKeyspaceEventsOption (the parsed flags are cached
        // so that a write's `notifyKeyspaceEvent` is one mask test)
        self.notify_flags = self
            .config
            .get(b"notify-keyspace-events".as_slice())
            .and_then(|v| keyspace_events_string_to_flags(v))
            .unwrap_or(0);
        // port of valkey-9.1.2 config.c:updateAppendFsync
        if let Some(aof) = &mut self.aof
            && let Some(value) = self.config.get(b"appendfsync".as_slice())
            && let Some(policy) = aof::FsyncPolicy::parse(value)
        {
            aof.set_policy(policy);
        }
        // port of valkey-9.1.2 config.c:standardConfig (rdbcompression is read by
        // `rdbSaveRawString` on every save): keep the file encoder's flag in
        // sync, so CONFIG SET takes effect on the next SAVE/BGSAVE (the save
        // entry point re-syncs as well, covering startup flags).
        keyspace::snapshot_stream::set_rdb_compression(
            self.config
                .get(b"rdbcompression".as_slice())
                .is_none_or(|v| eq(v, b"yes")),
        );
        // ADR-0010 (c) step 4e-2h / 4c-B B6: the feature-gated DEBUG surface.
        // A refused spin/sleep combination reverts the stored config and keeps
        // the first mode active.
        #[cfg(feature = "gate-negative-hooks")]
        if let Err((name, message)) = self.apply_gate_negative_config() {
            for (name, value) in backup {
                self.config.insert(name, value);
            }
            return Self::config_set_failed(name, Some(message));
        }
        simple(b"OK")
    }

    fn config_set_failed(name: &[u8], message: Option<&str>) -> Vec<u8> {
        let name = String::from_utf8_lossy(name);
        match message {
            Some(message) => err(format!(
                "ERR CONFIG SET failed (possibly related to argument '{name}') - {message}"
            )
            .as_bytes()),
            None => err(
                format!("ERR CONFIG SET failed (possibly related to argument '{name}')").as_bytes(),
            ),
        }
    }

    // The typed setters of config.c (boolConfigSet, numericConfigSet, enumConfigSet and the
    // notify-keyspace-events special setter); returns the canonical stored text.
    fn parse_config_value(def: &Def, value: &[u8]) -> Result<Vec<u8>, String> {
        match def.kind {
            Kind::Bool => {
                if eq(value, b"yes") {
                    Ok(b"yes".to_vec())
                } else if eq(value, b"no") {
                    Ok(b"no".to_vec())
                } else {
                    Err("argument must be 'yes' or 'no'".to_string())
                }
            }
            Kind::Int(min, max) => {
                let Some(parsed) = string2ll(value) else {
                    return Err("argument couldn't be parsed into an integer".to_string());
                };
                if parsed < min || parsed > max {
                    return Err(format!(
                        "argument must be between {min} and {max} inclusive"
                    ));
                }
                Ok(parsed.to_string().into_bytes())
            }
            Kind::Memory(min) => {
                let Some(parsed) = memtoull(value) else {
                    return Err("argument must be a memory value".to_string());
                };
                // A list element must stay below 4 GiB - 1 MiB (the quicklist's node size is
                // 32 bits), so the bulk length is capped there: a larger value is refused.
                if def.name == "proto-max-bulk-len"
                    && parsed >= keyspace::list::MAX_ELEMENT_SIZE as u64
                {
                    return Err(format!(
                        "argument must be between {min} and {} inclusive",
                        keyspace::list::MAX_ELEMENT_SIZE - 1
                    ));
                }
                if parsed < min {
                    return Err(format!(
                        "argument must be between {min} and {} inclusive",
                        if def.name == "maxmemory" {
                            u64::MAX
                        } else {
                            i64::MAX as u64
                        }
                    ));
                }
                Ok(parsed.to_string().into_bytes())
            }
            Kind::Enum(names) => names
                .iter()
                .find(|name| eq(value, name.as_bytes()))
                .map(|name| name.as_bytes().to_vec())
                .ok_or_else(|| {
                    format!(
                        "argument(s) must be one of the following: {}",
                        names.join(", ")
                    )
                }),
            Kind::String => {
                if def.name == "dbfilename" {
                    is_valid_dbfilename(value).map_err(str::to_string)?;
                }
                Ok(value.to_vec())
            }
            Kind::Notify => keyspace_events_string_to_flags(value)
                .map(keyspace_events_flags_to_string)
                .ok_or_else(|| "Invalid event class character. Use 'Ag$lshzxeKEtmdn'.".to_string()),
            Kind::Save => canonical_save_points_set(value).map_err(str::to_string),
            Kind::ShutdownFlags => canonical_shutdown_flags_set(value),
        }
    }
}

#[cfg(test)]
mod protected_tests {
    use super::*;

    fn set(server: &mut Server, name: &[u8], value: &[u8]) -> Vec<u8> {
        server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            name.to_vec(),
            value.to_vec(),
        ])
    }

    #[test]
    fn dbfilename_must_be_a_plain_file_name() {
        assert_eq!(is_valid_dbfilename(b""), Err("dbfilename can't be empty"));
        for bad in [&b"/etc/passwd"[..], b"a/b", b"..\\x"] {
            assert_eq!(
                is_valid_dbfilename(bad),
                Err("dbfilename can't be a path, just a filename")
            );
        }
        assert_eq!(is_valid_dbfilename(b"x.rdb"), Ok(()));
    }

    /// ADR-0010 (c) step 4e-2h: without `gate-negative-hooks` the names do not
    /// exist, so CONFIG SET rejects them and the counter is still reported.
    #[cfg(not(feature = "gate-negative-hooks"))]
    #[test]
    fn gate_negative_config_names_are_rejected_without_the_feature() {
        let mut server = Server::new();
        for name in [
            b"snapshot-test-disable-counter".as_slice(),
            b"snapshot-test-attach-sleep-us",
            b"snapshot-test-copy-step-sleep-us",
            b"snapshot-test-copy-step-spin-us",
        ] {
            let reply = set(&mut server, name, b"0");
            let text = String::from_utf8_lossy(&reply);
            assert!(
                text.contains("Unknown option"),
                "{} must be unknown without the feature: {text}",
                String::from_utf8_lossy(name)
            );
        }
        assert!(
            server
                .info_persistence()
                .contains("snapshot_clone_bytes_peak:")
        );
    }

    #[test]
    fn protected_configs_need_enable_protected_configs() {
        let mut server = Server::new();
        let reply = set(&mut server, b"dbfilename", b"x.rdb");
        assert!(
            String::from_utf8_lossy(&reply).contains("can't set protected config"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        assert!(String::from_utf8_lossy(&set(&mut server, b"dir", b"/")).contains("protected"));
        server
            .config
            .insert(b"enable-protected-configs".to_vec(), b"yes".to_vec());
        assert_eq!(set(&mut server, b"dbfilename", b"x.rdb"), b"+OK\r\n");
        let reply = set(&mut server, b"dbfilename", b"/etc/passwd");
        assert!(
            String::from_utf8_lossy(&reply).contains("can't be a path"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        assert_eq!(
            server.config.get(b"dbfilename".as_slice()),
            Some(&b"x.rdb".to_vec())
        );
        // `local` allows only a local caller.
        server
            .config
            .insert(b"enable-protected-configs".to_vec(), b"local".to_vec());
        server.caller_local = false;
        assert!(
            String::from_utf8_lossy(&set(&mut server, b"dbfilename", b"y.rdb"))
                .contains("protected")
        );
        server.caller_local = true;
        assert_eq!(set(&mut server, b"dbfilename", b"y.rdb"), b"+OK\r\n");
        // The enable-* options themselves are immutable.
        assert!(
            String::from_utf8_lossy(&set(&mut server, b"enable-debug-command", b"yes"))
                .contains("immutable")
        );
    }
}

/// ADR-0010 (c) step 4e-2i G9: the writer-throttle config surface is present
/// only with the `gate-g9-throttle` feature.
#[cfg(test)]
mod g9_throttle_config_tests {
    use super::*;

    fn set(server: &mut Server, name: &[u8], value: &[u8]) -> Vec<u8> {
        server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            name.to_vec(),
            value.to_vec(),
        ])
    }

    /// ADR-0010 (c) 4e-2i fix1: the throttle rate is process-global; share the
    /// snapshot tests' G9 lock so a single-process `cargo test` cannot race.
    #[cfg(feature = "gate-g9-throttle")]
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        crate::snapshot::G9_TEST_SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Without the feature the name is unknown: CONFIG SET rejects it and the
    /// keyspace writer has no throttle code compiled at all.
    #[cfg(not(feature = "gate-g9-throttle"))]
    #[test]
    fn without_feature_the_throttle_name_is_rejected() {
        let mut server = Server::new();
        let reply = set(
            &mut server,
            b"snapshot-test-writer-bytes-per-sec",
            b"1048576",
        );
        let text = String::from_utf8_lossy(&reply);
        assert!(
            text.contains("Unknown option or number of arguments for CONFIG SET"),
            "{text}"
        );
    }

    /// With the feature the name is accepted and applied to the writer's
    /// process-global rate; 0 restores unthrottled.
    #[cfg(feature = "gate-g9-throttle")]
    #[test]
    fn with_feature_the_throttle_name_is_accepted_and_applied() {
        let _serial = serial();
        let mut server = Server::new();
        let reply = set(
            &mut server,
            b"snapshot-test-writer-bytes-per-sec",
            b"1048576",
        );
        assert_eq!(reply, b"+OK\r\n");
        assert_eq!(
            keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                .load(std::sync::atomic::Ordering::Relaxed),
            1_048_576
        );
        let reply = set(&mut server, b"snapshot-test-writer-bytes-per-sec", b"0");
        assert_eq!(reply, b"+OK\r\n");
        assert_eq!(
            keyspace::snapshot_stream::WRITER_TEST_BYTES_PER_SEC
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }
}

/// ADR-0010 (c) step 4 sigterm: the `save` and `shutdown-on-sig*` grammar of
/// valkey-9.1.2 config.c.
#[cfg(test)]
mod shutdown_config_tests {
    use super::*;

    fn set(server: &mut Server, name: &[u8], value: &[u8]) -> Vec<u8> {
        server.config_set(&[
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            name.to_vec(),
            value.to_vec(),
        ])
    }

    #[test]
    fn save_points_are_validated_and_canonical() {
        assert_eq!(parse_save_points(b""), Some(Vec::new()));
        assert_eq!(parse_save_points(b"900 1"), Some(vec![(900, 1)]));
        assert_eq!(
            parse_save_points(b"900 1  300 10"),
            Some(vec![(900, 1), (300, 10)])
        );
        assert_eq!(parse_save_points(b"900"), None);
        assert_eq!(parse_save_points(b"0 1"), None);
        assert_eq!(parse_save_points(b"900 -1"), None);
        assert_eq!(parse_save_points(b"x 1"), None);
        let mut server = Server::new();
        assert_eq!(set(&mut server, b"save", b"900 1 300 10"), b"+OK\r\n");
        assert_eq!(
            server.config.get(b"save".as_slice()),
            Some(&b"900 1 300 10".to_vec())
        );
        let reply = set(&mut server, b"save", b"900");
        assert!(
            String::from_utf8_lossy(&reply).contains("Invalid save parameters"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
    }

    /// `CONFIG SET` splits a MULTI_ARG value with `sdssplitlen(value, " ", 1)`
    /// (`config.c:performInterfaceSet`): literal single spaces, empty tokens
    /// kept. The config-file/CLI path instead uses `sdssplitargs`, which drops
    /// empty words. This difference is real in Valkey 9.1.2 (verified against
    /// the reference binary); follow it rather than making the two agree.
    #[test]
    fn save_config_set_splits_on_literal_single_spaces() {
        // Double space -> ["900", "", "1"]: odd token count, rejected.
        let mut server = Server::new();
        let reply = set(&mut server, b"save", b"900  1");
        assert!(
            String::from_utf8_lossy(&reply).contains("Invalid save parameters"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        // Trailing space -> ["900", ""]: strtoll("") is 0, accepted.
        assert_eq!(set(&mut server, b"save", b"900 "), b"+OK\r\n");
        assert_eq!(
            server.config.get(b"save".as_slice()),
            Some(&b"900 0".to_vec())
        );
        // The config-file/CLI path (sdssplitargs) is the opposite.
        assert_eq!(canonical_save_points(b"900  1").unwrap(), b"900 1".to_vec());
        assert_eq!(
            canonical_save_points(b"900 "),
            Err("Invalid save parameters")
        );
    }

    /// valkey-9.1.2 config.c:setConfigSaveOption parses with C `strtoll`
    /// (base 10) and ignores `errno`: a leading `+` and leading zeroes are
    /// valid, out-of-range values clamp to `LLONG_MAX`/`LLONG_MIN`, `-1` fails
    /// the `seconds >= 1` check, and only a full-token decimal parse is valid.
    #[test]
    fn save_points_use_strtoll_semantics() {
        assert_eq!(
            parse_save_points(b"+900 1 0900 2"),
            Some(vec![(900, 1), (900, 2)])
        );
        assert_eq!(parse_save_points(b"+0 1"), None);
        assert_eq!(parse_save_points(b"0x10 1"), None);
        assert_eq!(parse_save_points(b"-1 1"), None);
        // C isspace includes vertical tab; Rust's is_ascii_whitespace does not.
        // It separates CLI/config-file words and is skipped by strtoll.
        assert_eq!(parse_save_points(b"900\x0b1"), Some(vec![(900, 1)]));
        assert_eq!(
            canonical_save_points(b"900\x0b1").unwrap(),
            b"900 1".to_vec()
        );
        assert_eq!(
            canonical_save_points_set(b"\x0b900 1").unwrap(),
            b"900 1".to_vec()
        );
        assert_eq!(
            parse_save_points(b"9223372036854775808 1"),
            Some(vec![(i64::MAX, 1)])
        );
        assert_eq!(parse_save_points(b"-9223372036854775809 1"), None);
        let mut server = Server::new();
        assert_eq!(set(&mut server, b"save", b"+900 1 0900 2"), b"+OK\r\n");
        assert_eq!(
            server.config.get(b"save".as_slice()),
            Some(&b"900 1 900 2".to_vec())
        );
        assert_eq!(
            set(&mut server, b"save", b"9223372036854775808 1"),
            b"+OK\r\n"
        );
        let expected = format!("{} 1", i64::MAX).into_bytes();
        assert_eq!(server.config.get(b"save".as_slice()), Some(&expected));
    }

    /// configSetCommand rejects an odd `argc` with its plain syntax error, so
    /// the only spelling of a MULTI_ARG value is one quoted argument. The
    /// odd-argument extension removed in fix2 is not Valkey parity.
    #[test]
    fn config_set_requires_one_value_for_multi_arg_configs() {
        let mut server = Server::new();
        assert_eq!(
            set(&mut server, b"shutdown-on-sigterm", b"nosave now"),
            b"+OK\r\n"
        );
        assert_eq!(
            server.config.get(b"shutdown-on-sigterm".as_slice()),
            Some(&b"nosave now".to_vec())
        );
        assert_eq!(set(&mut server, b"save", b"900 1"), b"+OK\r\n");
        assert_eq!(
            server.config.get(b"save".as_slice()),
            Some(&b"900 1".to_vec())
        );
        assert_eq!(
            server.config_set(&[
                b"CONFIG".to_vec(),
                b"SET".to_vec(),
                b"shutdown-on-sigterm".to_vec(),
                b"nosave".to_vec(),
                b"now".to_vec(),
            ]),
            b"-ERR syntax error\r\n"
        );
        assert_eq!(
            server.config_set(&[
                b"CONFIG".to_vec(),
                b"SET".to_vec(),
                b"save".to_vec(),
                b"900".to_vec(),
                b"1".to_vec(),
            ]),
            b"-ERR syntax error\r\n"
        );
        // The CONFIG SET splitter keeps empty tokens, so extra spaces inside
        // the quoted value are invalid, exactly like the C enum/save setters.
        let reply = set(&mut server, b"shutdown-on-sigterm", b"nosave  now");
        assert!(
            String::from_utf8_lossy(&reply).contains("must be one of the following"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        let reply = set(&mut server, b"shutdown-on-sigterm", b"nosave ");
        assert!(
            String::from_utf8_lossy(&reply).contains("must be one of the following"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
    }

    #[test]
    fn shutdown_flags_match_the_valkey_enum() {
        assert_eq!(shutdown_flags(b"default"), SHUTDOWN_NOFLAGS);
        assert_eq!(
            shutdown_flags(b"nosave force now"),
            SHUTDOWN_NOSAVE | SHUTDOWN_FORCE | SHUTDOWN_NOW
        );
        assert_eq!(
            shutdown_flags_text(SHUTDOWN_NOSAVE | SHUTDOWN_FORCE | SHUTDOWN_NOW),
            b"nosave now force".to_vec()
        );
        let mut server = Server::new();
        assert_eq!(
            server
                .config
                .get(b"shutdown-on-sigterm".as_slice())
                .map(Vec::as_slice),
            Some(b"default".as_slice())
        );
        assert_eq!(
            set(&mut server, b"shutdown-on-sigterm", b"nosave force now"),
            b"+OK\r\n"
        );
        assert_eq!(
            server.config.get(b"shutdown-on-sigterm".as_slice()),
            Some(&b"nosave now force".to_vec())
        );
        let reply = set(&mut server, b"shutdown-on-sigterm", b"save nosave");
        assert!(
            String::from_utf8_lossy(&reply)
                .contains("SAVE and NOSAVE can't be used simultaneously"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        let reply = set(&mut server, b"shutdown-on-sigint", b"bogus");
        assert!(
            String::from_utf8_lossy(&reply).contains("must be one of the following"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        let reply = set(&mut server, b"shutdown-on-sigint", b"");
        assert!(
            String::from_utf8_lossy(&reply).contains("must be one of the following"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
    }
}
