pub(super) const COMMAND_NAMES: &[&str] = &[
    "ping",
    "echo",
    "quit",
    "shutdown",
    "bgsave",
    "save",
    "lastsave",
    "sync",
    "psync",
    "select",
    "multi",
    "exec",
    "discard",
    "set",
    "setbit",
    "getbit",
    "get",
    "getset",
    "mget",
    "mset",
    "msetnx",
    "msetex",
    "setnx",
    "setex",
    "psetex",
    "append",
    "strlen",
    "getrange",
    "substr",
    "setrange",
    "incr",
    "decr",
    "incrby",
    "decrby",
    "incrbyfloat",
    "getdel",
    "getex",
    "delifeq",
    "lcs",
    "del",
    "unlink",
    "exists",
    "type",
    "dbsize",
    "flushdb",
    "flushall",
    "rename",
    "renamenx",
    "copy",
    "move",
    "swapdb",
    "expire",
    "pexpire",
    "expireat",
    "pexpireat",
    "expiretime",
    "pexpiretime",
    "ttl",
    "pttl",
    "persist",
    "keys",
    "randomkey",
    "scan",
    "object",
    "memory",
    "dump",
    "restore",
    "time",
    "client",
    "config",
    "info",
    "command",
    "function",
    "sadd",
    "scard",
    "sdiff",
    "sdiffstore",
    "sinter",
    "sintercard",
    "sinterstore",
    "sismember",
    "smembers",
    "smismember",
    "smove",
    "spop",
    "srandmember",
    "srem",
    "sscan",
    "sunion",
    "sunionstore",
    "hello",
    "lpush",
    "rpush",
    "rpop",
    "lrange",
    "lpushx",
    "rpushx",
    "linsert",
    "llen",
    "lindex",
    "lset",
    "lpop",
    "ltrim",
    "lrem",
    "lpos",
    "lmove",
    "rpoplpush",
    "lmpop",
    "blpop",
    "brpop",
    "blmove",
    "brpoplpush",
    "blmpop",
    "sort",
    "watch",
    "unwatch",
    "hset",
    "hmset",
    "hsetnx",
    "hget",
    "hmget",
    "hdel",
    "hgetdel",
    "hlen",
    "hstrlen",
    "hexists",
    "hkeys",
    "hvals",
    "hgetall",
    "hscan",
    "hrandfield",
    "hincrby",
    "hincrbyfloat",
    "hexpire",
    "hpexpire",
    "hexpireat",
    "hpexpireat",
    "hpersist",
    "httl",
    "hpttl",
    "hexpiretime",
    "hpexpiretime",
    "hsetex",
    "hgetex",
];

// Arity of every command and subcommand the server routes, generated from the
// pinned Valkey 9.1.2 src/commands/*.json (c->cmd->arity in server.c:commandCheckArity).
pub(super) const COMMAND_ARITY: &[(&str, i32)] = &[
    ("append", 3),
    ("blmove", 6),
    ("blmpop", -5),
    ("blpop", -3),
    ("sort", -2),
    ("watch", -2),
    ("unwatch", 1),
    ("brpop", -3),
    ("brpoplpush", 4),
    ("bgsave", -1),
    ("client", -2),
    ("client|caching", 3),
    ("client|capa", -3),
    ("client|getname", 2),
    ("client|getredir", 2),
    ("client|help", 2),
    ("client|id", 2),
    ("client|import-source", 3),
    ("client|info", 2),
    ("client|kill", -3),
    ("client|list", -2),
    ("client|no-evict", 3),
    ("client|no-touch", 3),
    ("client|pause", -3),
    ("client|reply", 3),
    ("client|setinfo", 4),
    ("client|setname", 3),
    ("client|tracking", -3),
    ("client|trackinginfo", 2),
    ("client|unblock", -3),
    ("client|unpause", 2),
    ("command", -1),
    ("command|count", 2),
    ("command|docs", -2),
    ("command|getkeys", -3),
    ("command|getkeysandflags", -3),
    ("command|help", 2),
    ("command|info", -2),
    ("command|list", -2),
    ("config", -2),
    ("config|get", -3),
    ("config|help", 2),
    ("config|resetstat", 2),
    ("config|rewrite", 2),
    ("config|set", -4),
    ("copy", -3),
    ("dbsize", 1),
    ("debug", -2),
    ("decr", 2),
    ("decrby", 3),
    ("del", -2),
    ("delifeq", 3),
    ("discard", 1),
    ("dump", 2),
    ("echo", 2),
    ("exec", 1),
    ("exists", -2),
    ("expire", -3),
    ("expireat", -3),
    ("expiretime", 2),
    ("flushall", -1),
    ("flushdb", -1),
    ("function", -2),
    ("function|delete", 3),
    ("function|dump", 2),
    ("function|flush", -2),
    ("function|help", 2),
    ("function|kill", 2),
    ("function|list", -2),
    ("function|load", -3),
    ("function|restore", -3),
    ("function|stats", 2),
    ("get", 2),
    ("getbit", 3),
    ("getdel", 2),
    ("getex", -2),
    ("getrange", 4),
    ("getset", 3),
    ("hello", -1),
    ("hset", -4),
    ("hmset", -4),
    ("hsetnx", 4),
    ("hget", 3),
    ("hmget", -3),
    ("hdel", -3),
    ("hgetdel", -5),
    ("hlen", 2),
    ("hstrlen", 3),
    ("hexists", 3),
    ("hkeys", 2),
    ("hvals", 2),
    ("hgetall", 2),
    ("hscan", -3),
    ("hrandfield", -2),
    ("hincrby", 4),
    ("hincrbyfloat", 4),
    ("hexpire", -6),
    ("hpexpire", -6),
    ("hexpireat", -6),
    ("hpexpireat", -6),
    ("hpersist", -5),
    ("httl", -5),
    ("hpttl", -5),
    ("hexpiretime", -5),
    ("hpexpiretime", -5),
    ("hsetex", -6),
    ("hgetex", -5),
    ("incr", 2),
    ("incrby", 3),
    ("incrbyfloat", 3),
    ("info", -1),
    ("keys", 2),
    ("lcs", -3),
    ("lastsave", 1),
    ("lindex", 3),
    ("linsert", 5),
    ("llen", 2),
    ("lmove", 5),
    ("lmpop", -4),
    ("lpop", -2),
    ("lpos", -3),
    ("lpush", -3),
    ("lpushx", -3),
    ("lrange", 4),
    ("lrem", 4),
    ("lset", 4),
    ("ltrim", 4),
    ("memory", -2),
    ("memory|doctor", 2),
    ("memory|help", 2),
    ("memory|malloc-stats", 2),
    ("memory|purge", 2),
    ("memory|stats", 2),
    ("memory|usage", -3),
    ("mget", -2),
    ("move", 3),
    ("mset", -3),
    ("msetex", -4),
    ("msetnx", -3),
    ("multi", 1),
    ("object", -2),
    ("object|encoding", 3),
    ("object|freq", 3),
    ("object|help", 2),
    ("object|idletime", 3),
    ("object|refcount", 3),
    ("persist", 2),
    ("pexpire", -3),
    ("pexpireat", -3),
    ("pexpiretime", 2),
    ("ping", -1),
    ("psetex", 4),
    ("psync", -3),
    ("pttl", 2),
    ("quit", -1),
    ("randomkey", 1),
    ("rename", 3),
    ("renamenx", 3),
    ("restore", -4),
    ("rpop", -2),
    ("rpoplpush", 3),
    ("rpush", -3),
    ("rpushx", -3),
    ("save", 1),
    ("sadd", -3),
    ("scard", 2),
    ("sdiff", -2),
    ("sdiffstore", -3),
    ("sinter", -2),
    ("sintercard", -3),
    ("sinterstore", -3),
    ("sismember", 3),
    ("smembers", 2),
    ("smismember", -3),
    ("smove", 4),
    ("spop", -2),
    ("srandmember", -2),
    ("srem", -3),
    ("sscan", -3),
    ("sunion", -2),
    ("sunionstore", -3),
    ("scan", -2),
    ("select", 2),
    ("set", -3),
    ("setbit", 4),
    ("setex", 4),
    ("setnx", 3),
    ("setrange", 4),
    ("shutdown", -1),
    ("strlen", 2),
    ("substr", 4),
    ("swapdb", 3),
    ("sync", 1),
    ("time", 1),
    ("ttl", 2),
    ("type", 2),
    ("unlink", -2),
];

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::OnceLock;

/// Multiplicative hasher for the short, fixed, trusted command names (the table and the
/// per-command statistics). The default SipHash showed up at several percent of a pipelined
/// SET/GET; the keys are not attacker-chosen, only names from the static command table are
/// inserted (anything else misses the lookup).
#[derive(Default, Clone, Copy)]
pub(super) struct NameHasher(u64);

impl Hasher for NameHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(5) ^ u64::from(byte)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
    }
    fn finish(&self) -> u64 {
        self.0
    }
}
pub(super) type NameBuildHasher = BuildHasherDefault<NameHasher>;

/// A command or subcommand known to the server (server.c `struct serverCommand`).
#[derive(Debug, PartialEq, Eq)]
pub(super) struct CommandInfo {
    /// Full name: `get`, `config|set`.
    pub(super) full: &'static str,
    /// The top-level command the dispatcher routes on.
    pub(super) base: &'static str,
    pub(super) arity: i32,
    pub(super) is_write: bool,
    /// Flags from the generated 9.1.2 table (command_flags.rs); 0 when unknown.
    pub(super) flags: u32,
    /// The command has subcommands (client, config, object, memory, function, command).
    pub(super) container: bool,
    /// Top-level commands only: the command is routed to a handler.
    routed: bool,
}

fn command_map() -> &'static HashMap<&'static [u8], CommandInfo, NameBuildHasher> {
    static MAP: OnceLock<HashMap<&'static [u8], CommandInfo, NameBuildHasher>> = OnceLock::new();
    MAP.get_or_init(|| {
        let containers: std::collections::HashSet<&'static str> = COMMAND_ARITY
            .iter()
            .filter_map(|(full, _)| full.split_once('|').map(|(base, _)| base))
            .collect();
        COMMAND_ARITY
            .iter()
            .map(|&(full, arity)| {
                let base = full.split_once('|').map_or(full, |(base, _)| base);
                (
                    full.as_bytes(),
                    CommandInfo {
                        full,
                        base,
                        arity,
                        is_write: crate::aof::command_is_write(full),
                        flags: crate::command_flags::lookup_valkey(full.as_bytes())
                            .map(|(_, _, flags)| flags)
                            .unwrap_or(0),
                        container: !full.contains('|') && containers.contains(full),
                        // DEBUG is routed although it is not one of the P0 commands in COMMAND_NAMES.
                        routed: full.contains('|')
                            || COMMAND_NAMES.contains(&full)
                            || full == "debug",
                    },
                )
            })
            .collect()
    })
}

/// Look up a command by its lower-case full name; commands that are not routed are not found.
/// port of valkey-9.1.2 server.c:lookupCommand (the dispatch-table half).
pub(super) fn lookup_routed(name: &[u8]) -> Option<&'static CommandInfo> {
    lookup_command_info(name)
}

/// Look up a command by its lower-case full name; commands that are not routed are not found.
pub(super) fn lookup_command_info(name: &[u8]) -> Option<&'static CommandInfo> {
    command_map().get(name).filter(|info| info.routed)
}

/// The lower-case top-level command name the dispatcher routes on.
#[derive(Clone, Copy)]
pub(super) struct CommandName(pub(super) &'static str);

impl CommandName {
    pub(super) fn as_str(&self) -> &str {
        self.0
    }
}

impl std::ops::Deref for CommandName {
    type Target = str;
    fn deref(&self) -> &str {
        self.0
    }
}

impl PartialEq<&str> for CommandName {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}
