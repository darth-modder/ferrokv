//! The RDB loader framework: reads a Valkey or FerroKV dump into the keyspace.
//!
//! It is a streaming port of `rdbLoadRioWithLoadingCtx`: header and version check, every
//! opcode, the string encodings and the trailing CRC64. Values are loaded by
//! [`load_object`], which holds the one `match` on the RDB type code; the collection types
//! add their arms there as they move into the keyspace (P1-1b/c). Until then a dump holding
//! any other type fails to load, with a message that names the type.
use super::*;
use keyspace::snapshot_stream::crc64;
use std::io::Read;

const OPCODE_SLOT_IMPORT: u8 = 243;
const OPCODE_SLOT_INFO: u8 = 244;
const OPCODE_FUNCTION2: u8 = 245;
const OPCODE_FUNCTION_PRE_GA: u8 = 246;
const OPCODE_MODULE_AUX: u8 = 247;
const OPCODE_IDLE: u8 = 248;
const OPCODE_FREQ: u8 = 249;
const OPCODE_AUX: u8 = 250;
const OPCODE_RESIZEDB: u8 = 251;
const OPCODE_EXPIRETIME_MS: u8 = 252;
const OPCODE_EXPIRETIME: u8 = 253;
const OPCODE_SELECTDB: u8 = 254;
const OPCODE_EOF: u8 = 255;
const TYPE_STRING: u8 = 0;
const TYPE_LIST: u8 = 1;
const TYPE_SET: u8 = 2;
const TYPE_HASH: u8 = 4;
const TYPE_HASH_ZIPMAP: u8 = 9;
const TYPE_LIST_ZIPLIST: u8 = 10;
const TYPE_SET_INTSET: u8 = 11;
const TYPE_HASH_ZIPLIST: u8 = 13;
const TYPE_LIST_QUICKLIST: u8 = 14;
const TYPE_HASH_LISTPACK: u8 = 16;
const TYPE_LIST_QUICKLIST_2: u8 = 18;
const TYPE_SET_LISTPACK: u8 = 20;
const TYPE_HASH_2: u8 = 22;

// port of valkey-9.1.2 rdb.h:RDB_VERSION and the foreign range
const RDB_VERSION: u32 = 80;
const RDB_FOREIGN_VERSION_MIN: u32 = 12;
const RDB_FOREIGN_VERSION_MAX: u32 = 79;
const RDB_FOREIGN_TYPE_MIN: u8 = 22;
const RDB_FOREIGN_TYPE_MAX: u8 = 243;

/// How a load treats the existing data (the `DEBUG RELOAD` options).
#[derive(Clone, Copy, Debug)]
pub(super) struct LoadOptions {
    /// Empty every database first (`RDBFLAGS_EMPTY_DATA`).
    pub flush: bool,
    /// Let a loaded key replace an existing one (`RDBFLAGS_ALLOW_DUP`, `DEBUG RELOAD MERGE`).
    pub allow_dup: bool,
    /// The cause recorded when a flushing load kills a running save (A2/A8).
    /// `DEBUG RELOAD` is the only flushing caller today; a future one passes
    /// its own name instead of inheriting a wrong log line.
    pub kill_cause: &'static str,
}

impl Default for LoadOptions {
    fn default() -> LoadOptions {
        LoadOptions {
            flush: false,
            allow_dup: false,
            kill_cause: "LOAD",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct LoadStats {
    pub loaded: u64,
    pub expired: u64,
    /// Hashes skipped because every field was already expired (port of
    /// valkey-9.1.2 rdb.c `rdb_last_load_all_fields_expired`, a separate
    /// counter from expired keys).
    pub all_fields_expired: u64,
}

#[derive(Debug)]
pub(super) enum LoadError {
    /// Wrong signature or version: nothing was changed (`RDB_INCOMPATIBLE`).
    Incompatible(String),
    /// Corrupt or truncated input, or a value this build cannot load (`RDB_FAILED`).
    Failed(String),
}

/// A loaded value, before it is placed in the keyspace.
pub(super) enum Loaded {
    Str(Vec<u8>),
    /// A list object, in the encoding `listTypeTryConversion(LIST_CONV_AUTO)` leaves it.
    List(keyspace::OwnedObject),
    /// A hash object, listpack or hashtable.
    Hash(keyspace::OwnedObject),
    /// A set object, intset, listpack or hashtable.
    Set(keyspace::OwnedObject),
    /// An empty collection (`goto emptykey`): the key is skipped, not an error.
    Skip,
    /// A hash whose every field was already expired at load
    /// (`RDB_LOAD_ERR_ALL_ITEMS_EXPIRED`): the key is skipped and counted as
    /// expired, not an error.
    AllExpired,
}

struct Input<R> {
    inner: R,
    crc: u64,
}
impl<R: Read> Input<R> {
    fn eof<T>() -> Result<T, LoadError> {
        Err(LoadError::Failed("Unexpected EOF reading RDB file".into()))
    }
    fn exact(&mut self, buf: &mut [u8]) -> Result<(), LoadError> {
        self.inner.read_exact(buf).or_else(|_| Self::eof())?;
        self.crc = crc64(self.crc, buf);
        Ok(())
    }
    fn byte(&mut self) -> Result<u8, LoadError> {
        let mut b = [0u8];
        self.exact(&mut b)?;
        Ok(b[0])
    }
    /// Reads `len` bytes without trusting `len` for the allocation: a corrupt length hits
    /// the end of the input instead of reserving memory.
    fn bytes(&mut self, len: usize) -> Result<Vec<u8>, LoadError> {
        let mut out = Vec::new();
        (&mut self.inner)
            .take(len as u64)
            .read_to_end(&mut out)
            .or_else(|_| Self::eof())?;
        if out.len() != len {
            return Self::eof();
        }
        self.crc = crc64(self.crc, &out);
        Ok(out)
    }
    // port of valkey-9.1.2 rdb.c:rdbLoadLenByRef
    fn len(&mut self) -> Result<(u64, bool), LoadError> {
        let first = self.byte()?;
        match (first & 0xc0) >> 6 {
            3 => Ok((u64::from(first & 0x3f), true)),
            0 => Ok((u64::from(first & 0x3f), false)),
            1 => {
                let next = self.byte()?;
                Ok(((u64::from(first & 0x3f) << 8) | u64::from(next), false))
            }
            _ if first == 0x80 => {
                let mut b = [0u8; 4];
                self.exact(&mut b)?;
                Ok((u64::from(u32::from_be_bytes(b)), false))
            }
            _ if first == 0x81 => {
                let mut b = [0u8; 8];
                self.exact(&mut b)?;
                Ok((u64::from_be_bytes(b), false))
            }
            _ => Err(LoadError::Failed(format!(
                "Unknown length encoding {first} in rdbLoadLen()"
            ))),
        }
    }
    fn plain_len(&mut self) -> Result<u64, LoadError> {
        let (len, encoded) = self.len()?;
        if encoded {
            return Err(LoadError::Failed("Unexpected encoded length".into()));
        }
        Ok(len)
    }
    // port of valkey-9.1.2 rdb.c:rdbLoadMillisecondTime (RDB >= 9 stores
    // little-endian; every version this build accepts is >= 12).
    fn millis(&mut self) -> Result<i64, LoadError> {
        let mut b = [0u8; 8];
        self.exact(&mut b)?;
        Ok(i64::from_le_bytes(b))
    }
    // port of valkey-9.1.2 rdb.c:rdbGenericLoadStringObject
    // port of valkey-9.1.2 rdb.c:rdbLoadIntegerObject
    // port of valkey-9.1.2 rdb.c:rdbLoadLzfStringObject
    fn string(&mut self) -> Result<Vec<u8>, LoadError> {
        let (len, encoded) = self.len()?;
        if !encoded {
            return self.bytes(usize::try_from(len).or_else(|_| Self::eof())?);
        }
        match len {
            0 => Ok((self.byte()? as i8).to_string().into_bytes()),
            1 => {
                let mut b = [0u8; 2];
                self.exact(&mut b)?;
                Ok(i16::from_le_bytes(b).to_string().into_bytes())
            }
            2 => {
                let mut b = [0u8; 4];
                self.exact(&mut b)?;
                Ok(i32::from_le_bytes(b).to_string().into_bytes())
            }
            3 => {
                let clen = self.plain_len()?;
                let ulen = self.plain_len()?;
                let compressed = self.bytes(usize::try_from(clen).or_else(|_| Self::eof())?)?;
                lzf_decompress(&compressed, usize::try_from(ulen).or_else(|_| Self::eof())?)
                    .ok_or_else(|| LoadError::Failed("Invalid LZF compressed string".into()))
            }
            other => Err(LoadError::Failed(format!(
                "Unknown RDB string encoding type {other}"
            ))),
        }
    }
}

/// The one place that turns an RDB type code and its body into a value. The collection
/// types add their arms here (listpack, quicklist, intset, hashtable, skiplist loaders).
/// `now_ms` is the load time: HASH_2 fields already expired relative to it are
/// skipped (a primary skips `itemexpiry < now`, like rdb.c). 0 keeps everything
/// (used by RESTORE and by DUMP-payload probes that only validate).
// port of valkey-9.1.2 rdb.c:rdbLoadObject
fn load_object<R: Read>(code: u8, input: &mut Input<R>, now_ms: i64) -> Result<Loaded, LoadError> {
    match code {
        TYPE_STRING => Ok(Loaded::Str(input.string()?)),
        TYPE_LIST | TYPE_LIST_ZIPLIST | TYPE_LIST_QUICKLIST | TYPE_LIST_QUICKLIST_2 => {
            load_list(code, input)
        }
        TYPE_HASH | TYPE_HASH_LISTPACK | TYPE_HASH_ZIPMAP | TYPE_HASH_ZIPLIST | TYPE_HASH_2 => {
            load_hash(code, input, now_ms)
        }
        TYPE_SET | TYPE_SET_INTSET | TYPE_SET_LISTPACK => load_set(code, input),
        other => Err(LoadError::Failed(format!(
            "RDB type {other} cannot be loaded by this build yet"
        ))),
    }
}

// port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_HASH, RDB_TYPE_HASH_2,
// RDB_TYPE_HASH_LISTPACK, RDB_TYPE_HASH_ZIPMAP, RDB_TYPE_HASH_ZIPLIST)
fn load_hash<R: Read>(code: u8, input: &mut Input<R>, now_ms: i64) -> Result<Loaded, LoadError> {
    let corrupt = |what: &str| LoadError::Failed(what.to_string());
    if code == TYPE_HASH_ZIPMAP || code == TYPE_HASH_ZIPLIST || code == TYPE_HASH_LISTPACK {
        // The whole hash is one blob (a string): validated and converted.
        let blob = input.string()?;
        let loaded = if code == TYPE_HASH_ZIPMAP {
            keyspace::hash::hash_from_zipmap_bytes(&blob)
        } else if code == TYPE_HASH_ZIPLIST {
            keyspace::hash::hash_from_ziplist_bytes(&blob)
        } else {
            keyspace::hash::hash_from_listpack_bytes(&blob)
        };
        return match loaded {
            Ok(Some(object)) => Ok(Loaded::Hash(object)),
            Ok(None) => Ok(Loaded::Skip),
            Err(message) => Err(corrupt(message)),
        };
    }
    // `rdbLoadLen(rdb, NULL)`: an encoded length is read as its 6-bit value.
    let len = input.len()?.0;
    if len == 0 {
        return Ok(Loaded::Skip);
    }
    if code == TYPE_HASH_2 {
        // port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_HASH_2): a
        // hashtable from the start, per-field expiries, primary skips
        // `itemexpiry < now`, empty-after-skipping is ALL_ITEMS_EXPIRED.
        let mut builder = keyspace::hash::HashBuilder::new_volatile(len);
        for _ in 0..len {
            let field = input.string()?;
            let value = input.string()?;
            // port of valkey-9.1.2 rdb.c:rdbLoadMillisecondTime + the range
            // check: anything below EXPIRY_NONE (-1) or a short read fails.
            let itemexpiry = input.millis()?;
            if itemexpiry < keyspace::hash::EXPIRY_NONE {
                return Err(corrupt("Hash itemexpiry out of range."));
            }
            if itemexpiry != keyspace::hash::EXPIRY_NONE && now_ms != 0 && itemexpiry < now_ms {
                // A primary skips an already-expired field (and would feed
                // HDEL to replicas under RDBFLAGS_FEED_REPL, a path this
                // engine has no use for: every load here runs with
                // rdbflags 0, so nothing is fed, like C).
                continue;
            }
            builder
                .push_with_expiry(field, value, itemexpiry)
                .map_err(corrupt)?;
        }
        return match builder.finish().map_err(corrupt)? {
            Some(object) => Ok(Loaded::Hash(object)),
            // Empty after skipping: all items expired (or len was all
            // skipped); an empty HASH_2 that skipped nothing is `emptykey`.
            None => Ok(Loaded::AllExpired),
        };
    }
    let mut builder = keyspace::hash::HashBuilder::new(len);
    for _ in 0..len {
        let field = input.string()?;
        let value = input.string()?;
        builder.push(field, value).map_err(corrupt)?;
    }
    match builder.finish().map_err(corrupt)? {
        Some(object) => Ok(Loaded::Hash(object)),
        None => Ok(Loaded::Skip),
    }
}

// port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_SET, RDB_TYPE_SET_INTSET,
// RDB_TYPE_SET_LISTPACK)
fn load_set<R: Read>(code: u8, input: &mut Input<R>) -> Result<Loaded, LoadError> {
    let corrupt = |what: &str| LoadError::Failed(what.to_string());
    if code == TYPE_SET_INTSET || code == TYPE_SET_LISTPACK {
        // The whole set is one blob (a string): validated and converted.
        let blob = input.string()?;
        let loaded = if code == TYPE_SET_INTSET {
            keyspace::set::set_from_intset_bytes(&blob)
        } else {
            keyspace::set::set_from_listpack_bytes(&blob)
        };
        return match loaded {
            Ok(Some(object)) => Ok(Loaded::Set(object)),
            Ok(None) => Ok(Loaded::Skip),
            Err(message) => Err(corrupt(message)),
        };
    }
    // `rdbLoadLen(rdb, NULL)`: an encoded length is read as its 6-bit value.
    let len = input.len()?.0;
    if len == 0 {
        return Ok(Loaded::Skip);
    }
    let mut builder = keyspace::set::SetBuilder::new(len);
    for _ in 0..len {
        let member = input.string()?;
        builder.push(member).map_err(corrupt)?;
    }
    match builder.finish().map_err(corrupt)? {
        Some(object) => Ok(Loaded::Set(object)),
        None => Ok(Loaded::Skip),
    }
}

// port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_LIST, RDB_TYPE_LIST_ZIPLIST,
// RDB_TYPE_LIST_QUICKLIST, RDB_TYPE_LIST_QUICKLIST_2)
fn load_list<R: Read>(code: u8, input: &mut Input<R>) -> Result<Loaded, LoadError> {
    use keyspace::list::{End, MAX_ELEMENT_SIZE, NODE_CONTAINER_PACKED, NODE_CONTAINER_PLAIN};
    let corrupt = |what: &str| LoadError::Failed(what.to_string());
    if code == TYPE_LIST_ZIPLIST {
        // The whole list is one ziplist blob (a string); an empty list is an empty key.
        let blob = input.string()?;
        let mut ql = keyspace::list::new_quicklist();
        keyspace::list::push_ziplist(&mut ql, &blob).map_err(corrupt)?;
        if ql.count() == 0 {
            return Ok(Loaded::Skip);
        }
        // rdb.c does not run listTypeTryConversion for this type: it stays a quicklist.
        return Ok(Loaded::List(
            keyspace::list::list_object_from_quicklist_unconverted(ql),
        ));
    }
    // `rdbLoadLen(rdb, NULL)`: an encoded length is read as its 6-bit value.
    let len = input.len()?.0;
    if len == 0 {
        return Ok(Loaded::Skip);
    }
    let mut ql = keyspace::list::new_quicklist();
    if code == TYPE_LIST {
        // The old format: every element on its own.
        for _ in 0..len {
            let element = input.string()?;
            if ql.push(&element, End::Tail).is_err() {
                return Err(corrupt("List element too large"));
            }
        }
    } else {
        let mut container = NODE_CONTAINER_PACKED;
        for _ in 0..len {
            // Type 14 (quicklist v1) has no container byte: every node is a ziplist.
            if code == TYPE_LIST_QUICKLIST_2 {
                container = input.len()?.0;
            }
            if container != NODE_CONTAINER_PACKED && container != NODE_CONTAINER_PLAIN {
                return Err(corrupt("Quicklist integrity check failed."));
            }
            let data = input.string()?;
            if data.is_empty() {
                return Err(corrupt("Quicklist node is empty"));
            }
            if container == NODE_CONTAINER_PLAIN {
                // An element of 4 GiB - 1 MiB or more cannot be a node of this quicklist.
                if data.len() >= MAX_ELEMENT_SIZE {
                    return Err(corrupt("Quicklist plain node is too large"));
                }
                ql.append_plain_node(data.into_boxed_slice())
                    .map_err(|_| corrupt("Quicklist plain node is too large"))?;
                continue;
            }
            // Empty listpacks and ziplists are skipped silently; an all-empty list fails below
            // as an empty key.
            if code == TYPE_LIST_QUICKLIST_2 {
                keyspace::list::append_packed_node(&mut ql, &data).map_err(corrupt)?;
            } else {
                keyspace::list::append_ziplist_nodes(&mut ql, &data).map_err(corrupt)?;
            }
        }
        let _ = container;
    }
    if ql.count() == 0 {
        return Ok(Loaded::Skip);
    }
    Ok(Loaded::List(keyspace::list::list_object_from_quicklist(ql)))
}

/// Loads the object of a DUMP payload (type byte, body, footer) as `rdbLoadObject` does for
/// RESTORE. The reader sees the whole payload, footer included, as Valkey's does.
/// `now` is 0, like C's RESTORE path (cluster.c `rdbLoadObject(..., RDBFLAGS_NONE, 0)`):
/// no HASH_2 field is skipped, expired or not; past-expiry fields load hidden.
pub(super) fn load_dump_object(payload: &[u8]) -> Result<Loaded, LoadError> {
    let mut input = Input {
        inner: payload,
        crc: 0,
    };
    let code = input.byte()?;
    load_object(code, &mut input, 0)
}

// port of valkey-9.1.2 rdb.h:rdbIsForeignVersion
fn is_foreign_version(version: u32) -> bool {
    (RDB_FOREIGN_VERSION_MIN..=RDB_FOREIGN_VERSION_MAX).contains(&version)
}

// port of valkey-9.1.2 rdb.c:rdbIsVersionAccepted (`relaxed` is rdb-version-check relaxed; in
// strict mode a future version and the foreign range are refused)
pub(crate) fn version_accepted(
    version: u32,
    valkey_magic: bool,
    redis_magic: bool,
    relaxed: bool,
) -> bool {
    if version < 1 {
        return false;
    }
    if valkey_magic && version <= RDB_FOREIGN_VERSION_MAX {
        return false;
    }
    if redis_magic && version > RDB_FOREIGN_VERSION_MAX {
        return false;
    }
    if !relaxed {
        if version > RDB_VERSION {
            return false;
        }
        if is_foreign_version(version) {
            return false;
        }
    }
    true
}

impl Server {
    /// Loads `reader` into the store.
    // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx
    pub(super) fn load_rdb<R: Read>(
        &mut self,
        reader: R,
        options: LoadOptions,
    ) -> Result<LoadStats, LoadError> {
        let mut input = Input {
            inner: reader,
            crc: 0,
        };
        let mut magic = [0u8; 9];
        input.exact(&mut magic)?;
        let valkey_magic = magic.starts_with(b"VALKEY");
        let redis_magic = magic.starts_with(b"REDIS0");
        if !valkey_magic && !redis_magic {
            return Err(LoadError::Incompatible(
                "Wrong signature trying to load DB from file".into(),
            ));
        }
        let version: u32 = std::str::from_utf8(&magic[6..])
            .ok()
            .and_then(|digits| digits.parse().ok())
            .unwrap_or(0);
        if !version_accepted(
            version,
            valkey_magic,
            redis_magic,
            self.rdb_version_relaxed(),
        ) {
            return Err(LoadError::Incompatible(format!(
                "Can't handle RDB format version {version}"
            )));
        }
        if options.flush {
            // A2/Fable §3: classify the kill before the flush loop. A load
            // that flushes data kills a running save (all Dbs affected).
            self.kill_snapshot_for(options.kill_cause, None, false);
            for index in 0..DB_COUNT {
                self.store.db(index as u32).expect("database index").flush();
            }
            // port of valkey-9.1.2 db.c:emptyData: the per-key type metadata of the fixture
            // collections goes with the keys it described.
            self.fixture_types.clear();
        }
        let was_loading = std::mem::replace(&mut self.loading, true);
        let result = self.load_rdb_body(&mut input, options, redis_magic, version);
        // server.c:serverCron's loading branch: a signal that arrived while
        // loading shuts down with SHUTDOWN_NOSAVE. The load is synchronous, so
        // remember it here for the event loop that consumes the latch next.
        if platform::signals::pending() != 0 {
            self.signal_during_load = true;
        }
        self.loading = was_loading;
        result
    }

    fn load_rdb_body<R: Read>(
        &mut self,
        input: &mut Input<R>,
        options: LoadOptions,
        redis_magic: bool,
        version: u32,
    ) -> Result<LoadStats, LoadError> {
        let mut stats = LoadStats::default();
        let mut dbid = 0u32;
        // Key-specific attributes, set by opcodes before the key type.
        let mut expire: Option<i64> = None;
        let now = unix_ms();
        // A signal during the synchronous load must not wait for the whole
        // dataset (server.c:whileBlockedCron's loading branch). 1024 keys is
        // negligible next to the per-key allocation and keeps the reaction
        // well under the tests' 2 s bound.
        const SIGNAL_CHECK_INTERVAL: usize = 1024;
        let mut keys_since_signal_check = 0usize;
        let mut stopped_for_signal = false;
        loop {
            let code = input.byte()?;
            // Safeguard for unknown foreign opcode interpretations.
            if redis_magic && (RDB_FOREIGN_TYPE_MIN..=RDB_FOREIGN_TYPE_MAX).contains(&code) {
                return Err(LoadError::Failed(format!(
                    "Can't handle foreign type or opcode {code} in RDB with version {version}"
                )));
            }
            match code {
                OPCODE_EXPIRETIME => {
                    let mut b = [0u8; 4];
                    input.exact(&mut b)?;
                    expire = Some(i64::from(i32::from_le_bytes(b)) * 1000);
                }
                OPCODE_EXPIRETIME_MS => {
                    let mut b = [0u8; 8];
                    input.exact(&mut b)?;
                    // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx (expiretime -1 means
                    // no expire)
                    expire = Some(i64::from_le_bytes(b)).filter(|at| *at != -1);
                }
                OPCODE_FREQ => {
                    input.byte()?;
                }
                OPCODE_IDLE => {
                    input.len()?;
                }
                OPCODE_EOF => break,
                OPCODE_SELECTDB => {
                    let id = input.plain_len()?;
                    if id >= DB_COUNT as u64 {
                        return Err(LoadError::Failed(format!(
                            "Data file was created with a server configured to handle more than {DB_COUNT} databases"
                        )));
                    }
                    dbid = id as u32;
                }
                OPCODE_RESIZEDB => {
                    input.len()?;
                    input.len()?;
                }
                OPCODE_SLOT_INFO => {
                    for _ in 0..3 {
                        input.len()?;
                    }
                }
                // AUX fields are skipped when not understood, which is the AUX contract.
                OPCODE_AUX => {
                    input.string()?;
                    input.string()?;
                }
                // The function libraries of a dump are not restored: FerroKV has no
                // scripting engine to hand them to.
                OPCODE_FUNCTION2 => {
                    input.string()?;
                }
                OPCODE_SLOT_IMPORT | OPCODE_MODULE_AUX | OPCODE_FUNCTION_PRE_GA => {
                    return Err(LoadError::Failed(format!("Unsupported RDB opcode {code}")));
                }
                _ => {
                    let key = input.string()?;
                    let value = load_object(code, input, now)?;
                    if matches!(value, Loaded::Skip) {
                        // An empty collection: skipped like Valkey's RDB_LOAD_ERR_EMPTY_KEY.
                        expire = None;
                        continue;
                    }
                    if matches!(value, Loaded::AllExpired) {
                        // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx
                        // (`RDB_LOAD_ERR_ALL_ITEMS_EXPIRED`):
                        // `rdb_last_load_all_fields_expired++`.
                        stats.all_fields_expired += 1;
                        expire = None;
                        continue;
                    }
                    if expire.is_some_and(|at| at < now) {
                        stats.expired += 1;
                    } else {
                        let exists = self
                            .store
                            .db(dbid)
                            .expect("database index")
                            .key_type(&key)
                            .is_some();
                        if exists && !options.allow_dup {
                            return Err(LoadError::Failed(format!(
                                "RDB has duplicated key '{}' in DB {dbid}",
                                String::from_utf8_lossy(&key)
                            )));
                        }
                        // A MERGE overwrite replaces the old value through `dbSyncDelete`
                        // (async 0), so the old value always frees on the executor, whatever
                        // `lazyfree-lazy-server-del` is set to. This holds for the default
                        // build; under `snapshot-thread` with an active thread snapshot
                        // `Db::remove_entry` retires the pre-image to the reader instead
                        // (ADR-0007), which frees it off the executor without touching
                        // this queue (see `lazyfree::pending`).
                        // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx
                        let db = self.store.db(dbid).expect("database index");
                        match value {
                            Loaded::Str(bytes) => {
                                db.set(&key, &bytes, expire);
                            }
                            Loaded::List(object) | Loaded::Hash(object) | Loaded::Set(object) => {
                                db.set_owned_object(&key, object, expire);
                            }
                            Loaded::Skip | Loaded::AllExpired => unreachable!("skipped above"),
                        }
                        if exists {
                            // A MERGE overwrite replaces the key whatever it was: its fixture
                            // type no longer describes it.
                            self.forget_fixture(dbid, &key);
                        }
                        stats.loaded += 1;
                    }
                    // Reset the state that is key-specific.
                    expire = None;
                    keys_since_signal_check += 1;
                    if keys_since_signal_check >= SIGNAL_CHECK_INTERVAL {
                        keys_since_signal_check = 0;
                        if platform::signals::pending() != 0 {
                            stopped_for_signal = true;
                            break;
                        }
                    }
                }
            }
        }
        if stopped_for_signal {
            // Exit NOSAVE; the event loop consumes the pending latch. Do not
            // read the trailer/checksum of a deliberately abandoned load.
            return Ok(stats);
        }
        // Verify the checksum when the version has one (>= 5).
        if version >= 5 {
            let expected = input.crc;
            let mut b = [0u8; 8];
            input.exact(&mut b)?;
            let stored = u64::from_le_bytes(b);
            // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx (server.skip_checksum_validation)
            if self.config_is_yes(b"rdbchecksum")
                && !self.skip_checksum_validation
                && stored != 0
                && stored != expected
            {
                return Err(LoadError::Failed(format!(
                    "Wrong RDB checksum expected: ({expected:x}) but got ({stored:x})"
                )));
            }
        }
        Ok(stats)
    }

    /// Loads `dir/dbfilename` when the server starts and no AOF is used, as Valkey's `loadDataFromDisk`
    /// does. A missing file is an empty dataset; an unreadable or corrupt one is a fatal error.
    // port of valkey-9.1.2 server.c:loadDataFromDisk
    pub(super) fn load_startup_rdb(&mut self) -> std::io::Result<()> {
        let path = self.rdb_path();
        let file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let started = std::time::Instant::now();
        match self.load_rdb(
            std::io::BufReader::with_capacity(1 << 20, file),
            LoadOptions::default(),
        ) {
            Ok(stats) => {
                self.rdb_last_load = stats;
                // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx (the
                // `Done loading RDB` log, with the separate all-fields-expired
                // count).
                eprintln!(
                    "DB loaded from disk: {:.3} seconds ({} keys, {} expired, {} all fields expired)",
                    started.elapsed().as_secs_f64(),
                    stats.loaded,
                    stats.expired,
                    stats.all_fields_expired
                );
                Ok(())
            }
            Err(LoadError::Incompatible(message) | LoadError::Failed(message)) => {
                Err(std::io::Error::other(format!(
                    "Fatal error loading the DB, check server logs. Exiting. ({message})"
                )))
            }
        }
    }

    /// `rdb-version-check relaxed`.
    pub(crate) fn rdb_version_relaxed(&self) -> bool {
        self.config
            .get(b"rdb-version-check".as_slice())
            .is_some_and(|v| eq(v, b"relaxed"))
    }

    fn config_is_yes(&self, name: &[u8]) -> bool {
        self.config.get(name).is_some_and(|v| eq(v, b"yes"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use keyspace::snapshot_stream::{rdb_length, rdb_raw_string};

    /// (db, expire, key, value)
    type Entry<'a> = (u32, Option<i64>, &'a [u8], &'a [u8]);

    /// A value an RDB test entry carries: a string or a list in the old `TYPE_LIST`
    /// format (length followed by one string per element).
    enum TestValue<'a> {
        Str(&'a [u8]),
        List(&'a [Vec<u8>]),
    }

    fn rdb(entries: &[Entry<'_>]) -> Vec<u8> {
        let mapped: Vec<(u32, Option<i64>, &[u8], TestValue<'_>)> = entries
            .iter()
            .map(|&(db, expire, key, value)| (db, expire, key, TestValue::Str(value)))
            .collect();
        rdb_values(&mapped)
    }

    fn rdb_values(entries: &[(u32, Option<i64>, &[u8], TestValue<'_>)]) -> Vec<u8> {
        let mut out = b"VALKEY080".to_vec();
        out.push(OPCODE_AUX);
        rdb_raw_string(&mut out, b"valkey-ver");
        rdb_raw_string(&mut out, b"9.1.2");
        let mut db = None;
        for &(id, expire, key, ref value) in entries {
            if db != Some(id) {
                out.push(OPCODE_SELECTDB);
                rdb_length(&mut out, id as usize);
                out.push(OPCODE_RESIZEDB);
                rdb_length(&mut out, 1);
                rdb_length(&mut out, 0);
                db = Some(id);
            }
            if let Some(ms) = expire {
                out.push(OPCODE_EXPIRETIME_MS);
                out.extend_from_slice(&ms.to_le_bytes());
            }
            match value {
                TestValue::Str(bytes) => {
                    out.push(TYPE_STRING);
                    rdb_raw_string(&mut out, key);
                    rdb_raw_string(&mut out, bytes);
                }
                TestValue::List(elements) => {
                    out.push(TYPE_LIST);
                    rdb_raw_string(&mut out, key);
                    rdb_length(&mut out, elements.len());
                    for element in elements.iter() {
                        rdb_raw_string(&mut out, element);
                    }
                }
            }
        }
        out.push(OPCODE_EOF);
        let crc = crc64(0, &out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    // port of valkey-9.1.2 db.c:emptyData: a flushing load leaves no fixture-list metadata, and
    // a MERGE overwrite replaces a fixture list by the loaded string.
    #[test]
    fn a_reload_forgets_fixture_lists_it_flushes_or_overwrites() {
        use crate::notify::tests::{client, run};
        let mut server = Server::new();
        let mut c = client();
        let dump = rdb(&[(0, None, b"other", b"1")]);
        run(&mut server, &mut c, &[b"RPUSH", b"l", b"a", b"b"]);
        assert_eq!(run(&mut server, &mut c, &[b"TYPE", b"l"]), b"+list\r\n");
        // DEBUG RELOAD (flush): the dump has no `l`, so it is gone, not a stale list.
        let flush = LoadOptions {
            flush: true,
            allow_dup: false,
            ..LoadOptions::default()
        };
        server.load_rdb(&dump[..], flush).unwrap();
        assert_eq!(run(&mut server, &mut c, &[b"TYPE", b"l"]), b"+none\r\n");
        assert_eq!(run(&mut server, &mut c, &[b"RPOP", b"l"]), b"$-1\r\n");
        assert_eq!(run(&mut server, &mut c, &[b"EXISTS", b"l"]), b":0\r\n");
        // MERGE overwrite: the loaded string replaces the list.
        run(&mut server, &mut c, &[b"RPUSH", b"m", b"a", b"b"]);
        let merge = rdb(&[(0, None, b"m", b"str")]);
        let options = LoadOptions {
            flush: false,
            allow_dup: true,
            ..LoadOptions::default()
        };
        server.load_rdb(&merge[..], options).unwrap();
        assert_eq!(run(&mut server, &mut c, &[b"TYPE", b"m"]), b"+string\r\n");
        assert_eq!(run(&mut server, &mut c, &[b"GET", b"m"]), b"$3\r\nstr\r\n");
        assert!(server.fixture_types.is_empty());
    }

    // A MERGE overwrite replaces the old value through `dbSyncDelete` (async 0): the
    // old value always frees on the executor, whatever `lazyfree-lazy-server-del` is
    // set to — `lazyfreed_objects` never moves here. (Default build; under
    // `snapshot-thread` with an active thread snapshot the pre-image retires to the
    // reader instead, per ADR-0007. These tests run no snapshot, so both builds
    // assert the same synchronous free.)
    // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx
    #[test]
    fn merge_overwrite_frees_synchronously() {
        use crate::notify::tests::{client, run};
        let _serial = keyspace::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        fn big_list(server: &mut Server, c: &mut crate::Client) {
            let mut argv = vec![b"RPUSH".to_vec(), b"big".to_vec()];
            for i in 0..70 {
                argv.push(vec![(i % 251) as u8; 9000]);
            }
            let refs: Vec<&[u8]> = argv.iter().map(Vec::as_slice).collect();
            run(server, c, &refs);
        }
        // A big replacement list in the old `TYPE_LIST` format (one string per
        // element): 70 dense elements, so the loaded value is a quicklist and the
        // `Loaded::List` arm (`set_owned_object`) is covered alongside `Loaded::Str`.
        fn big_list_dump() -> Vec<u8> {
            let elements: Vec<Vec<u8>> = (0..70).map(|i| vec![(i % 251) as u8; 9000]).collect();
            rdb_values(&[(0, None, b"big".as_slice(), TestValue::List(&elements))])
        }
        let options = LoadOptions {
            flush: false,
            allow_dup: true,
            ..LoadOptions::default()
        };
        // Both sides of the switch free synchronously on the executor, for both the
        // string (`Loaded::Str`) and the list (`Loaded::List`) replacement.
        for server_del in [b"yes".as_slice(), b"no".as_slice()] {
            for (replacement, want_type) in [
                (rdb(&[(0, None, b"big", b"new")]), b"+string\r\n".as_slice()),
                (big_list_dump(), b"+list\r\n".as_slice()),
            ] {
                let mut server = Server::new();
                let mut c = client();
                assert_eq!(
                    run(
                        &mut server,
                        &mut c,
                        &[b"CONFIG", b"SET", b"lazyfree-lazy-server-del", server_del]
                    ),
                    b"+OK\r\n"
                );
                big_list(&mut server, &mut c);
                let (sync0, pending0, freed0) = (
                    keyspace::lazyfree::sync_freed(),
                    keyspace::lazyfree::pending(),
                    keyspace::lazyfree::freed(),
                );
                server.load_rdb(&replacement[..], options).unwrap();
                assert_eq!(
                    run(&mut server, &mut c, &[b"TYPE", b"big"]),
                    want_type,
                    "the replacement value is usable (server-del {server_del:?})"
                );
                assert_eq!(
                    keyspace::lazyfree::sync_freed() - sync0,
                    1,
                    "the overwritten list freed on the executor (server-del {server_del:?})"
                );
                assert_eq!(
                    (keyspace::lazyfree::pending(), keyspace::lazyfree::freed()),
                    (pending0, freed0),
                    "nothing reached the bio thread (server-del {server_del:?})"
                );
            }
        }
    }

    // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx (expiretime -1 is "no expire")
    #[test]
    fn an_expire_of_minus_one_means_no_expire() {
        let bytes = rdb(&[(0, Some(-1), b"k", b"v")]);
        let mut server = Server::new();
        let stats = server.load_rdb(&bytes[..], LoadOptions::default()).unwrap();
        assert_eq!(
            stats,
            LoadStats {
                loaded: 1,
                expired: 0,
                all_fields_expired: 0,
            }
        );
        assert_eq!(server.store.db(0).unwrap().get(b"k"), Some(b"v".to_vec()));
        assert_eq!(server.store.db(0).unwrap().expire(b"k"), None);
    }

    // port of valkey-9.1.2 rdb.c:rdbIsVersionAccepted (rdbIsForeignVersion in strict mode)
    #[test]
    fn foreign_rdb_versions_are_rejected_with_the_valkey_error() {
        for header in [
            &b"REDIS0012"[..],
            b"REDIS0079",
            b"REDIS0081",
            b"VALKEY079",
            b"VALKEY012",
        ] {
            let mut bytes = header.to_vec();
            bytes.push(OPCODE_EOF);
            bytes.extend_from_slice(&[0; 8]);
            let error = Server::new()
                .load_rdb(&bytes[..], LoadOptions::default())
                .unwrap_err();
            let LoadError::Incompatible(message) = error else {
                panic!("{header:?}: expected Incompatible, got {error:?}");
            };
            assert!(
                message.starts_with("Can't handle RDB format version"),
                "{message}"
            );
        }
        // Real Redis 7.2 (REDIS0011) and the current Valkey version still load.
        let mut ok = b"REDIS0011".to_vec();
        ok.push(OPCODE_EOF);
        ok.extend_from_slice(&crc64(0, &ok).to_le_bytes());
        Server::new()
            .load_rdb(&ok[..], LoadOptions::default())
            .unwrap();
    }

    // port of valkey-9.1.2 rdb.c:rdbLoadObject (RDB_TYPE_HASH_2): volatile
    // hashes load with per-field expiries and primary-skips past ones (an
    // all-expired hash counts in its own stat, rdb.c:3523).
    #[test]
    fn hash2_loads_with_expiry_tracking_and_skips_expired() {
        use keyspace::snapshot_stream::crc64;
        let future = unix_ms() + 100_000;
        // A full RDB file with one HASH_2 key: a live expiring field, a
        // plain field and an already-expired one (skipped).
        let mut object = Vec::new();
        rdb_length(&mut object, 3);
        for (f, v, exp) in [
            (&b"live"[..], &b"1"[..], future),
            (b"plain", b"2", -1),
            (b"dead", b"3", 1000),
        ] {
            rdb_raw_string(&mut object, f);
            rdb_raw_string(&mut object, v);
            object.extend_from_slice(&exp.to_le_bytes());
        }
        let mut file = b"VALKEY080".to_vec();
        file.push(OPCODE_SELECTDB);
        file.push(0);
        file.push(TYPE_HASH_2);
        rdb_raw_string(&mut file, b"h");
        file.extend_from_slice(&object);
        file.push(OPCODE_EOF);
        file.extend_from_slice(&crc64(0, &file).to_le_bytes());
        let mut server = Server::new();
        let stats = server.load_rdb(&file[..], LoadOptions::default()).unwrap();
        assert_eq!(
            stats,
            LoadStats {
                loaded: 1,
                expired: 0,
                all_fields_expired: 0,
            }
        );
        let db = server.store.db(0).unwrap();
        // The expired field skipped; the live ones stayed, with tracking.
        assert!(db.has_volatile(b"h"));
        let h = db.hash_ref(b"h").unwrap().unwrap();
        assert_eq!(h.get(b"live").map(|v| v.to_vec()), Some(b"1".to_vec()));
        assert_eq!(h.get(b"plain").map(|v| v.to_vec()), Some(b"2".to_vec()));
        assert!(h.get(b"dead").is_none());
        assert_eq!(h.field_expiry(b"live"), Some(future));
        assert_eq!(h.field_expiry(b"plain"), Some(-1));
    }

    // port of valkey-9.1.2 rdb.c:rdbLoadRioWithLoadingCtx
    // (RDB_LOAD_ERR_ALL_ITEMS_EXPIRED)
    #[test]
    fn hash2_all_expired_counts_separately_without_failing() {
        use keyspace::snapshot_stream::crc64;
        let mut body = vec![TYPE_HASH_2];
        rdb_length(&mut body, 1);
        rdb_raw_string(&mut body, b"f");
        rdb_raw_string(&mut body, b"v");
        body.extend_from_slice(&1000i64.to_le_bytes());
        let mut file = b"VALKEY080".to_vec();
        file.push(TYPE_HASH_2);
        rdb_raw_string(&mut file, b"h");
        file.extend_from_slice(&body[1..]);
        file.push(OPCODE_EOF);
        file.extend_from_slice(&crc64(0, &file).to_le_bytes());
        let mut server = Server::new();
        let stats = server.load_rdb(&file[..], LoadOptions::default()).unwrap();
        assert_eq!(
            stats,
            LoadStats {
                loaded: 0,
                expired: 0,
                all_fields_expired: 1,
            }
        );
        assert_eq!(server.store.db(0).unwrap().key_type(b"h"), None);
    }

    // port of the E5 hostile-RDB gate: corruptions of types 22, 4, 16, 9 and
    // 13 never panic and never read out of bounds — only clean errors.
    #[test]
    fn hostile_hash_payloads_never_panic() {
        use keyspace::snapshot_stream::crc64;
        // Valid baselines: hand-encoded HASH_2 and HASH, a DUMPED listpack
        // hash for type 16, and minimal blobs for the legacy types.
        let mut h2 = vec![TYPE_HASH_2];
        rdb_length(&mut h2, 2);
        for (f, v, exp) in [(&b"f1"[..], &b"v1"[..], i64::MAX), (b"f2", b"v2", -1)] {
            rdb_raw_string(&mut h2, f);
            rdb_raw_string(&mut h2, v);
            h2.extend_from_slice(&exp.to_le_bytes());
        }
        let mut h4 = vec![TYPE_HASH];
        rdb_length(&mut h4, 2);
        for (f, v) in [(b"f1".as_slice(), b"v1".as_slice()), (b"f2", b"v2")] {
            rdb_raw_string(&mut h4, f);
            rdb_raw_string(&mut h4, v);
        }
        // A real listpack payload, dumped from a live hash.
        let mut live = Server::new();
        run_for_dump(&mut live);
        let h16 = dumped_payload(&mut live, b"h");
        // Minimal legacy blobs (empty strings fail validation cleanly).
        let mut h9 = vec![TYPE_HASH_ZIPMAP];
        rdb_raw_string(&mut h9, b"");
        let mut h13 = vec![TYPE_HASH_ZIPLIST];
        rdb_raw_string(&mut h13, b"");
        for valid in [&h2, &h4, &h16] {
            assert!(
                load_dump_object(valid).is_ok(),
                "baseline type {} loads",
                valid[0]
            );
        }
        // The minimal legacy blobs fail validation, but cleanly (no panic).
        for invalid in [&h9, &h13] {
            assert!(load_dump_object(invalid).is_err());
        }
        // Deterministic mutations: truncation, flips, insertions.
        let mut state = 0x1234_5678_9abc_def0u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for valid in [&h2, &h4, &h16, &h9, &h13] {
            for _ in 0..200 {
                let mut payload = valid.clone();
                match next() % 3 {
                    0 => payload.truncate((next() as usize) % (payload.len() + 1)),
                    1 => {
                        for _ in 0..1 + next() % 3 {
                            if payload.is_empty() {
                                break;
                            }
                            let at = (next() as usize) % payload.len();
                            payload[at] ^= 1 << ((next() % 8) as u8);
                        }
                    }
                    _ => {
                        let at = (next() as usize) % (payload.len() + 1);
                        payload.insert(at, (next() & 0xff) as u8);
                    }
                }
                // No panic, no OOB: any `Err` is a clean load failure.
                let _ = load_dump_object(&payload);
            }
        }
        // Targeted corruptions: a bad itemexpiry and duplicate fields.
        let mut bad_expiry = h2.clone();
        let last = bad_expiry.len() - 8;
        bad_expiry[last..].copy_from_slice(&(-2i64).to_le_bytes());
        assert!(load_dump_object(&bad_expiry).is_err());
        let mut dup = vec![TYPE_HASH_2];
        rdb_length(&mut dup, 2);
        for _ in 0..2 {
            rdb_raw_string(&mut dup, b"f");
            rdb_raw_string(&mut dup, b"v");
            dup.extend_from_slice(&(-1i64).to_le_bytes());
        }
        assert!(load_dump_object(&dup).is_err());
        let _ = crc64;
    }

    /// HSETs a small hash and DUMPs it (a valid type 16 payload baseline).
    fn run_for_dump(server: &mut Server) {
        use crate::notify::tests::{client, run};
        let mut c = client();
        run(server, &mut c, &[b"HSET", b"h", b"f", b"v"]);
    }

    /// SADDs small sets of every encoding and DUMPs them (valid type 2/11/20
    /// payload baselines).
    fn run_for_set_dump(server: &mut Server) {
        use crate::notify::tests::{client, run};
        let mut c = client();
        // Intset (type 11): integers only.
        run(server, &mut c, &[b"SADD", b"si", b"3", b"1", b"2"]);
        // Listpack (type 20): strings.
        run(server, &mut c, &[b"SADD", b"sl", b"b", b"a"]);
        // Hashtable (type 2): over the listpack value limit.
        let big = vec![b'x'; 65];
        run(server, &mut c, &[b"SADD", b"sh", b"a", &big]);
    }

    /// The DUMP payload body of `key` (bulk framing stripped).
    fn dumped_payload(server: &mut Server, key: &[u8]) -> Vec<u8> {
        use crate::notify::tests::{client, run};
        let mut c = client();
        let reply = run(server, &mut c, &[b"DUMP", key]);
        assert_eq!(reply[0], b'$');
        let end = reply
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("bulk header");
        let len: usize = std::str::from_utf8(&reply[1..end])
            .expect("bulk length")
            .parse()
            .expect("bulk length");
        reply[end + 2..end + 2 + len].to_vec()
    }

    // port of the E5 hostile-RDB gate, set arms: corruptions of types 2, 11
    // and 20 never panic and never read out of bounds — only clean errors
    // (duplicate members, bad intset/listpack blobs, truncation).
    #[test]
    fn hostile_set_payloads_never_panic() {
        // Valid baselines: a hand-encoded type 2, and DUMPED intset (11) and
        // listpack (20) sets from live keys.
        let mut s2 = vec![TYPE_SET];
        rdb_length(&mut s2, 2);
        for m in [b"a".as_slice(), b"b".as_slice()] {
            rdb_raw_string(&mut s2, m);
        }
        let mut live = Server::new();
        run_for_set_dump(&mut live);
        let s11 = dumped_payload(&mut live, b"si");
        let s20 = dumped_payload(&mut live, b"sl");
        let sh = dumped_payload(&mut live, b"sh");
        assert_eq!(s11[0], TYPE_SET_INTSET);
        assert_eq!(s20[0], TYPE_SET_LISTPACK);
        assert_eq!(sh[0], TYPE_SET);
        for valid in [&s2, &s11, &s20, &sh] {
            assert!(
                load_dump_object(valid).is_ok(),
                "baseline type {} loads",
                valid[0]
            );
        }
        // Deterministic mutations: truncation, flips, insertions.
        let mut state = 0x243f_6a88_85a3_08d3u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for valid in [&s2, &s11, &s20, &sh] {
            for _ in 0..200 {
                let mut payload = valid.clone();
                match next() % 3 {
                    0 => payload.truncate((next() as usize) % (payload.len() + 1)),
                    1 => {
                        for _ in 0..1 + next() % 3 {
                            if payload.is_empty() {
                                break;
                            }
                            let at = (next() as usize) % payload.len();
                            payload[at] ^= 1 << ((next() % 8) as u8);
                        }
                    }
                    _ => {
                        let at = (next() as usize) % (payload.len() + 1);
                        payload.insert(at, (next() & 0xff) as u8);
                    }
                }
                // No panic, no OOB: any `Err` is a clean load failure.
                let _ = load_dump_object(&payload);
            }
        }
        // Targeted corruptions: duplicate members, bad intset header, dup
        // listpack members, empty intset blob.
        let mut dup = vec![TYPE_SET];
        rdb_length(&mut dup, 2);
        for _ in 0..2 {
            rdb_raw_string(&mut dup, b"same");
        }
        assert!(load_dump_object(&dup).is_err());
        let bad_enc = [TYPE_SET_INTSET, 7, 0, 0, 0, 1, 0, 0, 0, 0, 0];
        assert!(load_dump_object(&bad_enc).is_err());
        let empty_is = [TYPE_SET_INTSET, 2, 0, 0, 0, 0, 0, 0, 0];
        assert!(load_dump_object(&empty_is).is_err());
        // An empty listpack is an empty key, not an error (`lpNew(0)` is
        // 7 bytes: u32 total 7, u16 count 0, 0xFF).
        let mut empty_lp = vec![TYPE_SET_LISTPACK];
        rdb_raw_string(&mut empty_lp, &[7, 0, 0, 0, 0, 0, 0xFF]);
        assert!(matches!(load_dump_object(&empty_lp), Ok(Loaded::Skip)));
    }

    #[test]
    fn loads_strings_expires_databases_and_checks_the_crc() {
        let future = unix_ms() + 100_000;
        let bytes = rdb(&[
            (0, None, b"a", b"1"),
            (0, Some(future), b"b", b"hello"),
            (3, None, b"c", b"x"),
            (3, Some(1), b"dead", b"gone"),
        ]);
        let mut server = Server::new();
        let stats = server.load_rdb(&bytes[..], LoadOptions::default()).unwrap();
        assert_eq!(
            stats,
            LoadStats {
                loaded: 3,
                expired: 1,
                all_fields_expired: 0,
            }
        );
        assert_eq!(server.store.db(0).unwrap().get(b"a"), Some(b"1".to_vec()));
        assert_eq!(server.store.db(0).unwrap().expire(b"b"), Some(future));
        assert_eq!(server.store.db(3).unwrap().get(b"c"), Some(b"x".to_vec()));
        assert_eq!(server.store.db(3).unwrap().get(b"dead"), None);
        // One flipped bit anywhere fails the CRC (or the parse).
        let mut bad = bytes.clone();
        let at = bytes.len() - 12;
        bad[at] ^= 1;
        assert!(
            Server::new()
                .load_rdb(&bad[..], LoadOptions::default())
                .is_err()
        );
        // Truncation is an EOF error, never a panic.
        for cut in [0, 5, 9, 20, bytes.len() - 1] {
            assert!(
                Server::new()
                    .load_rdb(&bytes[..cut], LoadOptions::default())
                    .is_err(),
                "{cut}"
            );
        }
    }

    #[test]
    fn integer_and_lzf_string_encodings_load() {
        let mut out = b"REDIS0011".to_vec();
        out.push(OPCODE_SELECTDB);
        out.push(0);
        for (key, body) in [
            (&b"i8"[..], vec![0xc0, 0xfe]),
            (b"i16", vec![0xc1, 0x2c, 0x01]),
            (b"i32", vec![0xc2, 0xa0, 0x86, 0x01, 0x00]),
            // LZF: 5 literal bytes "abcde" then a back reference copying 5 bytes.
            (
                b"lzf",
                vec![
                    0xc3, 0x08, 0x0a, 4, b'a', b'b', b'c', b'd', b'e', 0x60, 0x04,
                ],
            ),
        ] {
            out.push(TYPE_STRING);
            rdb_raw_string(&mut out, key);
            out.extend_from_slice(&body);
        }
        out.push(OPCODE_EOF);
        out.extend_from_slice(&[0u8; 8]); // checksum disabled: no check performed
        let mut server = Server::new();
        server.load_rdb(&out[..], LoadOptions::default()).unwrap();
        let db = server.store.db(0).unwrap();
        assert_eq!(db.get(b"i8"), Some(b"-2".to_vec()));
        assert_eq!(db.get(b"i16"), Some(b"300".to_vec()));
        assert_eq!(db.get(b"i32"), Some(b"100000".to_vec()));
        assert_eq!(db.get(b"lzf"), Some(b"abcdeabcde".to_vec()));
    }

    #[test]
    fn rejects_wrong_signatures_versions_types_and_duplicates() {
        let mut server = Server::new();
        assert!(matches!(
            server.load_rdb(&b"GARBAGE00"[..], LoadOptions::default()),
            Err(LoadError::Incompatible(_))
        ));
        // A Valkey magic with a Redis-range version, and a version from the future.
        for header in [&b"VALKEY011"[..], b"VALKEY081", b"REDIS0080"] {
            assert!(matches!(
                server.load_rdb(header, LoadOptions::default()),
                Err(LoadError::Incompatible(_))
            ));
        }
        // A zset ziplist (type 12) is not loadable until the zset type exists (P1-2).
        let mut list = b"VALKEY080".to_vec();
        list.push(12);
        rdb_raw_string(&mut list, b"l");
        assert!(matches!(
            Server::new().load_rdb(&list[..], LoadOptions::default()),
            Err(LoadError::Failed(m)) if m.contains("type 12")
        ));
        let bytes = rdb(&[(0, None, b"a", b"1")]);
        let mut server = Server::new();
        server.load_rdb(&bytes[..], LoadOptions::default()).unwrap();
        assert!(
            server.load_rdb(&bytes[..], LoadOptions::default()).is_err(),
            "duplicate key"
        );
        server
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: false,
                    allow_dup: true,
                    ..LoadOptions::default()
                },
            )
            .unwrap();
        server
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: true,
                    allow_dup: false,
                    ..LoadOptions::default()
                },
            )
            .unwrap();
        assert_eq!(server.store.db(0).unwrap().len(), 1);
    }
}
