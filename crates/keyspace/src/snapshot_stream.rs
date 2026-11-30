// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! Fork-free scheme-C snapshot stream with internal KSS and Valkey RDB framing.
use crate::{BlobFormat, CloneRecord, RawValue, Record, SnapshotSink, StreamedRecord, ValueRef};
use alloc_acct::{Category, charge, discharge};
use encodings::hashtable::view;
use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, remove_file};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

const MAGIC: &[u8; 8] = b"KSSNAP01";
const RDB_MAGIC: &[u8; 9] = b"VALKEY080";
const POLY: u64 = 0x95ac_9329_ac4b_c9b5; // reverse_bits(Valkey crc64.c POLY)
const CHUNK: usize = 64 * 1024;
const MAX_RECORD: u64 = 1 << 32;
/// Values below this size are copied into the pending buffer instead of being detached.
pub const MOVE_MIN_BYTES: usize = 4096;
const WAKE_BYTES: usize = 1 << 20;

// port of valkey-9.1.2 rdb.c:rdbSaveLen
pub fn rdb_length(out: &mut Vec<u8>, length: usize) {
    let (bytes, n) = rdb_length_bytes(length);
    out.extend_from_slice(&bytes[..n]);
}

fn rdb_length_bytes(length: usize) -> ([u8; 9], usize) {
    let mut out = [0; 9];
    if length < 1 << 6 {
        out[0] = length as u8;
        (out, 1)
    } else if length < 1 << 14 {
        out[0] = 0x40 | ((length >> 8) as u8 & 0x3f);
        out[1] = length as u8;
        (out, 2)
    } else if length <= u32::MAX as usize {
        out[0] = 0x80;
        out[1..5].copy_from_slice(&(length as u32).to_be_bytes());
        (out, 5)
    } else {
        out[0] = 0x81;
        out[1..9].copy_from_slice(&(length as u64).to_be_bytes());
        (out, 9)
    }
}

// port of valkey-9.1.2 rdb.c:rdbSaveRawString (the `server.rdb_compression` half)
// Live `rdbcompression` for the RDB file path. C reads the global
// `server.rdb_compression` inside `rdbSaveRawString` on every record; the
// `rdb_dump` (DUMP) path already takes it as a parameter, but the file path
// (`ValueOps::rdb_save`) has no parameter, so it reads this flag instead. The
// server syncs it from the live config when a save starts and on every
// CONFIG SET; the default is on, like C. Unit tests that need a fixed value
// set it explicitly (integration tests run in separate processes).
static RDB_COMPRESSION: AtomicBool = AtomicBool::new(true);

/// Records the live `rdbcompression` setting for subsequent RDB file encodes
/// (see `RDB_COMPRESSION`). The server calls this at save start and after
/// every CONFIG SET.
pub fn set_rdb_compression(on: bool) {
    RDB_COMPRESSION.store(on, Ordering::Relaxed);
}

/// The live `rdbcompression` setting for RDB file encodes: compress blobs
/// above 20 bytes when set, like C's `rdbSaveRawString`.
pub(crate) fn rdb_compression() -> bool {
    RDB_COMPRESSION.load(Ordering::Relaxed)
}

// port of valkey-9.1.2 rdb.c:rdbSaveRawString (compression disabled)
pub fn rdb_raw_string(out: &mut Vec<u8>, value: &[u8]) {
    rdb_length(out, value.len());
    out.extend_from_slice(value);
}

// port of valkey-9.1.2 rdb.c:rdbSaveLzfBlob
/// Writes an LZF-compressed string whose compressed bytes already exist (a compressed
/// quicklist node is written from its in-memory form).
pub fn rdb_lzf_blob(out: &mut Vec<u8>, compressed: &[u8], original_len: usize) {
    out.push(0xc3); // RDB_ENCVAL | RDB_ENC_LZF
    rdb_length(out, compressed.len());
    rdb_length(out, original_len);
    out.extend_from_slice(compressed);
}

// port of valkey-9.1.2 rdb.c:rdbTryIntegerEncoding
fn rdb_try_integer_encoding(out: &mut Vec<u8>, value: &[u8]) -> bool {
    let Some(n) = encodings::listpack::string2ll(value) else {
        return false;
    };
    if let Ok(v) = i8::try_from(n) {
        out.extend_from_slice(&[0xc0, v as u8]);
    } else if let Ok(v) = i16::try_from(n) {
        out.push(0xc1);
        out.extend_from_slice(&v.to_le_bytes());
    } else if let Ok(v) = i32::try_from(n) {
        out.push(0xc2);
        out.extend_from_slice(&v.to_le_bytes());
    } else {
        return false;
    }
    true
}

// port of valkey-9.1.2 rdb.c:rdbSaveRawString
// port of valkey-9.1.2 rdb.c:rdbSaveLzfStringObject
/// `rdbSaveRawString` with its encodings: an integer encoding up to 11 bytes, and LZF above 20
/// bytes when `compress` is set and the compressed form is at least 5 bytes shorter.
pub fn rdb_raw_string_dump(out: &mut Vec<u8>, value: &[u8], compress: bool) {
    // Try integer encoding.
    if value.len() <= 11 && rdb_try_integer_encoding(out, value) {
        return;
    }
    // Try LZF compression (the default when rdbcompression is on).
    if compress && value.len() > 20 && value.len() > 4 {
        let mut buf = vec![0u8; value.len() - 4];
        let n = encodings::lzf::compress(value, &mut buf);
        if n != 0 {
            rdb_lzf_blob(out, &buf[..n], value.len());
            return;
        }
    }
    // Store the string as is.
    rdb_raw_string(out, value);
}

// port of valkey-9.1.2 rdb.c:rdbSaveMillisecondTime
/// Writes an expiry timestamp as 8 little-endian bytes (hash field expiries,
/// stream IDs). The matching loader reads 8 bytes the same way (RDB >= 9).
pub fn rdb_millisecond_time(out: &mut Vec<u8>, t: i64) {
    out.extend_from_slice(&t.to_le_bytes());
}

// port of valkey-9.1.2 rdb.c:rdbSaveAuxField
fn rdb_aux(out: &mut Vec<u8>, name: &[u8], value: &[u8]) {
    out.push(0xfa);
    rdb_raw_string(out, name);
    rdb_raw_string(out, value);
}

/// The value bytes of a record that is not a value object.
fn plain_bytes(value: &ValueRef<'_>) -> Vec<u8> {
    match value {
        ValueRef::Bytes(v) => v.to_vec(),
        ValueRef::Integer(n) => n.to_string().into_bytes(),
        ValueRef::Moved(raw) => raw.bytes().to_vec(),
        ValueRef::Object(_) => unreachable!("objects are serialised by their ops"),
    }
}

/// Serialises one key-value record into a private buffer, outside any lock. The sink
/// appends the finished buffer with `record_encoded` (the SNAP_CLAIM path).
// port of valkey-9.1.2 rdb.c:rdbSaveKeyValuePair
pub fn encode_record(
    format: BlobFormat,
    key: &[u8],
    value: &ValueRef<'_>,
    expire: Option<i64>,
) -> Vec<u8> {
    if let ValueRef::Object(o) = value {
        return encode_object_record(format, key, expire, &mut |out| o.rdb_save(out));
    }
    let bytes = plain_bytes(value);
    match format {
        BlobFormat::Plain => bytes,
        BlobFormat::Rdb => {
            let mut out = Vec::new();
            if let Some(ms) = expire {
                out.push(0xfc);
                out.extend_from_slice(&ms.to_le_bytes());
            }
            out.push(0); // RDB_TYPE_STRING
            rdb_length(&mut out, key.len());
            out.extend_from_slice(key);
            rdb_raw_string(&mut out, &bytes);
            out
        }
        BlobFormat::Kss => kss_record(key, expire, &bytes),
    }
}

fn kss_record(key: &[u8], expire: Option<i64>, bytes: &[u8]) -> Vec<u8> {
    let payload_len = 26usize + key.len() + bytes.len();
    let mut out = Vec::with_capacity(8 + payload_len);
    out.extend_from_slice(&(payload_len as u64).to_le_bytes());
    out.push(2);
    out.push(u8::from(expire.is_some()));
    out.extend_from_slice(&expire.unwrap_or_default().to_le_bytes());
    out.extend_from_slice(&(key.len() as u64).to_le_bytes());
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(bytes);
    out
}

/// [`encode_record`] for a value object whose RDB body is written by `save` (it returns the
/// RDB type byte). The live-object path and the spine-view path (ADR-0008) share this.
pub fn encode_object_record(
    format: BlobFormat,
    key: &[u8],
    expire: Option<i64>,
    save: &mut dyn FnMut(&mut Vec<u8>) -> u8,
) -> Vec<u8> {
    match format {
        BlobFormat::Plain => {
            let mut body = Vec::new();
            save(&mut body);
            body
        }
        BlobFormat::Rdb => {
            let mut out = Vec::new();
            if let Some(ms) = expire {
                out.push(0xfc);
                out.extend_from_slice(&ms.to_le_bytes());
            }
            let type_at = out.len();
            out.push(0);
            rdb_length(&mut out, key.len());
            out.extend_from_slice(key);
            out[type_at] = save(&mut out);
            out
        }
        BlobFormat::Kss => {
            let mut body = Vec::new();
            save(&mut body);
            kss_record(key, expire, &body)
        }
    }
}

#[derive(Clone)]
enum StreamFormat {
    Kss,
    Rdb { counts: Arc<[(usize, usize); 16]> },
}

/// Slicing-by-8 tables, generated exactly like Valkey's `crcspeed64little_init`
/// (`crcspeed.c`): `table[0]` is the byte-wise byte table and each higher table is
/// derived one byte further (`crc = table[0][crc & 0xff] ^ (crc >> 8)`). This is the
/// reflected (little-endian) form matching the byte-wise `crc64` below.
const fn crc_tables() -> [[u64; 256]; 8] {
    let mut tables = [[0u64; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (if crc & 1 != 0 { POLY } else { 0 });
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut n = 0;
    while n < 256 {
        let mut crc = tables[0][n];
        let mut k = 1;
        while k < 8 {
            crc = tables[0][(crc & 0xff) as usize] ^ (crc >> 8);
            tables[k][n] = crc;
            k += 1;
        }
        n += 1;
    }
    tables
}
const CRC_TABLES: [[u64; 256]; 8] = crc_tables();

/// Byte-wise reference implementation (one byte per iteration); the fast path must be
/// bit-for-bit identical to this. Kept public for the differential test.
pub fn crc64_bytewise(mut crc: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        crc = CRC_TABLES[0][((crc as u8) ^ byte) as usize] ^ (crc >> 8);
    }
    crc
}

/// Port of Valkey's `crcspeed64little` (`crcspeed.c`) slicing-by-8 loop for
/// CRC64/Jones. Processes eight bytes per iteration with the nested tables, then a
/// byte-wise tail. Equivalent to [`crc64_bytewise`].
pub fn crc64(mut crc: u64, bytes: &[u8]) -> u64 {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        crc ^= word;
        crc = CRC_TABLES[7][(crc & 0xff) as usize]
            ^ CRC_TABLES[6][((crc >> 8) & 0xff) as usize]
            ^ CRC_TABLES[5][((crc >> 16) & 0xff) as usize]
            ^ CRC_TABLES[4][((crc >> 24) & 0xff) as usize]
            ^ CRC_TABLES[3][((crc >> 32) & 0xff) as usize]
            ^ CRC_TABLES[2][((crc >> 40) & 0xff) as usize]
            ^ CRC_TABLES[1][((crc >> 48) & 0xff) as usize]
            ^ CRC_TABLES[0][(crc >> 56) as usize];
    }
    for &byte in remainder {
        crc = CRC_TABLES[0][((crc as u8) ^ byte) as usize] ^ (crc >> 8);
    }
    crc
}

enum Chunk {
    Bytes {
        data: Vec<u8>,
        slot: Option<OverCapSlot>,
    },
    Moved {
        header: Vec<u8>,
        value: RawValue,
        slot: Option<OverCapSlot>,
    },
    /// A record the writer streams from its own source (ADR-0008 step 5b). It holds no encoded
    /// bytes: `est` is the back-pressure charge (see `Shared::view_est`), not an allocation.
    View {
        record: Box<dyn StreamedRecord>,
        est: usize,
    },
    /// A start-of-save clone placeholder (ADR-0010 (c) §2.2, 2a-ii). It holds
    /// no encoded bytes: the writer drains `inbox`, whose items carry their own
    /// `Charge`s. It never passes through the hard cap or the over-cap slot
    /// (§7 N17).
    Clone {
        db: u32,
        key: Box<[u8]>,
        expire: Option<i64>,
        inbox: Arc<view::CloneInbox>,
    },
}
impl Chunk {
    /// Bytes this chunk holds in memory (the snapshot-buffer account and the hard cap). A view
    /// holds none of its own: the value it reads exists regardless of the snapshot.
    fn bytes(&self) -> usize {
        match self {
            Self::Bytes { data, .. } => data.len(),
            Self::Moved { header, value, .. } => header.len() + value.allocation_bytes(),
            Self::View { .. } => 0,
            // Clone items are charged by their own `Charge`s, never by the
            // sink's buffer account (ADR §7: `Chunk::Clone.bytes() == 0`).
            Self::Clone { .. } => 0,
        }
    }
}
struct Queue {
    chunks: VecDeque<Chunk>,
    done: Option<bool>,
    /// Test-only gate: while true the writer does not consume queued chunks, so a test can
    /// deterministically fill the queue and then inject a writer failure.
    hold: bool,
}
struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
    bytes: AtomicUsize,
    /// High-water mark of `bytes + view_est`: buffered bytes plus queued streamed estimates,
    /// so a streamed record counts just as a buffered one would.
    peak: AtomicUsize,
    /// High-water mark of `bytes` alone (real buffered memory, the SnapshotBuffer account).
    peak_memory: AtomicUsize,
    records: AtomicUsize,
    written: AtomicUsize,
    error: Mutex<Option<String>>,
    failed: std::sync::atomic::AtomicBool,
    /// Set by `complete(false)`: the writer stops between two nodes of a streamed record.
    aborted: std::sync::atomic::AtomicBool,
    /// Test-only: the writer waits (until aborted, failed or released) before the second piece
    /// of a streamed record, so a test can hold a view mid-write.
    #[cfg(feature = "test-hooks")]
    hold_in_view: std::sync::atomic::AtomicBool,
    /// Test-only: counts entries into the over-cap gate park (`park_not_hard_blocked`
    /// and the pumping `wait_not_hard_blocked`), so a test can wait until the reader is
    /// parked there instead of sleeping a fixed time and assuming it has arrived.
    #[cfg(feature = "test-hooks")]
    gate_parks: AtomicUsize,
    /// Test-only (2b L2): a `wait_timeout` that actually returned in the
    /// over-cap gate. `gate_parks` counts entry *before* the park; this proves
    /// a real park happened and woke, not just that the branch was entered.
    #[cfg(feature = "test-hooks")]
    gate_wakes: AtomicUsize,
    /// Test-only (2a-ii): clone records the writer started, and empty `pop_wait`
    /// returns (the writer parked on an unsealed, empty clone inbox). Lets a test
    /// wait until the writer is provably inside the clone wait before aborting.
    #[cfg(feature = "test-hooks")]
    clone_writes: AtomicUsize,
    #[cfg(feature = "test-hooks")]
    clone_parks: AtomicUsize,
    /// Test-only (3-iv fix3 L1): keep a failed writer's thread alive until the
    /// test releases it, so a tick can be shown to abort on `failed` alone
    /// instead of leaning on the end block's join.
    #[cfg(any(test, feature = "test-hooks"))]
    hold_after_failure: AtomicBool,
    #[cfg(any(test, feature = "test-hooks"))]
    failure_holds: AtomicUsize,
    /// Test-only (2a-ii M1): items the abort/discard path took out of an inbox
    /// that still held queued items. Lets the race test prove the discard
    /// actually ran with items queued, instead of inferring it from charges.
    #[cfg(any(test, feature = "test-hooks"))]
    discarded_items: AtomicUsize,
    /// Test-only (L4): chunks the writer popped and started writing after the
    /// sink was already aborted. A killed writer that bails out of its pop loop
    /// writes at most the one chunk that was in flight, instead of draining the
    /// whole queue.
    #[cfg(any(test, feature = "test-hooks"))]
    chunks_after_abort: AtomicUsize,
    /// Test-only (2a-ii B.7): the address of the run's first open clone inbox,
    /// set on the executor by `record_clones`/`KvStore::snapshot_pump` and read
    /// by `write_clone` to pin "the writer is parked on the head clone". The
    /// registry is thread-local, so it cannot be queried from the writer
    /// thread; `clone_inboxes` lets the writer tell a stale (already sealed)
    /// head from a genuinely out-of-order one.
    #[cfg(any(test, feature = "test-hooks"))]
    head_inbox: AtomicUsize,
    /// Weak on purpose: this test-only map must not keep an inbox (and the
    /// items queued after a writer failure) alive past `abort_run`.
    #[cfg(any(test, feature = "test-hooks"))]
    clone_inboxes: Mutex<std::collections::HashMap<usize, std::sync::Weak<view::CloneInbox>>>,
    hard_cap: usize,
    /// Bytes of queued chunks that count toward `hard_cap`: those no larger than the cap. The
    /// cap bounds how much *accumulates*; a single record bigger than the cap is already fully
    /// in memory when it is queued (its encoder has built it), so refusing it saves nothing
    /// and failed the BGSAVE of a 600 MB list (P1-1d Ryzen gate). At most one such record is
    /// admitted at a time (see `over_cap`); callers check `hard_blocked()` before encoding,
    /// so no second big buffer is ever built while the writer still drains the first.
    capped: AtomicUsize,
    /// Over-cap whole records currently queued or held by the writer (0 or 1). Admission uses
    /// a `compare_exchange` (0 -> 1): every enqueue runs under the queue lock (single
    /// producer through `StreamSink`), while only the writer `fetch_sub`s, so the CAS is a
    /// backstop against a future lock-free caller admitting two.
    over_cap: AtomicUsize,
    /// Bytes of the over-cap record currently queued or held by the writer (0 when none).
    /// Admitted over-cap bytes plus this counter's high-water mark are the real bound the
    /// over-cap tests assert: at most one record's worth is ever encoded-but-unwritten.
    over_cap_bytes: AtomicUsize,
    /// High-water mark of `over_cap_bytes`: the maximum encoded-but-unwritten over-cap
    /// bytes observed. Replaces the tautological 0/1 `over_cap_peak`.
    over_cap_bytes_peak: AtomicUsize,
    /// Estimated encoded bytes of queued and still-unwritten streamed records. Counts in
    /// `backpressured()` so the reader does not run ahead of the writer, but not in `bytes`,
    /// the cap or the snapshot-buffer account: it is not memory. The writer gives it back node
    /// by node as it writes, so a huge value releases back-pressure as it streams.
    view_est: AtomicUsize,
}
impl Shared {
    /// True while an over-cap record is queued or held by the writer. The progress floor
    /// may never override it: callers must not encode the next record until it clears.
    fn hard_blocked(&self) -> bool {
        self.over_cap.load(Ordering::Acquire) != 0
    }
    /// One ≤ 1 ms park on the over-cap gate, **without** the executor pump (I14).
    ///
    /// A sink method cannot demand the `&mut Db`/`&mut KvStore` witness the pump
    /// needs, so the server `DbSink` uses this through [`HardWaitHandle`] and the
    /// keyspace wait loops (`wait_sink_pumping`) supply the pump between parks.
    /// Returns false only when the caller must abort; true means "retry, the slot
    /// may still be held".
    fn park_not_hard_blocked(&self) -> bool {
        let mut queue = self.lock_queue();
        if self.is_failed() || self.aborted.load(Ordering::Acquire) {
            return false;
        }
        if self.over_cap.load(Ordering::Acquire) == 0 {
            return true;
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if TEST_WAIT_DEADLINE
            .try_with(|cell| {
                cell.get()
                    .is_some_and(|deadline| std::time::Instant::now() >= deadline)
            })
            .unwrap_or(false)
        {
            return false;
        }
        #[cfg(feature = "test-hooks")]
        self.gate_parks.fetch_add(1, Ordering::Relaxed);
        let timed = self
            .wake
            .wait_timeout(queue, std::time::Duration::from_millis(1))
            .unwrap_or_else(|e| e.into_inner());
        queue = timed.0;
        #[cfg(feature = "test-hooks")]
        self.gate_wakes.fetch_add(1, Ordering::Relaxed);
        drop(queue);
        !(self.is_failed() || self.aborted.load(Ordering::Acquire))
    }
    /// Parks on `wake` (holding only the queue lock, released while parked) until the
    /// over-cap slot frees or the snapshot fails/aborts. Returns false when the caller must
    /// abort instead of encoding. The writer's slot release needs no sink lock, so waiting
    /// here never holds the sink mutex or the event loop. Every wait is a 1 ms timeout
    /// loop that re-checks the predicate, `failed` and `aborted`, so a missed notify can
    /// only delay progress by 1 ms, never hang it.
    ///
    /// §2.5(b): each iteration pumps the open clones (200 µs) before parking. The
    /// executor can be parked here on an over-cap slot that sits behind an unsealed
    /// head clone; without the pump the writer never reaches the slot and the save
    /// deadlocks (the G14/C5 shape).
    ///
    /// This is the crate-internal **pumping** loop, reached through
    /// [`HardWaitHandle::wait_not_hard_blocked`] (keyspace-only). `pump` is
    /// the owner whose clones may be touched; the thread-build reader and the
    /// Retired role pass `None` and never pump (A6). It is not the public safe
    /// trait method: the `SnapshotSink::wait_not_hard_blocked` impl on
    /// `StreamSink` loops non-pumping parks (H2), because downstream code may
    /// hold a write handle.
    ///
    /// # Safety (I14)
    /// Every caller is a keyspace wait site reached through `&mut Db` for the
    /// store `pump` names (MED-1); a caller that passes `None` must not hold a
    /// live write handle on any attached table.
    /// This method is `pub(crate)`-only through [`HardWaitHandle::wait_not_hard_blocked`];
    /// the safe public pump entry is `KvStore::snapshot_pump`.
    #[allow(clippy::disallowed_methods)] // FUNNEL: I14 executor wait pump (&mut Db witness).
    fn wait_not_hard_blocked(&self, pump: Option<encodings::hashtable::view::Owner>) -> bool {
        let mut queue = self.lock_queue();
        loop {
            if self.is_failed() || self.aborted.load(Ordering::Acquire) {
                return false;
            }
            if self.over_cap.load(Ordering::Acquire) == 0 {
                return true;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            if TEST_WAIT_DEADLINE
                .try_with(|cell| {
                    cell.get()
                        .is_some_and(|deadline| std::time::Instant::now() >= deadline)
                })
                .unwrap_or(false)
            {
                return false;
            }
            #[cfg(feature = "test-hooks")]
            self.gate_parks.fetch_add(1, Ordering::Relaxed);
            // Release the queue lock for the pump (the pump may seal the head clone the
            // writer is blocked on, which lets it pop the over-cap record and release the
            // slot); then park with a ≤ 1 ms timeout.
            drop(queue);
            // MED-1: pump only the caller's store. The thread-build reader
            // passes `None` and never pumps (A6).
            if let Some(owner) = pump {
                // SAFETY: the caller is a keyspace executor wait site with
                // `&mut Db` for `owner`.
                unsafe { crate::pump_in_wait(owner) };
            }
            queue = self.lock_queue();
            let timed = self
                .wake
                .wait_timeout(queue, std::time::Duration::from_millis(1))
                .unwrap_or_else(|e| e.into_inner());
            queue = timed.0;
            #[cfg(feature = "test-hooks")]
            self.gate_wakes.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// Non-blocking attempt to own the one over-cap slot. `Got` owns it (release by drop),
    /// `Busy` means another record holds it (wait via `wait_not_hard_blocked`, then retry),
    /// `Failed` means the sink failed or was aborted (abort, never retry). Never blocks.
    fn try_acquire_slot(self: &Arc<Self>) -> Acquire {
        if self.is_failed() || self.aborted.load(Ordering::Acquire) {
            return Acquire::Failed;
        }
        match self
            .over_cap
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Acquire::Got(OverCapSlot {
                shared: Arc::clone(self),
            }),
            Err(_) => {
                if self.is_failed() || self.aborted.load(Ordering::Acquire) {
                    Acquire::Failed
                } else {
                    Acquire::Busy
                }
            }
        }
    }
    /// Marks the sink aborted and wakes any `wait_not_hard_blocked` waiter while holding
    /// the queue mutex, so the wakeup cannot slip between the predicate test and the wait.
    /// Needs no sink mutex, so `request_abort` stays prompt even while a reader holds the
    /// sink mutex for a short encode.
    fn abort_sink(&self) {
        self.aborted.store(true, Ordering::Release);
        let queue = self.lock_queue();
        self.wake.notify_all();
        drop(queue);
    }
    /// Gives back a popped or drained chunk's memory accounting. The over-cap slot itself
    /// is released only by dropping its `OverCapSlot` (after this call in the writer, or in
    /// `discard_queued` on abort), whose notify wakes waiters while holding the queue lock.
    fn release(&self, len: usize) {
        self.bytes.fetch_sub(len, Ordering::Relaxed);
        if len <= self.hard_cap {
            self.capped.fetch_sub(len, Ordering::Relaxed);
        } else {
            self.over_cap_bytes.fetch_sub(len, Ordering::Relaxed);
        }
        discharge(Category::SnapshotBuffer, len);
    }
    /// Empties the queue (under the lock) and hands the chunks to the bio thread (views
    /// and large buffers) or frees them outside the lock. A `Chunk::View` drop closes its
    /// registry slot and frees its orphans — up to the size of the list — so it must never
    /// run on the event loop (FLUSHALL ASYNC, sink failure, `record_before_write` aborts):
    /// dequeued views go to `lazyfree` and are dropped on the bio thread, which owns them
    /// exclusively from here on. Large `Bytes`/`Moved` chunks go the same way; small ones
    /// free inline. The over-cap token itself is cheap and drops on the caller.
    fn discard_queued(&self) {
        let chunks: Vec<Chunk> = self.lock_queue().chunks.drain(..).collect();
        for chunk in chunks {
            self.release(chunk.bytes());
            match chunk {
                Chunk::View { record, est } => {
                    self.view_est.fetch_sub(est, Ordering::Relaxed);
                    crate::lazyfree::submit_view(record);
                }
                Chunk::Moved {
                    header,
                    value,
                    slot,
                } => {
                    drop(slot);
                    drop(header);
                    if value.allocation_bytes() >= MOVE_MIN_BYTES {
                        crate::lazyfree::submit_moved(value);
                    } else {
                        drop(value);
                    }
                }
                Chunk::Bytes { data, slot } => {
                    drop(slot);
                    if data.len() >= MOVE_MIN_BYTES {
                        crate::lazyfree::submit_buffer(data);
                    } else {
                        drop(data);
                    }
                }
                Chunk::Clone { inbox, .. } => {
                    // Drain under the inbox lock and hand the items to bio, so
                    // their charges discharge even while the executor's
                    // `CloneState` (another `Arc`) still holds the inbox open.
                    // Dropping only the `Arc` would free nothing in that case.
                    let items = take_discarded(self, &inbox);
                    crate::lazyfree::submit_clone_items(items);
                    drop(inbox);
                }
            }
        }
    }
    /// Lock the queue, treating a poisoned mutex (a writer panic while holding it) as a
    /// snapshot failure rather than panicking the executor. The guard is still recovered so
    /// the caller can drain and clean up.
    fn lock_queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        let failed = &self.failed;
        self.queue.lock().unwrap_or_else(|e| {
            failed.store(true, Ordering::Release);
            e.into_inner()
        })
    }
    fn fail(&self, msg: impl Into<String>) {
        self.failed.store(true, Ordering::Release);
        let msg = msg.into();
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(msg);
        }
        // Wake any producer waiting for the over-cap slot while holding the queue mutex,
        // so the wakeup cannot slip between its predicate test and its wait.
        let queue = self.lock_queue();
        self.wake.notify_all();
        drop(queue);
    }
    fn take_error(&self) -> Option<String> {
        self.error.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
    /// Test-only (3-iv fix3 L1): once the writer has failed, park it (releasing
    /// the queue lock while waiting) until the test releases the hold. The
    /// writer thread stays alive, so `StreamHandle::is_finished()` is false and
    /// the end block cannot mask a missing tick failure check.
    #[cfg(any(test, feature = "test-hooks"))]
    fn hold_after_failure_for_test(&self) {
        if !self.hold_after_failure.load(Ordering::Acquire) {
            return;
        }
        self.failure_holds.fetch_add(1, Ordering::Release);
        let mut queue = self.lock_queue();
        while self.hold_after_failure.load(Ordering::Acquire) {
            let timed = self
                .wake
                .wait_timeout(queue, std::time::Duration::from_millis(10))
                .unwrap_or_else(|e| e.into_inner());
            queue = timed.0;
        }
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn failure_holds(&self) -> usize {
        self.failure_holds.load(Ordering::Acquire)
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_hold_after_failure(&self, hold: bool) {
        self.hold_after_failure.store(hold, Ordering::Release);
        let _queue = self.lock_queue();
        self.wake.notify_all();
    }
    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }
    pub fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }
    #[cfg(any(test, feature = "test-hooks"))]
    #[allow(dead_code)] // Read only by the in-crate M1 race test.
    fn discarded_items(&self) -> usize {
        self.discarded_items.load(Ordering::Relaxed)
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn note_chunk_after_abort(&self) {
        self.chunks_after_abort.fetch_add(1, Ordering::Relaxed);
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn chunks_after_abort(&self) -> usize {
        self.chunks_after_abort.load(Ordering::Relaxed)
    }
    fn enqueue(&self, chunk: Chunk) -> Result<(), Chunk> {
        self.enqueue_checked(chunk, false, None)
    }
    /// `whole_record`: the chunk is one finished record whose encoder already built it in
    /// memory, so one record larger than the cap is admitted on its own (see `capped` and
    /// `over_cap`). A failed or aborted snapshot refuses instead of admitting. Returns
    /// `Ok` when the chunk was admitted (N8: callers only count `records` on `Ok`), and
    /// the chunk back when it was refused, so the caller can hand a record to its owner
    /// instead of dropping it silently.
    ///
    /// The over-cap slot is owned by an `OverCapSlot` token: `slot` must be `Some` exactly
    /// when `len > hard_cap`. A call that arrives over-cap without a token is a gate
    /// violation (the caller encoded without acquiring): it fails the snapshot with a
    /// distinct message instead of parking, so nothing ever parks while holding the sink
    /// mutex or the event loop. Because of RAII, a panic between acquire and enqueue drops
    /// the token and releases the slot.
    // port of valkey-9.1.2 rdb.c:rdbSaveRio (admission bound)
    fn enqueue_checked(
        &self,
        chunk: Chunk,
        whole_record: bool,
        slot: Option<OverCapSlot>,
    ) -> Result<(), Chunk> {
        let len = chunk.bytes();
        if len > self.hard_cap && !whole_record {
            drop(slot);
            self.fail("snapshot hard buffer cap exceeded");
            return Err(chunk);
        }
        if len > self.hard_cap {
            if self.is_failed() || self.aborted.load(Ordering::Acquire) {
                return Err(chunk);
            }
            let Some(token) = slot else {
                debug_assert!(
                    false,
                    "over-cap enqueue without a slot: acquire before encoding"
                );
                self.fail("snapshot over-cap record without slot");
                return Err(chunk);
            };
            // Rebuild the queued chunk so the over-cap entry carries its token inside.
            let chunk = match chunk {
                Chunk::Bytes { data, .. } => Chunk::Bytes {
                    data,
                    slot: Some(token),
                },
                Chunk::Moved { header, value, .. } => Chunk::Moved {
                    header,
                    value,
                    slot: Some(token),
                },
                Chunk::View { record, est } => {
                    debug_assert!(
                        false,
                        "streamed view carries no over-cap bytes: must not hold a slot"
                    );
                    Chunk::View { record, est }
                }
                c @ Chunk::Clone { .. } => {
                    debug_assert!(false, "a clone chunk carries no over-cap bytes");
                    c
                }
            };
            self.over_cap_bytes.fetch_add(len, Ordering::Relaxed);
            self.over_cap_bytes_peak.fetch_max(
                self.over_cap_bytes.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            // Queue below with the token inside; the writer drops it after the write.
            // Fall through to the common queueing with `chunk` rebound.
            if let Chunk::View { est, .. } = &chunk {
                self.view_est.fetch_add(*est, Ordering::Relaxed);
            }
            charge(Category::SnapshotBuffer, len);
            let now = self.bytes.fetch_add(len, Ordering::Relaxed) + len;
            self.peak_memory.fetch_max(now, Ordering::Relaxed);
            let total = now + self.view_est.load(Ordering::Relaxed);
            self.peak.fetch_max(total, Ordering::Relaxed);
            let mut queue = self.lock_queue();
            let was_empty = queue.chunks.is_empty();
            queue.chunks.push_back(chunk);
            drop(queue);
            if was_empty || now >= WAKE_BYTES {
                self.wake.notify_one();
            }
            return Ok(());
        }
        // The record fits: a token passed by mistake is dropped here, releasing the slot
        // right away (fixes the CRITICAL reservation leak).
        drop(slot);
        let chunk = match chunk {
            Chunk::Bytes { data, .. } => Chunk::Bytes { data, slot: None },
            Chunk::Moved { header, value, .. } => Chunk::Moved {
                header,
                value,
                slot: None,
            },
            v @ Chunk::View { .. } => v,
            c @ Chunk::Clone { .. } => c,
        };
        if self.capped.load(Ordering::Acquire).saturating_add(len) > self.hard_cap {
            self.fail("snapshot hard buffer cap exceeded");
            return Err(chunk);
        }
        self.capped.fetch_add(len, Ordering::Relaxed);
        if let Chunk::View { est, .. } = &chunk {
            self.view_est.fetch_add(*est, Ordering::Relaxed);
        }
        charge(Category::SnapshotBuffer, len);
        let now = self.bytes.fetch_add(len, Ordering::Relaxed) + len;
        self.peak_memory.fetch_max(now, Ordering::Relaxed);
        // The peak covers buffered bytes and queued view estimates together, so a streamed
        // record counts just as a buffered one would and the `peak < hard_cap` assertion is
        // not vacuous.
        let total = now + self.view_est.load(Ordering::Relaxed);
        self.peak.fetch_max(total, Ordering::Relaxed);
        // Wake the writer only when it may be asleep (the queue was empty) or when a
        // megabyte is waiting; otherwise it is busy and will find the chunk on its own.
        let mut queue = self.lock_queue();
        let was_empty = queue.chunks.is_empty();
        queue.chunks.push_back(chunk);
        drop(queue);
        if was_empty || now >= WAKE_BYTES {
            self.wake.notify_one();
        }
        Ok(())
    }
    fn complete(&self, success: bool) {
        if !success {
            self.aborted.store(true, Ordering::Release);
        }
        // Discharge queued chunks whenever this snapshot is not a success, the writer
        // has already failed, or the sink was aborted (L-3): an abort followed by
        // `finish(true)` must never rename a partial dump. Queued views are dropped
        // here, so their slots close.
        if !success || self.is_failed() || self.is_aborted() {
            self.discard_queued();
        }
        let mut queue = self.lock_queue();
        queue.done = Some(success);
        drop(queue);
        self.wake.notify_one();
    }
    /// Discharge every chunk still queued once the writer has stopped (write error or
    /// panic) or once a failure is observed in `wait()`/`Drop`. Draining empties the queue
    /// under the lock, so the writer, `wait()` and `Drop` cannot double-discharge a chunk.
    fn drain_remaining(&self) {
        self.discard_queued();
    }
}

/// Ownership token for the one over-cap slot. The token is the only way to admit a
/// record above `hard_cap`: `try_acquire_slot` hands one out, `record_encoded` /
/// `enqueue_checked` take it, and the queued `Chunk` carries it until the writer drops it
/// after writing (or `discard_queued` drops it on abort). Dropping without enqueueing
/// releases the slot right away (a record that turned out to fit, a failure, or a panic
/// between acquire and enqueue), so hand-managed reserve/cancel pairs cannot leak.
pub struct OverCapSlot {
    shared: Arc<Shared>,
}
// SAFETY: the slot owns one `Arc<Shared>`; `Shared` is `Send + Sync`, so moving the token
// across threads is sound.
unsafe impl Send for OverCapSlot {}
impl Drop for OverCapSlot {
    fn drop(&mut self) {
        // Release while holding the queue mutex and notify there, so the wakeup cannot slip
        // between a waiter's predicate test and its wait (fixes the lost wakeup).
        let queue = self.shared.lock_queue();
        self.shared.over_cap.fetch_sub(1, Ordering::Release);
        self.shared.wake.notify_all();
        drop(queue);
    }
}

/// Result of `try_acquire_slot`: `Got` owns the slot, `Busy` means another record holds
/// it (wait, then retry), `Failed` means the sink failed or was aborted (abort, never a
/// retry). `Failed` and `Busy` are never mixed up.
pub enum Acquire {
    Got(OverCapSlot),
    Busy,
    Failed,
}

/// Non-blocking answer of a sink admission method (`record_raw`): `Admitted` means the
/// record is buffered or queued, `Busy` means the over-cap slot is held by another
/// record (drop any sink lock, wait with no lock held, then retry), `Failed` means the
/// sink failed or was aborted (abort, never retry). Sink methods never park: a method
/// that would have waited returns `Busy` instead, so waiting while holding the sink
/// mutex (which deadlocked a token holder needing that mutex to enqueue) is impossible.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SinkRecord {
    Admitted,
    Busy,
    Failed,
}

/// Outcome of [`SnapshotSink::record_streamed`](crate::SnapshotSink::record_streamed):
/// like [`SinkRecord`], but the record comes back when it was not admitted, so the
/// caller can tell a retryable `Busy` (the over-cap slot is held: wait with no sink
/// lock held, then retry) from a terminal `Failed` (abort, never retry). Sink methods
/// never park.
pub enum StreamedStatus {
    Admitted,
    Busy(Box<dyn StreamedRecord>),
    Failed(Box<dyn StreamedRecord>),
}

// Test-only bound on an over-cap wait (2b REDs): when set, `wait_not_hard_blocked`
// returns false once the deadline passes instead of parking forever, so a test whose
// pump was removed fails in bounded time rather than hanging CI.
#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static TEST_WAIT_DEADLINE: std::cell::Cell<Option<std::time::Instant>> =
        const { std::cell::Cell::new(None) };
}

/// Set or clear this thread's test-only over-cap wait deadline.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn set_test_wait_deadline(deadline: Option<std::time::Instant>) {
    let _ = TEST_WAIT_DEADLINE.try_with(|cell| cell.set(deadline));
}

/// Whether this thread's test-only wait deadline has passed (3-iii T4): the
/// pumped `wait_claim`/`wait_below_limit`/executor gate loops use it so a
/// removed pump fails in bounded time instead of hanging.
#[cfg(any(test, feature = "test-hooks"))]
#[cfg_attr(not(feature = "snapshot-thread"), allow(dead_code))] // used by the thread-build pumped waits
pub(crate) fn test_wait_deadline_passed() -> bool {
    TEST_WAIT_DEADLINE
        .try_with(|cell| {
            cell.get()
                .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        })
        .unwrap_or(false)
}

/// Cloneable wait/abort handle for the over-cap slot. Lets the traversal thread park on
/// `Shared::wake` and lets `request_abort` wake it without taking the sink mutex: the
/// handle owns its own `Arc<Shared>`, so neither side holds the sink lock while waiting
/// or aborting.
#[derive(Clone)]
pub struct HardWaitHandle {
    shared: Arc<Shared>,
}
impl HardWaitHandle {
    /// True while an over-cap record is queued or held by the writer.
    pub fn hard_blocked(&self) -> bool {
        self.shared.hard_blocked()
    }
    /// One ≤ 1 ms park on the over-cap gate, with no pump. Safe: it runs no clone
    /// copy, so it cannot violate I14. The server `DbSink` uses this (it has no
    /// `&mut Db`/`&mut KvStore` witness to pump with); keyspace wait loops pump
    /// around it via `wait_sink_pumping`.
    pub fn park_not_hard_blocked(&self) -> bool {
        self.shared.park_not_hard_blocked()
    }
    /// Parks (1 ms timeout loop) until the slot frees or the snapshot fails/aborts,
    /// pumping the clones of `pump` each iteration; `None` never pumps. False
    /// means abort.
    ///
    /// Crate-internal: the pump requires the I14 premise (no live keyspace write
    /// handle, only the caller's store's clones touched), which only the
    /// keyspace wait sites satisfy. Downstream crates use
    /// [`HardWaitHandle::park_not_hard_blocked`] (no pump) or, on the executor,
    /// `KvStore::snapshot_pump`.
    #[allow(clippy::disallowed_methods)] // FUNNEL: I14 executor wait pump (&mut Db witness).
    #[cfg_attr(
        not(any(test, feature = "snapshot-thread")),
        allow(dead_code) // used by keyspace tests only outside the thread build
    )]
    pub(crate) fn wait_not_hard_blocked(
        &self,
        pump: Option<encodings::hashtable::view::Owner>,
    ) -> bool {
        self.shared.wait_not_hard_blocked(pump)
    }
    /// Non-blocking attempt to own the slot for an encode that has not happened yet.
    pub fn try_acquire_slot(&self) -> Acquire {
        self.shared.try_acquire_slot()
    }
    /// The hard buffer cap this handle guards: only records whose upper-bound estimate
    /// exceeds it ever touch the slot.
    pub fn hard_cap(&self) -> usize {
        self.shared.hard_cap
    }
    /// True once the sink can make no progress (writer I/O error or panic).
    pub fn failed(&self) -> bool {
        self.shared.is_failed()
    }
    /// Wakes any waiter promptly, without needing the sink mutex.
    pub fn abort(&self) {
        self.shared.abort_sink();
    }
    /// Test-only: hold or release the writer inside the next streamed record, so a test
    /// can force a snapshot to wait on a live view and release it from another thread
    /// (the handle is `Clone + Send`, unlike the writer `StreamHandle`).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_hold_in_view(&self, hold: bool) {
        self.shared.hold_in_view.store(hold, Ordering::Release);
    }
    /// Test-only: how often any thread has parked on the over-cap gate.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_gate_parks(&self) -> usize {
        self.shared.gate_parks.load(Ordering::Acquire)
    }
    /// Test-only (2b L2): how often a `wait_timeout` in the over-cap gate
    /// actually returned (a real park, not just entering the branch).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_gate_wakes(&self) -> usize {
        self.shared.gate_wakes.load(Ordering::Acquire)
    }
}

pub struct StreamSink {
    shared: Arc<Shared>,
    pending: Vec<u8>,
    /// Records buffered in `pending` but not yet admitted: counted only once the
    /// containing chunk is admitted (L3), so a refused flush never overcounts.
    pending_records: usize,
    db: Option<u32>,
    limit: usize,
    completed: bool,
    format: StreamFormat,
    /// One run's counters, kept so `backpressured` can read the **unwritten**
    /// total (`bytes - pin`, A6). `None` until `record_clones` runs; all clones
    /// of a run share the same counters. Deliberately NOT an inbox: holding an
    /// inbox here would pin items queued after a writer failure until the sink
    /// dropped (2a-ii M1).
    clone_probe: Option<view::RunCounters>,
}
impl StreamSink {
    /// Clones the over-cap wait/abort handle, so a caller can park or abort without
    /// holding any sink lock.
    pub fn hard_wait_handle(&self) -> HardWaitHandle {
        HardWaitHandle {
            shared: Arc::clone(&self.shared),
        }
    }
    /// Run-wide unwritten clone bytes (`bytes - pin`, A6): back-pressure counts
    /// what the writer still has to write, not the pin (pre-existing memory that
    /// waiting cannot reduce).
    fn clone_unwritten(&self) -> usize {
        self.clone_probe
            .as_ref()
            .map_or(0, view::RunCounters::unwritten)
    }
    fn flush_pending(&mut self) -> bool {
        if self.pending.is_empty() {
            return !self.shared.is_failed();
        }
        let admitted = self
            .shared
            .enqueue(Chunk::Bytes {
                data: std::mem::take(&mut self.pending),
                slot: None,
            })
            .is_ok();
        if admitted {
            let n = std::mem::take(&mut self.pending_records);
            if n != 0 {
                self.shared.records.fetch_add(n, Ordering::Relaxed);
            }
            true
        } else {
            self.pending_records = 0;
            false
        }
    }
    fn append(&mut self, payload: &[u8]) {
        self.pending
            .extend_from_slice(&(payload.len() as u64).to_le_bytes());
        self.pending.extend_from_slice(payload);
        // Flush at the chunk boundary, and also once the buffer alone reaches the
        // backpressure limit. Otherwise `backpressured()` (queued + pending >= limit) can
        // stay true forever when `limit < CHUNK` and the whole snapshot is smaller than
        // CHUNK: the executor would stop stepping and never flush `pending`, so the writer
        // would wait on the condition variable with an empty queue. Flushing makes room and
        // lets the writer signal progress.
        if self.pending.len() >= CHUNK || self.pending.len() >= self.limit.max(1) {
            self.flush_pending();
        }
    }
    fn append_raw(&mut self, payload: &[u8]) {
        self.pending.extend_from_slice(payload);
        if self.pending.len() >= CHUNK || self.pending.len() >= self.limit.max(1) {
            self.flush_pending();
        }
    }

    /// Appends the SELECTDB framing when the record's database differs from the last one.
    fn select_db(&mut self, db: u32) {
        if self.db != Some(db) {
            match &self.format {
                StreamFormat::Rdb { counts } => {
                    let (keys, expires) = counts[db as usize];
                    let mut select = vec![0xfe];
                    rdb_length(&mut select, db as usize);
                    select.push(0xfb);
                    rdb_length(&mut select, keys);
                    rdb_length(&mut select, expires);
                    self.append_raw(&select);
                }
                StreamFormat::Kss => {
                    let mut select = [0u8; 5];
                    select[0] = 1;
                    select[1..].copy_from_slice(&db.to_le_bytes());
                    self.append(&select);
                }
            }
            self.db = Some(db);
        }
    }

    // port of valkey-9.1.2 rdb.c:rdbSaveKeyValuePair
    // `slot` is `Some` only for a large moved value whose estimate exceeded the cap
    // (M-1): buffered small values never carry it.
    fn record_rdb(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
        count: (usize, usize),
        slot: Option<OverCapSlot>,
    ) {
        if self.db != Some(db) {
            let mut select = vec![0xfe];
            rdb_length(&mut select, db as usize);
            select.push(0xfb);
            let (keys, expires) = count;
            rdb_length(&mut select, keys);
            rdb_length(&mut select, expires);
            self.append_raw(&select);
            self.db = Some(db);
        }
        let mut header = [0u8; 10];
        let mut header_len = 0;
        if let Some(ms) = expire {
            header[0] = 0xfc;
            header[1..9].copy_from_slice(&ms.to_le_bytes());
            header_len = 9;
        }
        header[header_len] = 0; // RDB_TYPE_STRING
        header_len += 1;
        let (key_len, key_len_bytes) = rdb_length_bytes(key.len());
        match value {
            ValueRef::Bytes(bytes) => {
                let (value_len, value_len_bytes) = rdb_length_bytes(bytes.len());
                self.pending.reserve(
                    header_len + key_len_bytes + key.len() + value_len_bytes + bytes.len(),
                );
                self.pending.extend_from_slice(&header[..header_len]);
                self.pending.extend_from_slice(&key_len[..key_len_bytes]);
                self.pending.extend_from_slice(key);
                self.pending
                    .extend_from_slice(&value_len[..value_len_bytes]);
                self.pending.extend_from_slice(bytes);
                // Buffered, not yet admitted: counted when the containing chunk is.
                self.pending_records += 1;
            }
            ValueRef::Integer(number) => {
                let text = number.to_string();
                let (value_len, value_len_bytes) = rdb_length_bytes(text.len());
                self.pending.extend_from_slice(&header[..header_len]);
                self.pending.extend_from_slice(&key_len[..key_len_bytes]);
                self.pending.extend_from_slice(key);
                self.pending
                    .extend_from_slice(&value_len[..value_len_bytes]);
                self.pending.extend_from_slice(text.as_bytes());
                self.pending_records += 1;
            }
            ValueRef::Object(_) => unreachable!("objects are encoded by record_raw"),
            ValueRef::Moved(raw) if raw.len() < MOVE_MIN_BYTES => {
                let bytes = raw.bytes();
                let (value_len, value_len_bytes) = rdb_length_bytes(bytes.len());
                self.pending.extend_from_slice(&header[..header_len]);
                self.pending.extend_from_slice(&key_len[..key_len_bytes]);
                self.pending.extend_from_slice(key);
                self.pending
                    .extend_from_slice(&value_len[..value_len_bytes]);
                self.pending.extend_from_slice(bytes);
                self.pending_records += 1;
            }
            ValueRef::Moved(raw) => {
                let mut own_header = Vec::with_capacity(header_len + key_len_bytes + key.len() + 9);
                own_header.extend_from_slice(&header[..header_len]);
                own_header.extend_from_slice(&key_len[..key_len_bytes]);
                own_header.extend_from_slice(key);
                rdb_length(&mut own_header, raw.len());
                self.flush_pending();
                // A slot means the caller estimated over the cap (M-1): the move is one
                // whole record carrying the token. Without it an over-cap move is
                // refused loudly, as before.
                let whole = slot.is_some();
                if self
                    .shared
                    .enqueue_checked(
                        Chunk::Moved {
                            header: own_header,
                            value: raw,
                            slot: None,
                        },
                        whole,
                        slot,
                    )
                    .is_err()
                {
                    return;
                }
                self.shared.records.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        if self.pending.len() >= CHUNK || self.pending.len() >= self.limit.max(1) {
            self.flush_pending();
        }
    }
    /// Admission status after a non-blocking `record_raw` body ran: the sink may have
    /// failed (or been aborted) under us; report it so the caller aborts instead of
    /// marking the entry recorded.
    fn record_status(&self) -> SinkRecord {
        if self.failed() || self.shared.is_aborted() {
            SinkRecord::Failed
        } else {
            SinkRecord::Admitted
        }
    }
    /// KSS/Plain string path of `record_raw` (non-RDB formats only): buffer small values,
    /// queue moved ones. Never waits; only a large moved value whose estimate exceeded
    /// the cap carries the over-cap slot (M-1).
    /// `slot` is `Some` only for a large moved value whose estimate exceeded the cap
    /// (M-1): buffered small values never carry it.
    fn record_plain(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
        slot: Option<OverCapSlot>,
    ) {
        if self.db != Some(db) {
            let mut select = [0u8; 5];
            select[0] = 1;
            select[1..].copy_from_slice(&db.to_le_bytes());
            self.append(&select);
            self.db = Some(db);
        }
        let mut integer = [0u8; 20];
        let bytes = match &value {
            ValueRef::Bytes(v) => *v,
            ValueRef::Integer(n) => {
                let mut unsigned = n.unsigned_abs();
                let mut at = integer.len();
                loop {
                    at -= 1;
                    integer[at] = b'0' + (unsigned % 10) as u8;
                    unsigned /= 10;
                    if unsigned == 0 {
                        break;
                    }
                }
                if *n < 0 {
                    at -= 1;
                    integer[at] = b'-';
                }
                &integer[at..]
            }
            ValueRef::Moved(_) | ValueRef::Object(_) => &[],
        };
        let value_len = match &value {
            ValueRef::Moved(v) => v.len(),
            _ => bytes.len(),
        };
        let payload_len = 26usize + key.len() + value_len;
        let mut header = [0u8; 34];
        header[..8].copy_from_slice(&(payload_len as u64).to_le_bytes());
        header[8] = 2;
        header[9] = u8::from(expire.is_some());
        header[10..18].copy_from_slice(&expire.unwrap_or_default().to_le_bytes());
        header[18..26].copy_from_slice(&(key.len() as u64).to_le_bytes());
        header[26..34].copy_from_slice(&(value_len as u64).to_le_bytes());
        match value {
            ValueRef::Object(_) => unreachable!("objects are encoded by record_raw"),
            ValueRef::Moved(raw) => {
                // Earlier records (including SELECTDB) must precede this separately queued SDS.
                self.flush_pending();
                let mut own_header = Vec::with_capacity(header.len() + key.len());
                own_header.extend_from_slice(&header);
                own_header.extend_from_slice(key);
                // A slot means the caller estimated over the cap (M-1): the move is one
                // whole record carrying the token.
                let whole = slot.is_some();
                if self
                    .shared
                    .enqueue_checked(
                        Chunk::Moved {
                            header: own_header,
                            value: raw,
                            slot: None,
                        },
                        whole,
                        slot,
                    )
                    .is_ok()
                {
                    self.shared.records.fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => {
                self.pending.extend_from_slice(&header);
                self.pending.extend_from_slice(key);
                self.pending.extend_from_slice(bytes);
                // Buffered, not yet admitted: counted when the containing chunk is.
                self.pending_records += 1;
                if self.pending.len() >= CHUNK || self.pending.len() >= self.limit.max(1) {
                    self.flush_pending();
                }
            }
        }
    }
}
impl SnapshotSink for StreamSink {
    fn supports_clones(&self) -> bool {
        // KSS encodes streamed bodies inline on the caller's thread, which would
        // block the executor on an inbox; only the RDB writer streams clones.
        matches!(self.format, StreamFormat::Rdb { .. })
    }
    #[cfg(any(test, feature = "test-hooks"))]
    fn set_clone_head(&self, head: usize) {
        self.shared.head_inbox.store(head, Ordering::Relaxed);
    }
    fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
        #[cfg(any(test, feature = "test-hooks"))]
        if REFUSE_CLONES.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(batch);
        }
        if !self.supports_clones() || self.completed || self.failed() || self.shared.is_aborted() {
            return Err(batch);
        }
        // Back-pressure reads the run's unwritten total from any one inbox of
        // the run (all clones share the run counters). Keep the first.
        if self.clone_probe.is_none() {
            self.clone_probe = batch.first().map(|r| r.inbox.run_counters());
        }
        #[cfg(any(test, feature = "test-hooks"))]
        let batch_ptrs: Vec<usize> = batch
            .iter()
            .map(|r| Arc::as_ptr(&r.inbox) as usize)
            .collect();
        let mut iter = batch.into_iter();
        while let Some(rec) = iter.next() {
            #[cfg(any(test, feature = "test-hooks"))]
            self.shared
                .clone_inboxes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(Arc::as_ptr(&rec.inbox) as usize, Arc::downgrade(&rec.inbox));
            if self.completed || self.failed() || self.shared.is_aborted() {
                // Give the unprocessed rest back so the caller can abort the run.
                let mut rest = vec![rec];
                rest.extend(iter);
                return Err(rest);
            }
            self.select_db(rec.db);
            // Every earlier record (including SELECTDB) must precede the
            // placeholder, whose body the writer produces later.
            if !self.flush_pending() {
                let mut rest = vec![rec];
                rest.extend(iter);
                return Err(rest);
            }
            let chunk = Chunk::Clone {
                db: rec.db,
                key: rec.key,
                expire: rec.expire,
                inbox: rec.inbox,
            };
            if self.shared.enqueue(chunk).is_err() {
                let mut rest = Vec::new();
                rest.extend(iter);
                return Err(rest);
            }
            self.shared.records.fetch_add(1, Ordering::Relaxed);
        }
        // Invariant #3 (B.7): the placeholders are enqueued in the same order
        // the registry opened the clones (one executor sequence: attach then
        // record per Db). This is what makes `open[0]` the clone the writer is
        // blocked on. The batch is a suffix of `open`: it holds this Db's
        // clones after any earlier Dbs' still-open ones.
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let open = view::debug_open_inboxes();
            let start = open.len().saturating_sub(batch_ptrs.len());
            debug_assert_eq!(
                &open[start..],
                &batch_ptrs[..],
                "clone batch order != registry open order"
            );
            // B.7 writer-side head hook: tell the writer which inbox is the
            // run's first open one. The pump refreshes this after every step.
            if let Some(&head) = open.first() {
                self.shared.head_inbox.store(head, Ordering::Relaxed);
            }
        }
        Ok(())
    }
    fn record(&mut self, record: Record) {
        // `Bytes` values never touch the over-cap slot, so `record_raw` cannot return
        // `Busy` here; a `Failed` sink drops the record, as before.
        let _ = self.record_raw(
            record.db,
            &record.key,
            ValueRef::Bytes(&record.value),
            record.expire,
        );
    }
    fn blob_format(&self) -> BlobFormat {
        match self.format {
            StreamFormat::Kss => BlobFormat::Kss,
            StreamFormat::Rdb { .. } => BlobFormat::Rdb,
        }
    }
    fn record_encoded(
        &mut self,
        db: u32,
        _key: &[u8],
        _expire: Option<i64>,
        encoded: Vec<u8>,
        slot: Option<OverCapSlot>,
    ) {
        if self.completed || self.failed() {
            return;
        }
        self.select_db(db);
        // The finished buffer moves into the queue: no copy of the value.
        self.flush_pending();
        let chunk = Chunk::Bytes {
            data: encoded,
            slot: None,
        };
        if self.shared.enqueue_checked(chunk, true, slot).is_ok() {
            self.shared.records.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn record_streamed(&mut self, record: Box<dyn StreamedRecord>) -> StreamedStatus {
        if self.completed || self.failed() {
            return StreamedStatus::Failed(record);
        }
        // The writer streams RDB bodies; the KSS record needs its length up front.
        // Same over-cap gate as the encoded path, but non-blocking: `Busy` means the
        // slot is held (drop any sink lock, wait with no lock held, then retry),
        // `Failed` means the sink failed or was aborted (abort, never retry). The
        // encode below holds only `&mut`, and the thread build bypasses this branch
        // in `emit_view`, which waits outside the sink lock.
        // Sink methods never park while a caller may hold the sink mutex.
        if !matches!(self.format, StreamFormat::Rdb { .. }) {
            let est = record.estimated_bytes();
            let mut slot: Option<OverCapSlot> = None;
            if est > self.shared.hard_cap {
                match self.shared.try_acquire_slot() {
                    Acquire::Got(s) => slot = Some(s),
                    Acquire::Busy => return StreamedStatus::Busy(record),
                    Acquire::Failed => return StreamedStatus::Failed(record),
                }
            } else if self.shared.hard_blocked() {
                return StreamedStatus::Busy(record);
            }
            let format = self.blob_format();
            let mut body_error: Option<String> = None;
            let encoded = encode_object_record(format, record.key(), record.expire(), &mut |out| {
                if let Err(e) = record.write_body(&mut |piece| {
                    out.extend_from_slice(piece);
                    Ok(())
                }) {
                    body_error = Some(e.to_string());
                }
                record.type_byte()
            });
            // A streamed body that failed must not be committed as a truncated record:
            // fail the snapshot and give the record back so its slot closes.
            if let Some(msg) = body_error {
                drop(slot);
                self.shared.fail(msg);
                return StreamedStatus::Failed(record);
            }
            if encoded.len() <= self.shared.hard_cap {
                drop(slot);
                self.record_encoded(record.db(), record.key(), record.expire(), encoded, None);
            } else {
                // `slot` is `Some` here (est was an upper bound, so an over-cap encoding
                // implies we acquired); if the estimate missed, the gate violation fails
                // loudly instead of parking.
                self.record_encoded(record.db(), record.key(), record.expire(), encoded, slot);
            }
            return StreamedStatus::Admitted;
        }
        self.select_db(record.db());
        self.flush_pending();
        let est = record.estimated_bytes();
        // A refused view comes back instead of being dropped inside the queue: for a
        // view `len == 0`, so the current accounting makes a refusal unreachable, but
        // if it ever happens the record must fail loudly instead of vanishing from the
        // dump while `Admitted` claims it was written.
        match self.shared.enqueue(Chunk::View { record, est }) {
            Ok(()) => {
                self.shared.records.fetch_add(1, Ordering::Relaxed);
                StreamedStatus::Admitted
            }
            Err(Chunk::View { record, .. }) => StreamedStatus::Failed(record),
            Err(_) => unreachable!("a refused view comes back as a view"),
        }
    }
    fn record_raw(
        &mut self,
        db: u32,
        key: &[u8],
        value: ValueRef<'_>,
        expire: Option<i64>,
    ) -> SinkRecord {
        // Once `finish` has run the sink is returned to the caller; a late `record_raw`
        // must not enqueue a chunk after `done` was set.
        if self.completed || self.failed() || self.shared.is_aborted() {
            return SinkRecord::Failed;
        }
        // Upper-bound estimate of the encoded object, when there is one. `None` for
        // strings/ints/moved values, which never touch the over-cap slot.
        let object_est = match &value {
            ValueRef::Object(obj) => Some(
                obj.alloc_bytes()
                    .saturating_add(key.len())
                    .saturating_add(64),
            ),
            _ => None,
        };
        if let Some(est) = object_est {
            // Object path: never wait. The thread-build caller holds the sink mutex
            // here, and a token holder needs that same mutex to enqueue, so parking
            // deadlocks BGSAVE (HIGH). Return `Busy`; the caller drops the lock, waits
            // with no lock held, and retries.
            if self.shared.hard_blocked() {
                return SinkRecord::Busy;
            }
            if self.shared.is_aborted() {
                return SinkRecord::Failed;
            }
            // Acquire before encoding when the record could exceed the cap, so no
            // second big buffer is built while one is in flight.
            if est > self.shared.hard_cap {
                match self.shared.try_acquire_slot() {
                    Acquire::Got(slot) => {
                        let encoded = encode_record(self.blob_format(), key, &value, expire);
                        if encoded.len() <= self.shared.hard_cap {
                            drop(slot);
                            self.record_encoded(db, key, expire, encoded, None);
                        } else {
                            self.record_encoded(db, key, expire, encoded, Some(slot));
                        }
                        return self.record_status();
                    }
                    Acquire::Busy => return SinkRecord::Busy,
                    Acquire::Failed => return SinkRecord::Failed,
                }
            }
            let encoded = encode_record(self.blob_format(), key, &value, expire);
            if encoded.len() <= self.shared.hard_cap {
                self.record_encoded(db, key, expire, encoded, None);
                return self.record_status();
            }
            // The estimate said the record fits but the encoding is over the cap: the
            // bound was violated. Take the slot if it is still free, else let the
            // caller retry; never park and never fail loudly on a transient race.
            match self.shared.try_acquire_slot() {
                Acquire::Got(slot) => {
                    self.record_encoded(db, key, expire, encoded, Some(slot));
                    self.record_status()
                }
                Acquire::Busy => SinkRecord::Busy,
                Acquire::Failed => SinkRecord::Failed,
            }
        } else {
            // Strings/ints/moved values (M-1): estimate the encoded record and own the
            // over-cap slot before building anything, exactly like the object path.
            // Without this the write hook buffered a second over-cap record with no
            // token and the flush refused it, aborting the dump.
            let value_len = match &value {
                ValueRef::Bytes(v) => v.len(),
                // Upper bound: an i64 needs at most 20 bytes as text.
                ValueRef::Integer(_) => 20,
                ValueRef::Moved(raw) => raw.len(),
                ValueRef::Object(_) => unreachable!("objects are encoded above"),
            };
            let est = value_len.saturating_add(key.len()).saturating_add(64);
            if est > self.shared.hard_cap {
                // Gate before copying anything. Never wait here: on `Busy` the caller
                // waits with no sink lock held and retries.
                let slot = match self.shared.try_acquire_slot() {
                    Acquire::Got(slot) => slot,
                    Acquire::Busy => return SinkRecord::Busy,
                    Acquire::Failed => return SinkRecord::Failed,
                };
                match value {
                    ValueRef::Bytes(_) | ValueRef::Integer(_) => {
                        // One gated copy, admitted whole with the token. An
                        // overestimate that fits drops the slot and takes the normal
                        // capped path.
                        let encoded = encode_record(self.blob_format(), key, &value, expire);
                        if encoded.len() <= self.shared.hard_cap {
                            drop(slot);
                            self.record_encoded(db, key, expire, encoded, None);
                        } else {
                            self.record_encoded(db, key, expire, encoded, Some(slot));
                        }
                        return self.record_status();
                    }
                    ValueRef::Moved(_) => {
                        // Move the SDS without copying; the token is attached at enqueue.
                        if let StreamFormat::Rdb { counts } = &self.format {
                            let count = counts[db as usize];
                            self.record_rdb(db, key, value, expire, count, Some(slot));
                        } else {
                            self.record_plain(db, key, value, expire, Some(slot));
                        }
                        return self.record_status();
                    }
                    ValueRef::Object(_) => unreachable!("objects are encoded above"),
                }
            }
            if let StreamFormat::Rdb { counts } = &self.format {
                let count = counts[db as usize];
                self.record_rdb(db, key, value, expire, count, None);
                return self.record_status();
            }
            self.record_plain(db, key, value, expire, None);
            self.record_status()
        }
    }
    fn hard_blocked(&self) -> bool {
        self.shared.hard_blocked()
    }
    /// H2: the public safe trait wait must never pump. A downstream crate can
    /// call this with a live keyspace write handle (I14 is not provable here),
    /// so it loops only non-pumping parks. The executor path pumps in the
    /// keyspace `wait_sink_pumping` (the `&mut Db` witness) between parks.
    fn park_not_hard_blocked(&self) -> bool {
        self.shared.park_not_hard_blocked()
    }
    fn wait_not_hard_blocked(&self) -> bool {
        loop {
            if self.failed() || self.aborted() {
                return false;
            }
            if !self.hard_blocked() {
                return true;
            }
            if !self.park_not_hard_blocked() {
                return false;
            }
        }
    }
    fn abort_sink(&self) {
        self.shared.abort_sink();
    }
    fn aborted(&self) -> bool {
        self.shared.is_aborted()
    }
    fn hard_cap(&self) -> usize {
        self.shared.hard_cap
    }
    fn try_acquire_slot(&self) -> Acquire {
        self.shared.try_acquire_slot()
    }
    fn hard_wait_handle(&self) -> Option<HardWaitHandle> {
        Some(self.hard_wait_handle())
    }
    fn backpressured(&self) -> bool {
        // An over-cap record in flight also holds the executor back: the next big record
        // must not even be encoded (a second 600 MB buffer) until the writer releases the
        // slot. The reader path (`reader_backpressured`) deliberately omits this: it never
        // produces over-cap whole records, only streamed views.
        self.shared.over_cap.load(Ordering::Acquire) != 0
            || self.shared.bytes.load(Ordering::Relaxed)
                + self.shared.view_est.load(Ordering::Relaxed)
                + encodings::quicklist::orphan_bytes()
                + self.pending.len()
                + self.clone_unwritten()
                >= self.limit
    }
    fn reader_backpressured(&self) -> bool {
        // As `backpressured` without the orphan bytes: the reader is the only thread that
        // can hand queued views to the writer, and writing them is what frees the orphans,
        // so orphan-driven pressure must not pin it (see `reader_backpressured`).
        self.shared.bytes.load(Ordering::Relaxed)
            + self.shared.view_est.load(Ordering::Relaxed)
            + self.pending.len()
            + self.clone_unwritten()
            >= self.limit
    }
    fn failed(&self) -> bool {
        self.shared.is_failed()
    }
    fn finish(&mut self, success: bool) {
        if self.completed {
            return;
        }
        if success {
            self.flush_pending();
        }
        self.shared.complete(success);
        self.completed = true;
    }
}
impl Drop for StreamSink {
    fn drop(&mut self) {
        self.finish(false);
    }
}

pub struct StreamHandle {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<io::Result<()>>>,
}
impl StreamHandle {
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_some_and(JoinHandle::is_finished)
    }
    /// Buffered chunk bytes plus the back-pressure estimates of queued streamed views, so a
    /// streamed record is visible in the same metric a buffered one would be.
    pub fn queued_bytes(&self) -> usize {
        self.shared.bytes.load(Ordering::Relaxed) + self.shared.view_est.load(Ordering::Relaxed)
    }
    pub fn peak_bytes(&self) -> usize {
        self.shared.peak.load(Ordering::Relaxed)
    }
    /// High-water mark of buffered chunk bytes alone (real memory, without view estimates):
    /// for a streamed record this stays far below the cap, which is the streaming proof.
    pub fn peak_memory_bytes(&self) -> usize {
        self.shared.peak_memory.load(Ordering::Relaxed)
    }
    /// Bytes the writer has put into the output file so far (prefix, records and trailer).
    pub fn written_bytes(&self) -> usize {
        self.shared.written.load(Ordering::Relaxed)
    }
    pub fn recorded_keys(&self) -> usize {
        self.shared.records.load(Ordering::Relaxed)
    }
    /// Cheap flag the executor polls during traversal; true once the writer has recorded any
    /// write error or panicked.
    pub fn failed(&self) -> bool {
        self.shared.is_failed()
    }
    pub fn wait(self) -> io::Result<()> {
        self.wait_counted().0
    }
    /// Join the writer and return its outcome with the bytes it wrote. Reading the counter
    /// after the join makes the final value (including the trailer) visible.
    pub fn wait_counted(mut self) -> (io::Result<()>, usize) {
        let outcome = self.join_writer();
        (outcome, self.shared.written.load(Ordering::Relaxed))
    }
    fn join_writer(&mut self) -> io::Result<()> {
        let thread = self.thread.take().expect("writer thread");
        let mut outcome = thread
            .join()
            .map_err(|_| io::Error::other("snapshot writer panicked"))?;
        // If the writer exited on an error with chunks still queued, discharge them now so
        // the SnapshotBuffer account returns to baseline.
        if self.shared.is_failed() {
            self.shared.drain_remaining();
        }
        if let Some(error) = self.shared.take_error() {
            outcome = Err(io::Error::other(error));
        }
        outcome
    }
    /// Test-only: pause/resume the writer before it consumes queued chunks, so a test can
    /// deterministically build a non-empty queue.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_hold_writer(&self, hold: bool) {
        self.shared.lock_queue().hold = hold;
        self.shared.wake.notify_all();
    }
    /// Test-only: hold the writer after the first piece of the next streamed record (until
    /// released, failed or aborted).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_hold_in_view(&self, hold: bool) {
        self.shared.hold_in_view.store(hold, Ordering::Release);
    }
    /// Test-only: how often any thread has parked on the over-cap gate.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_gate_parks(&self) -> usize {
        self.shared.gate_parks.load(Ordering::Acquire)
    }
    /// Test-only (2a-ii): clone records the writer has started.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_clone_writes(&self) -> usize {
        self.shared.clone_writes.load(Ordering::Acquire)
    }
    /// Test-only (2a-ii): empty `pop_wait` returns in `write_clone` (the writer
    /// parked on an unsealed, empty clone inbox).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_clone_parks(&self) -> usize {
        self.shared.clone_parks.load(Ordering::Acquire)
    }
    /// Test-only: back-pressure estimate of the streamed records not yet written.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_view_estimate(&self) -> usize {
        self.shared.view_est.load(Ordering::Relaxed)
    }
    /// Test-only: the head inbox the writer expects (`set_clone_head` forwarding).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_clone_head(&self) -> usize {
        self.shared.head_inbox.load(Ordering::Relaxed)
    }
    /// High-water mark of encoded-but-unwritten over-cap bytes: at most one record's worth
    /// is ever in flight (the hard gate before encoding guarantees it). Replaces the
    /// tautological 0/1 `over_cap_peak`.
    pub fn over_cap_bytes_peak(&self) -> usize {
        self.shared.over_cap_bytes_peak.load(Ordering::Relaxed)
    }
    /// True while an over-cap record is queued or held by the writer.
    pub fn hard_blocked(&self) -> bool {
        self.shared.hard_blocked()
    }
    /// Test-only: arm/release the failed-writer hold (3-iv fix3 L1). While
    /// armed, the writer stays alive after an error until released.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn test_hold_after_failure(&self, hold: bool) {
        self.shared.set_hold_after_failure(hold);
    }
    /// Test-only: how many failed writer threads have entered the hold.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn test_failure_holds(&self) -> usize {
        self.shared.failure_holds()
    }
    /// Test-only (L4): chunks the writer popped after the sink was aborted.
    #[cfg(any(test, feature = "test-hooks"))]
    #[allow(dead_code)] // Read only by the server L4 test.
    #[doc(hidden)]
    pub fn test_chunks_after_abort(&self) -> usize {
        self.shared.chunks_after_abort()
    }
    /// Test-only: inject a writer failure while chunks are queued (a failing-I/O hook).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn test_fail_writer(&self) {
        {
            let mut queue = self.shared.lock_queue();
            queue.hold = false;
        }
        self.shared.fail("injected writer failure");
        self.shared.wake.notify_all();
    }
}
impl Drop for StreamHandle {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            if thread.is_finished() {
                let _ = thread.join();
            } else {
                // Do not block: the sink owner will finish/abort, which wakes the writer.
                // If the writer never resumes it is detached rather than deadlocking Drop.
                drop(thread);
            }
        }
        if self.shared.is_failed() {
            self.shared.drain_remaining();
        }
    }
}

/// Accounting slot for the writer thread, so its frees of queued chunks do not land in the
/// executor's slot 0.
const WRITER_SLOT: usize = 1;

/// Valkey writes `temp-<pid>.rdb` then renames it over the destination (rdb.c:1634-1654).
/// Here the temporary sibling is `<path>.tmp-<pid>-<counter>`. The counter makes it unique
/// per snapshot in this process, so a writer that is still finishing (e.g. after its handle
/// was dropped and detached) cannot share a temp file with the next snapshot on the same
/// path and corrupt it.
static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Temp files of writers that are alive in this process. The start-up sweep must not delete
/// a live writer's temp (two writers on one path stay isolated; the server enforces at most
/// one live snapshot per path, which is P0-6's job).
static LIVE_TEMPS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

// Test-only count of filesystem syscalls issued on the calling thread: `sweep_impl`
// (`readdir` + `unlink`) and `create_temp_exclusive` (`open`, plus `unlink` on the
// `AlreadyExists` retry) bump it. `writer_format` must leave the caller's (event-loop)
// count at zero: reclaim and create run in the writer thread, which owns its own
// thread-local count.
#[cfg(feature = "test-hooks")]
thread_local! {
    static SYNC_FS_OPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_reset_sync_fs_ops() {
    SYNC_FS_OPS.with(|c| c.set(0));
}
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_sync_fs_ops() -> usize {
    SYNC_FS_OPS.with(|c| c.get())
}
#[cfg(feature = "test-hooks")]
fn count_sync_fs_op() {
    SYNC_FS_OPS.with(|c| c.set(c.get().saturating_add(1)));
}
#[cfg(not(feature = "test-hooks"))]
#[inline]
fn count_sync_fs_op() {}

fn temp_path_for(path: &Path) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".tmp-{}-{}", std::process::id(), n));
    PathBuf::from(name)
}

/// The temp path the next [`writer`] call on `path` will use, without consuming the counter.
/// Test-only, so a test can plant a stale file exactly where the writer will look.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_next_temp_path(path: impl AsRef<Path>) -> PathBuf {
    let n = TEMP_COUNTER.load(Ordering::Relaxed);
    let mut name = path.as_ref().as_os_str().to_os_string();
    name.push(format!(".tmp-{}-{}", std::process::id(), n));
    PathBuf::from(name)
}

fn sweep_impl(path: &Path, own_pid_only: bool, live: &[PathBuf]) {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let Some(stem) = path.file_name() else {
        return;
    };
    let stem = stem.to_string_lossy().into_owned();
    let own_prefix = format!("{stem}.tmp-{}-", std::process::id());
    count_sync_fs_op();
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            let candidate = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            // Only our own temp naming scheme (`<stem>.tmp-<digits>-<digits>`): a bare
            // `.tmp-*` prefix would eat unrelated user files such as `dump.rdb.tmp-keep`.
            if !is_temp_name(&stem, &name) {
                continue;
            }
            // In `writer()` we only reclaim temps carrying our own pid, so a second process
            // on the same directory never loses its live temp.
            if own_pid_only && !name.starts_with(&own_prefix) {
                continue;
            }
            // A crash (or a restarted container reusing pid 1) leaves `<path>.tmp-*` files
            // that no live writer owns, so they are safe to remove.
            if !live.contains(&candidate) {
                let _ = remove_file(&candidate);
            }
        }
    }
}

/// True if `name` is `<stem>.tmp-<digits>-<digits>` (our temp-file naming scheme).
fn is_temp_name(stem: &str, name: &str) -> bool {
    let Some(rest) = name
        .strip_prefix(stem)
        .and_then(|r| r.strip_prefix(".tmp-"))
    else {
        return false;
    };
    let mut parts = rest.split('-');
    let (Some(pid), Some(counter), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    !pid.is_empty()
        && !counter.is_empty()
        && pid.bytes().all(|b| b.is_ascii_digit())
        && counter.bytes().all(|b| b.is_ascii_digit())
}

/// Create the temp file exclusively; on `AlreadyExists` (a stale file with the same
/// pid+counter, e.g. a constant container pid), remove it and retry once, like Valkey
/// truncating `temp-<pid>.rdb`.
fn create_temp_exclusive(temp: &Path) -> io::Result<File> {
    count_sync_fs_op();
    match File::options().write(true).create_new(true).open(temp) {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            count_sync_fs_op();
            remove_file(temp)?;
            count_sync_fs_op();
            File::options().write(true).create_new(true).open(temp)
        }
        Err(e) => Err(e),
    }
}

/// Test-only: exercise the exclusive create + AlreadyExists retry directly, bypassing the
/// writer's own-pid sweep (which would otherwise remove the planted file first).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_create_temp_exclusive(path: impl AsRef<Path>) -> io::Result<()> {
    let temp = path.as_ref().to_path_buf();
    let file = create_temp_exclusive(&temp)?;
    drop(file);
    Ok(())
}

/// Remove stale `<path>.tmp-<digits>-<digits>` siblings left behind by a crashed writer.
/// The server layer calls this at start-up; temps owned by a live writer in this process are
/// left alone.
pub fn sweep_stale_temp_files(path: impl AsRef<Path>) -> io::Result<()> {
    let live = LIVE_TEMPS.lock().unwrap_or_else(|e| e.into_inner()).clone();
    sweep_impl(path.as_ref(), false, &live);
    Ok(())
}

pub fn writer(
    path: impl AsRef<Path>,
    limit: usize,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    writer_with_cap(path, limit, 512 * 1024 * 1024)
}

pub fn writer_with_cap(
    path: impl AsRef<Path>,
    limit: usize,
    hard_cap: usize,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    let (sink, handle) = writer_format(path, limit, hard_cap, StreamFormat::Kss, None)?;
    Ok((sink, handle))
}

/// One RDB writer for all nonempty databases, with the writer optionally pinned to a CPU.
pub fn writer_rdb(
    path: impl AsRef<Path>,
    limit: usize,
    counts: [(usize, usize); 16],
    writer_cpu: Option<usize>,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    writer_rdb_with_cap(path, limit, 512 * 1024 * 1024, counts, writer_cpu)
}

/// [`writer_rdb`] with an explicit hard buffer cap (tests use a tiny one to exercise the
/// over-cap path on the production RDB admission route).
pub fn writer_rdb_with_cap(
    path: impl AsRef<Path>,
    limit: usize,
    hard_cap: usize,
    counts: [(usize, usize); 16],
    writer_cpu: Option<usize>,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    let (sink, handle) = writer_format(
        path,
        limit,
        hard_cap,
        StreamFormat::Rdb {
            counts: Arc::new(counts),
        },
        writer_cpu,
    )?;
    Ok((sink, handle))
}

/// RDB writer used by the traversal thread. The returned sink is transferable to that
/// thread. The writer thread (named `snapshot-writer`) is pinned to `writer_cpu` when
/// given; without that it would inherit the executor's affinity and share its core.
#[cfg(feature = "snapshot-thread")]
pub fn writer_rdb_thread(
    path: impl AsRef<Path>,
    limit: usize,
    counts: [(usize, usize); 16],
    writer_cpu: Option<usize>,
) -> io::Result<(Box<dyn SnapshotSink + Send>, StreamHandle)> {
    writer_rdb_thread_capped(path, limit, 512 * 1024 * 1024, counts, writer_cpu)
}

/// [`writer_rdb_thread`] with an explicit hard buffer cap (the default is 512 MiB). The cap
/// bounds the bytes of buffered chunks that accumulate; a streamed record (a spine view)
/// holds none, so a record of any size passes.
#[cfg(feature = "snapshot-thread")]
pub fn writer_rdb_thread_capped(
    path: impl AsRef<Path>,
    limit: usize,
    hard_cap: usize,
    counts: [(usize, usize); 16],
    writer_cpu: Option<usize>,
) -> io::Result<(Box<dyn SnapshotSink + Send>, StreamHandle)> {
    let (sink, handle) = writer_format(
        path,
        limit,
        hard_cap,
        StreamFormat::Rdb {
            counts: Arc::new(counts),
        },
        writer_cpu,
    )?;
    Ok((sink, handle))
}

/// KSS writer used by the traversal thread, with an explicit hard buffer cap. The KSS
/// record needs its length up front, so an over-cap list is encoded into a buffer (via
/// the over-cap slot) rather than streamed.
#[cfg(feature = "snapshot-thread")]
pub fn writer_kss_thread_capped(
    path: impl AsRef<Path>,
    limit: usize,
    hard_cap: usize,
    writer_cpu: Option<usize>,
) -> io::Result<(Box<dyn SnapshotSink + Send>, StreamHandle)> {
    let (sink, handle) = writer_format(path, limit, hard_cap, StreamFormat::Kss, writer_cpu)?;
    Ok((sink, handle))
}

fn writer_format(
    path: impl AsRef<Path>,
    limit: usize,
    hard_cap: usize,
    format: StreamFormat,
    writer_cpu: Option<usize>,
) -> io::Result<(Box<StreamSink>, StreamHandle)> {
    // No filesystem calls on the caller's thread (the event loop for BGSAVE): the stale-temp
    // reclaim and the exclusive temp create run in the writer thread before its first write,
    // like Valkey's forked child creating `temp-<pid>.rdb` (`rdb.c:rdbSaveBackground`).
    // A temp-create failure is therefore reported asynchronously through the shared failure
    // flag (the BGSAVE reply stays "Background saving started"), while `SAVE` still fails
    // synchronously when it joins the writer. Only thread spawn (no fs) stays synchronous.
    let final_path = path.as_ref().to_path_buf();
    let shared = Arc::new(Shared {
        queue: Mutex::new(Queue {
            chunks: VecDeque::new(),
            done: None,
            hold: false,
        }),
        wake: Condvar::new(),
        bytes: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        peak_memory: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
        written: AtomicUsize::new(0),
        error: Mutex::new(None),
        failed: std::sync::atomic::AtomicBool::new(false),
        aborted: std::sync::atomic::AtomicBool::new(false),
        #[cfg(feature = "test-hooks")]
        hold_in_view: std::sync::atomic::AtomicBool::new(false),
        #[cfg(feature = "test-hooks")]
        gate_parks: AtomicUsize::new(0),
        #[cfg(feature = "test-hooks")]
        gate_wakes: AtomicUsize::new(0),
        #[cfg(feature = "test-hooks")]
        clone_writes: AtomicUsize::new(0),
        #[cfg(feature = "test-hooks")]
        clone_parks: AtomicUsize::new(0),
        #[cfg(any(test, feature = "test-hooks"))]
        hold_after_failure: AtomicBool::new(false),
        #[cfg(any(test, feature = "test-hooks"))]
        failure_holds: AtomicUsize::new(0),
        #[cfg(any(test, feature = "test-hooks"))]
        discarded_items: AtomicUsize::new(0),
        #[cfg(any(test, feature = "test-hooks"))]
        chunks_after_abort: AtomicUsize::new(0),
        #[cfg(any(test, feature = "test-hooks"))]
        head_inbox: AtomicUsize::new(0),
        #[cfg(any(test, feature = "test-hooks"))]
        clone_inboxes: Mutex::new(std::collections::HashMap::new()),
        hard_cap,
        capped: AtomicUsize::new(0),
        over_cap: AtomicUsize::new(0),
        over_cap_bytes: AtomicUsize::new(0),
        over_cap_bytes_peak: AtomicUsize::new(0),
        view_est: AtomicUsize::new(0),
    });
    let writer_shared = shared.clone();
    let writer_format = format.clone();
    let thread = std::thread::Builder::new()
        .name("snapshot-writer".into())
        .spawn(move || {
            alloc_acct::set_thread_slot(WRITER_SLOT);
            #[cfg(any(test, feature = "test-hooks"))]
            crate::lazyfree::mark_writer_thread();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // Reclaim stale temps and create this writer's temp under the live-set
                // lock, before the first write. The lock is the same `LIVE_TEMPS` mutex
                // the start-up sweep and every other writer thread take, so moving the
                // critical section off the caller's thread keeps the invariant: a
                // concurrent writer can never be swept between its create and its
                // registration, because sweep and create are still mutually exclusive
                // with every other sweep/create. A full sweep over every pid stays the
                // explicit start-up call (`sweep_stale_temp_files`).
                let (temp, file) = {
                    let mut live = LIVE_TEMPS.lock().unwrap_or_else(|e| e.into_inner());
                    sweep_impl(&final_path, true, &live);
                    let temp = temp_path_for(&final_path);
                    let file = match create_temp_exclusive(&temp) {
                        Ok(file) => file,
                        // Nothing was registered in the live set, so nothing to
                        // deregister; report asynchronously through the shared flag.
                        Err(error) => return Err(error),
                    };
                    live.push(temp.clone());
                    (temp, file)
                };
                // From here the temp is live-registered. The guard deregisters it on
                // every exit (normal, error or panic during unwind), so a panicking
                // writer never leaks a live entry and the start-up sweep may reclaim
                // the temp afterwards. The file removal is a backstop: `write_loop`
                // removes a created temp on its own error paths, and on success the
                // temp was renamed away so the removal fails silently. Never touches
                // an existing complete dump at `final_path`.
                struct LiveGuard {
                    temp: Option<PathBuf>,
                }
                impl Drop for LiveGuard {
                    fn drop(&mut self) {
                        if let Some(temp) = self.temp.take() {
                            let _ = remove_file(&temp);
                            LIVE_TEMPS
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .retain(|p| p != &temp);
                        }
                    }
                }
                let guard = LiveGuard {
                    temp: Some(temp.clone()),
                };
                if let Some(cpu) = writer_cpu {
                    pin_writer(cpu)?;
                }
                let result = write_loop(file, &temp, &final_path, &writer_shared, writer_format);
                drop(guard);
                result
            }))
            .unwrap_or_else(|_| {
                writer_shared.fail("snapshot writer panicked");
                Err(io::Error::other("snapshot writer panicked"))
            });
            if let Err(error) = &result {
                writer_shared.fail(error.to_string());
            }
            result
        })?;
    Ok((
        Box::new(StreamSink {
            shared: shared.clone(),
            pending: Vec::new(),
            pending_records: 0,
            db: None,
            limit,
            completed: false,
            format,
            clone_probe: None,
        }),
        StreamHandle {
            shared,
            thread: Some(thread),
        },
    ))
}

#[cfg(target_os = "linux")]
pub(crate) fn pin_writer(cpu: usize) -> io::Result<()> {
    // SAFETY: cpu_set_t is a plain bit mask; all-zero bytes represent an empty set.
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "snapshot writer CPU out of range",
        ));
    }
    // SAFETY: cpu is checked against CPU_SETSIZE and cpuset is a live, writable mask.
    unsafe {
        libc::CPU_SET(cpu, &mut cpuset);
    }
    // SAFETY: pthread_self identifies this live writer thread; cpuset remains valid for
    // the duration of the call, and the exact size of its C representation is passed.
    let rc = unsafe {
        libc::pthread_setaffinity_np(
            libc::pthread_self(),
            std::mem::size_of_val(&cpuset),
            &cpuset,
        )
    };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
    }
    Ok(())
}

#[cfg(target_os = "windows")]
pub(crate) fn pin_writer(cpu: usize) -> io::Result<()> {
    use windows_sys::Win32::System::Threading::{GetCurrentThread, SetThreadAffinityMask};
    if cpu >= usize::BITS as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "snapshot CPU outside the current Windows processor group",
        ));
    }
    let mask = 1usize << cpu;
    // SAFETY: GetCurrentThread returns a pseudo handle for this calling thread;
    // SetThreadAffinityMask consumes that handle and a single-bit mask synchronously.
    // An unavailable CPU or a process-mask conflict is reported by a zero return.
    if unsafe { SetThreadAffinityMask(GetCurrentThread(), mask) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
pub(crate) fn pin_writer(_cpu: usize) -> io::Result<()> {
    Ok(())
}

/// Microseconds the snapshot writer sleeps after each chunk it writes (the `rdb-key-save-delay`
/// config, which Valkey's child honours per key): a slow-disk stand-in for tests and the
/// big-list latency harness. 0 (the default) costs one relaxed load per chunk.
pub static WRITER_CHUNK_DELAY_US: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// G9 only (ADR-0010 (c) step 4e-2i): the writer-thread byte-rate throttle. The
/// writer reads this on every paced write and paces its file writes to at most
/// this many RDB bytes per second; 0 (the default) is unthrottled. Set by
/// `CONFIG SET snapshot-test-writer-bytes-per-sec` through the server's
/// `gate-g9-throttle` feature, which forwards to this crate's feature, so the
/// throttle code is not compiled in a production build at all.
#[cfg(feature = "gate-g9-throttle")]
pub static WRITER_TEST_BYTES_PER_SEC: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Paces RDB file writes on the writer thread to the live
/// [`WRITER_TEST_BYTES_PER_SEC`] rate.
///
/// It lives in `Out`, whose `put` is reached only from the writer thread (every
/// queued chunk, every streamed record piece and every clone item), so the
/// sleep can never land in the executor's pump. The rate is re-read on every
/// call (relaxed): a `CONFIG SET` mid-save takes effect on the next paced write,
/// and a change resets the baseline (`start = now`, `bytes = 0`) so the new rate
/// is measured from the change, not from the save start. With `rate == 0`
/// `pace` returns before touching the clock. The prefix and the trailer are
/// written with direct `write_all` calls and are not paced.
#[cfg(feature = "gate-g9-throttle")]
struct WriterThrottle {
    rate: u64,
    start: std::time::Instant,
    bytes: u64,
}

#[cfg(feature = "gate-g9-throttle")]
impl WriterThrottle {
    fn new(rate: u64) -> WriterThrottle {
        WriterThrottle {
            rate,
            start: std::time::Instant::now(),
            bytes: 0,
        }
    }

    /// Account `n` written bytes and sleep until the average rate permits them.
    fn pace(&mut self, n: usize) {
        // Read the live rate so the v8.2 L3 protocol can unthrottle mid-save
        // (`CONFIG SET ... 0`) and let the drain be the engine's. A change
        // restarts the baseline at the change, so the new rate is an average
        // from here; this is a feature-only relaxed load, not production code.
        let rate = WRITER_TEST_BYTES_PER_SEC.load(Ordering::Relaxed);
        if rate != self.rate {
            self.rate = rate;
            self.start = std::time::Instant::now();
            self.bytes = 0;
        }
        if self.rate == 0 {
            return;
        }
        self.bytes = self.bytes.saturating_add(n as u64);
        // target = bytes / rate seconds, computed in ns with u128 so a long
        // save cannot overflow. `rate_high` is therefore an average cap from
        // the last rate change, not an instantaneous rate: after a period of
        // starvation the writer may burst.
        let target_ns = (u128::from(self.bytes) * 1_000_000_000u128) / u128::from(self.rate);
        let target = std::time::Duration::from_nanos(target_ns.min(u128::from(u64::MAX)) as u64);
        if let Some(behind) = target.checked_sub(self.start.elapsed())
            && !behind.is_zero()
        {
            std::thread::sleep(behind);
        }
    }
}

/// Test-only park between the writer's final abort check and the rename (the
/// W′ window): set before a save starts, the writer records that it reached
/// the park and waits until the flag clears. A test can then deliver a kill
/// inside the window and prove the pre-rename re-check refuses the rename.
#[cfg(feature = "test-hooks")]
static HOLD_BEFORE_RENAME: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(feature = "test-hooks")]
static PARKED_BEFORE_RENAME: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Arm or release the test-only pre-rename park (see [`HOLD_BEFORE_RENAME`]).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_hold_before_rename(hold: bool) {
    HOLD_BEFORE_RENAME.store(hold, Ordering::SeqCst);
}

/// Whether a writer has reached the test-only pre-rename park.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_parked_before_rename() -> bool {
    PARKED_BEFORE_RENAME.load(Ordering::SeqCst)
}

/// Clear the test-only pre-rename park marker before a new save.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn test_reset_parked_before_rename() {
    PARKED_BEFORE_RENAME.store(false, Ordering::SeqCst);
}

/// `rdb-key-save-delay` sleep in slices of at most 10 ms, stopping as soon as
/// the writer is aborted or has failed. Valkey's Tcl tests set this to 10 s per
/// chunk; an unbounded sleep would hold a SIGTERM (and its writer join) for
/// that long, and a second SIGINT could not break it.
fn sleep_abortable(shared: &Shared, delay_us: u64) {
    const SLICE_US: u64 = 10_000;
    let mut remaining = delay_us;
    while remaining > 0 {
        if shared.is_aborted() || shared.is_failed() {
            return;
        }
        let slice = remaining.min(SLICE_US);
        std::thread::sleep(std::time::Duration::from_micros(slice));
        remaining -= slice;
    }
}

fn write_loop(
    file: File,
    temp: &Path,
    final_path: &Path,
    shared: &Shared,
    format: StreamFormat,
) -> io::Result<()> {
    let result = write_loop_inner(file, temp, final_path, shared, format);
    if let Err(e) = &result {
        shared.fail(e.to_string());
        // The writer has stopped with an error; free every chunk it never popped so the
        // SnapshotBuffer account returns to baseline (exactly once; the drain empties the
        // queue under the lock).
        shared.drain_remaining();
        // 3-iv fix3 L1: a test can keep this failed writer alive so a tick
        // must abort on `failed` alone. Production never sets the hold.
        #[cfg(any(test, feature = "test-hooks"))]
        shared.hold_after_failure_for_test();
    }
    result
}

// port of valkey-9.1.2 rdb.c:rdbSaveRio (RDB framing and checksum path)
fn write_loop_inner(
    file: File,
    temp: &Path,
    final_path: &Path,
    shared: &Shared,
    format: StreamFormat,
) -> io::Result<()> {
    let output = BufWriter::new(file);
    let prefix = match format {
        StreamFormat::Kss => MAGIC.to_vec(),
        StreamFormat::Rdb { .. } => {
            let mut prefix = RDB_MAGIC.to_vec();
            rdb_aux(&mut prefix, b"redis-bits", b"64");
            rdb_aux(
                &mut prefix,
                b"ctime",
                (std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs())
                .to_string()
                .as_bytes(),
            );
            rdb_aux(&mut prefix, b"used-mem", b"0");
            rdb_aux(&mut prefix, b"aof-base", b"0");
            prefix
        }
    };
    let rdb = matches!(format, StreamFormat::Rdb { .. });
    let mut out = Out {
        crc: crc64(0, &prefix),
        written: prefix.len(),
        reclaimed: 0,
        rdb,
        output,
        // G9 only: seed the throttle with the current rate; `pace` re-reads it
        // on every write so a mid-save CONFIG SET takes effect.
        #[cfg(feature = "gate-g9-throttle")]
        throttle: WriterThrottle::new(WRITER_TEST_BYTES_PER_SEC.load(Ordering::Relaxed)),
    };
    out.output.write_all(&prefix)?;
    shared.written.store(prefix.len(), Ordering::Relaxed);
    loop {
        let (chunk, done) = {
            let mut queue = shared.lock_queue();
            loop {
                if shared.is_failed() {
                    return Err(io::Error::other("snapshot writer failed"));
                }
                // L4: a killed/aborted writer must not keep draining the queue (with
                // `rdb-key-save-delay` and fdatasync per chunk). `write_loop`'s error
                // path drains the rest, so nothing leaks; the dump is never published.
                if shared.is_aborted() {
                    return Err(io::Error::other("snapshot aborted"));
                }
                if !queue.hold && (!queue.chunks.is_empty() || queue.done.is_some()) {
                    break;
                }
                let timed = shared
                    .wake
                    .wait_timeout(queue, std::time::Duration::from_millis(10))
                    .unwrap_or_else(|e| e.into_inner());
                queue = timed.0;
            }
            (queue.chunks.pop_front(), queue.done)
        };
        if let Some(chunk) = chunk {
            #[cfg(any(test, feature = "test-hooks"))]
            if shared.is_aborted() {
                // L4 test counter: this chunk was popped after the abort landed, so a
                // writer without the pop-loop bail keeps counting (many chunks).
                shared.note_chunk_after_abort();
            }
            let len = chunk.bytes();
            let (result, token) = match chunk {
                Chunk::Bytes { data, slot } => (out.put(shared, &data), slot),
                Chunk::Moved {
                    header,
                    value,
                    slot,
                } => (
                    out.put(shared, &header)
                        .and_then(|()| out.put(shared, value.bytes())),
                    slot,
                ),
                Chunk::View { record, est } => {
                    let result = write_streamed(&mut out, shared, record.as_ref(), est);
                    // The writer drops the view here: its slot closes and its orphans are
                    // freed on this thread, whether the write succeeded or not.
                    drop(record);
                    (result, None)
                }
                Chunk::Clone {
                    db,
                    key,
                    expire,
                    inbox,
                } => {
                    let result = write_clone(&mut out, shared, db, &key, expire, &inbox);
                    (result, None)
                }
            };
            shared.release(len);
            // Drop the over-cap token after the byte accounting, while holding the queue
            // mutex for the notify (see `OverCapSlot::drop`): waiters then see both the
            // freed slot and the lowered byte count.
            drop(token);
            // Stop immediately on a write error; the executor sees `failed()` and aborts,
            // freeing anything still queued. Remove the temp file on this path too (the
            // outer writer does as well, as a backstop) so no error path leaves a partial.
            if let Err(e) = result {
                drop(out);
                let _ = remove_file(temp);
                return Err(e);
            }
            let delay = WRITER_CHUNK_DELAY_US.load(Ordering::Relaxed);
            if delay > 0 {
                sleep_abortable(shared, delay);
            }
            if let Err(e) = out.reclaim_if_due() {
                drop(out);
                let _ = remove_file(temp);
                return Err(e);
            }
            continue;
        }
        if let Some(success) = done {
            // A failure can be recorded after `done = Some(true)` was set: the hard cap can
            // trip while `StreamSink::finish(true)` flushes its last pending bytes, or the
            // writer can fail earlier while chunks were still queued. An explicit abort
            // followed by `finish(true)` must not commit either (L-3). Never write the
            // trailer or rename over a good dump when failed.
            if !success || shared.is_failed() || shared.is_aborted() {
                drop(out);
                remove_file(temp)?;
                return Err(io::Error::other("snapshot aborted"));
            }
            // Test-only W′ park: a kill delivered here lands after the final abort
            // check but before the trailer/fsync/rename.
            #[cfg(feature = "test-hooks")]
            if HOLD_BEFORE_RENAME.load(Ordering::SeqCst) {
                PARKED_BEFORE_RENAME.store(true, Ordering::SeqCst);
                while HOLD_BEFORE_RENAME.load(Ordering::SeqCst) {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
            let eof: &[u8] = if out.rdb {
                &[0xff]
            } else {
                &0u64.to_le_bytes()
            };
            out.output.write_all(eof)?;
            out.output.write_all(&crc64(out.crc, eof).to_le_bytes())?;
            shared
                .written
                .store(out.written + eof.len() + 8, Ordering::Relaxed);
            out.output.flush()?;
            // fsync the temporary file before the atomic rename; a failure here keeps the
            // previous dump intact.
            out.output.get_ref().sync_all()?;
            // L1: a kill can land after the final check above (the W′ window). Re-check
            // immediately before the rename; on abort remove only this writer's own temp
            // file (never the published dump) and report the abort.
            if shared.is_aborted() {
                drop(out);
                let _ = remove_file(temp);
                return Err(io::Error::other("snapshot aborted"));
            }
            drop(out);
            platform::durable_replace(temp, final_path)?;
            return Ok(());
        }
    }
}

/// The writer's output: the buffered file, the running CRC and the byte counters.
struct Out {
    output: BufWriter<File>,
    crc: u64,
    written: usize,
    reclaimed: usize,
    rdb: bool,
    /// G9 only: paces the file writes to a byte rate, on this writer thread.
    #[cfg(feature = "gate-g9-throttle")]
    throttle: WriterThrottle,
}
impl Out {
    /// Writes `bytes`, then updates the CRC and the shared byte count.
    fn put(&mut self, shared: &Shared, bytes: &[u8]) -> io::Result<()> {
        self.output.write_all(bytes)?;
        self.crc = crc64(self.crc, bytes);
        self.written += bytes.len();
        shared.written.store(self.written, Ordering::Relaxed);
        // G9 only: this is the writer thread, never the executor's pump.
        #[cfg(feature = "gate-g9-throttle")]
        self.throttle.pace(bytes.len());
        Ok(())
    }
    /// RDB output only: every 4 MiB written, flush, fdatasync and drop the written pages from
    /// the page cache, so a long dump does not fill memory with it.
    fn reclaim_if_due(&mut self) -> io::Result<()> {
        if !self.rdb || self.written - self.reclaimed < 4 * 1024 * 1024 {
            return Ok(());
        }
        self.output.flush()?;
        self.output.get_ref().sync_data()?;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: BufWriter still owns the open file descriptor. The advised
            // range is nonnegative and was fully written and fdatasync'd above.
            let _ = unsafe {
                libc::posix_fadvise(
                    self.output.get_ref().as_raw_fd(),
                    self.reclaimed as i64,
                    (self.written - self.reclaimed) as i64,
                    libc::POSIX_FADV_DONTNEED,
                )
            };
        }
        self.reclaimed = self.written;
        Ok(())
    }
}

/// Writes one RDB record whose body the record produces piece by piece: the framing (optional
/// expire, type byte, key) from the record's captured fields, then its body, each piece going
/// straight into the buffered file and the CRC. Stops between two pieces when the snapshot has
/// failed or been aborted. Gives the record's back-pressure charge back as it goes.
// port of valkey-9.1.2 rdb.c:rdbSaveKeyValuePair
fn write_streamed(
    out: &mut Out,
    shared: &Shared,
    record: &dyn StreamedRecord,
    est: usize,
) -> io::Result<()> {
    // Releases the remainder of the back-pressure charge when this returns or panics, so a
    // head-write failure or a `write_body` panic cannot leave `view_est` stuck high.
    struct EstGuard<'a> {
        shared: &'a Shared,
        est: usize,
        given: &'a std::cell::Cell<usize>,
    }
    impl Drop for EstGuard<'_> {
        fn drop(&mut self) {
            let given = self.given.get();
            if given < self.est {
                self.shared
                    .view_est
                    .fetch_sub(self.est - given, Ordering::Relaxed);
            }
        }
    }
    let given = std::cell::Cell::new(0usize);
    let _est_guard = EstGuard {
        shared,
        est,
        given: &given,
    };
    // Check before writing anything: an aborted view must not leave even its head behind.
    if shared.is_failed() || shared.aborted.load(Ordering::Acquire) {
        return Err(io::Error::other("snapshot aborted"));
    }
    let key = record.key();
    let mut head = Vec::with_capacity(key.len() + 20);
    if let Some(ms) = record.expire() {
        head.push(0xfc);
        head.extend_from_slice(&ms.to_le_bytes());
    }
    head.push(record.type_byte());
    rdb_length(&mut head, key.len());
    head.extend_from_slice(key);
    out.put(shared, &head)?;
    let mut pieces = 0usize;
    record.write_body(&mut |piece| {
        #[cfg(feature = "test-hooks")]
        while pieces > 0
            && shared.hold_in_view.load(Ordering::Acquire)
            && !shared.is_failed()
            && !shared.aborted.load(Ordering::Acquire)
        {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        pieces += 1;
        if shared.is_failed() || shared.aborted.load(Ordering::Acquire) {
            return Err(io::Error::other("snapshot aborted"));
        }
        out.put(shared, piece)?;
        let give = piece.len().min(est - given.get());
        given.set(given.get() + give);
        shared.view_est.fetch_sub(give, Ordering::Relaxed);
        out.reclaim_if_due()
    })
}

/// Each `pop_wait` in `write_clone` waits at most this long (invariant #6).
const CLONE_POP_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(10);

/// Strings above this are written raw (no LZF scratch); §2.6 / G10.
const CLONE_RAW_STRING_MIN: usize = 1024 * 1024;

/// Test-only M2 fault injection: when `CLONE_DUP_INJECT` is set, the traversal
/// additionally records a whole-value record for an attached key. The exactly-
/// once assertion (a per-key record list, not `find_*`) must reject it.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn duplicate_value_injection() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("CLONE_DUP_INJECT").is_some())
}

// Test-only L10 fault injection: a per-thread extra count added to the
// *running total* check, so a test can force an item to overshoot the frozen
// head length and prove no item bytes are written before the check. Thread
// local, so a writer thread (default 0) is never affected.
#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static CLONE_ITEM_OVERFLOW: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-hooks"))]
#[allow(dead_code)] // Setter used only by the in-crate L10 test.
pub(crate) fn set_clone_item_overflow(n: usize) {
    CLONE_ITEM_OVERFLOW.with(|c| c.set(n));
}

#[cfg(any(test, feature = "test-hooks"))]
fn clone_item_overflow() -> usize {
    CLONE_ITEM_OVERFLOW.with(|c| c.get())
}

/// Test-only process-wide count lie (2a-iii): lets a server test fail the
/// writer after the traversal is done without touching the environment.
#[cfg(any(test, feature = "test-hooks"))]
static CLONE_ITEM_COUNT_LIE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Test-only: inflate every clone item's claimed count; the writer's count
/// check must reject it. Zero restores the normal claim.
#[cfg(any(test, feature = "test-hooks"))]
pub fn set_clone_item_count_lie(n: usize) {
    CLONE_ITEM_COUNT_LIE.store(n, std::sync::atomic::Ordering::Relaxed);
}

/// Test-only: make the next `StreamSink::record_clones` refuse its batch.
#[cfg(any(test, feature = "test-hooks"))]
static REFUSE_CLONES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Test-only: refuse clone batches (a clone-capable sink that says no). The
/// caller's attach guard aborts and the save must fail.
#[cfg(any(test, feature = "test-hooks"))]
pub fn set_clone_record_refusal(on: bool) {
    REFUSE_CLONES.store(on, std::sync::atomic::Ordering::Relaxed);
}

/// The item count the encoder *claims* for `item`. Under test hooks an env
/// `CLONE_ITEM_COUNT_LIE=<n>` (or `set_clone_item_count_lie`) inflates the
/// claim, so the writer's independent decoded-count check (M5) can be shown
/// to reject a lying item.
fn clone_item_claimed_count(item: &view::Item) -> usize {
    #[cfg(any(test, feature = "test-hooks"))]
    {
        static LIE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        let env_lie = *LIE.get_or_init(|| {
            std::env::var("CLONE_ITEM_COUNT_LIE")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0)
        });
        let lie = CLONE_ITEM_COUNT_LIE
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(env_lie);
        item.count() as usize + lie
    }
    #[cfg(not(any(test, feature = "test-hooks")))]
    {
        item.count() as usize
    }
}

/// The writer's output for a clone placeholder: `Out` in production, a byte
/// vector in the two-thread Miri tests. `discard` hands the items of an aborted
/// clone to their owner (bio in production, a collector in tests) so their
/// `Charge`s always discharge.
trait ItemSink {
    fn put(&mut self, shared: &Shared, bytes: &[u8]) -> io::Result<()>;
    fn discard(&mut self, items: Vec<view::Item>);
}

impl ItemSink for Out {
    fn put(&mut self, shared: &Shared, bytes: &[u8]) -> io::Result<()> {
        Out::put(self, shared, bytes)
    }
    fn discard(&mut self, items: Vec<view::Item>) {
        crate::lazyfree::submit_clone_items(items);
    }
}

/// B.7 writer-side head hook (test/test-hooks only). The run's oldest still-open
/// inbox is recorded by the executor (`record_clones` / `snapshot_pump`). A
/// writer that starts (or parks on) a *different still-open* inbox is out of
/// order; a clone the executor already sealed/aborted is legitimate (it left
/// the registry but its queued chunk survives). It cannot catch a wrong head
/// that was never recorded (0), nor a swap where every involved clone was
/// sealed before the writer reached it.
#[cfg(any(test, feature = "test-hooks"))]
fn debug_check_clone_head(shared: &Shared, inbox: &view::CloneInbox, parked: bool) {
    let expected = shared.head_inbox.load(Ordering::Relaxed);
    if expected == 0 {
        return;
    }
    let inn = inbox as *const view::CloneInbox as usize;
    if expected == inn || inbox.is_sealed() || inbox.is_aborted() {
        return;
    }
    let map = shared
        .clone_inboxes
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    // The map is weak, so an inbox that already dropped is stale too.
    let stale = map
        .get(&expected)
        .and_then(std::sync::Weak::upgrade)
        .is_none_or(|a| a.is_sealed() || a.is_aborted());
    drop(map);
    debug_assert!(
        stale,
        "clone writer {} on a non-head inbox (expected {expected:#x}, got {inn:#x})",
        if parked { "parked" } else { "starting" }
    );
}

/// Write one clone record (ADR §2.6): the frozen head, then every item drained
/// from `inbox`. Re-checks `shared.failed`, `shared.aborted` and
/// `inbox.is_aborted()` after every `pop_wait`, and on abort discards the queued
/// items (they are never written) instead of dropping only the `Arc`.
fn write_clone(
    out: &mut impl ItemSink,
    shared: &Shared,
    _db: u32,
    key: &[u8],
    expire: Option<i64>,
    inbox: &view::CloneInbox,
) -> io::Result<()> {
    #[cfg(feature = "test-hooks")]
    shared.clone_writes.fetch_add(1, Ordering::Relaxed);
    let head = inbox.head();
    // Like `write_streamed`, check before writing anything: an aborted or
    // failed clone must not leave even its head behind. Any item queued at
    // this point is discarded (never written), so its charge still discharges.
    if shared.is_failed() {
        discard_clone(out, shared, inbox, view::Pop::Empty);
        return Err(io::Error::other("snapshot writer failed"));
    }
    if shared.is_aborted() || inbox.is_aborted() {
        discard_clone(out, shared, inbox, view::Pop::Empty);
        let reason = inbox.reason().unwrap_or("aborted");
        return Err(io::Error::other(format!("clone aborted: {reason}")));
    }
    // B.7: the writer must start the oldest still-open clone.
    #[cfg(any(test, feature = "test-hooks"))]
    debug_check_clone_head(shared, inbox, false);
    // Head: [0xFC ms] type, rdb string key, rdb_length(len). The expire and the
    // type are frozen at attach (invariant #16).
    let mut header = Vec::with_capacity(key.len() + 20);
    if let Some(ms) = expire {
        header.push(0xfc);
        header.extend_from_slice(&ms.to_le_bytes());
    }
    header.push(head.type_byte);
    rdb_length(&mut header, key.len());
    header.extend_from_slice(key);
    rdb_length(&mut header, head.len);
    // A writer error here must not strand the items already queued: hand them
    // to their owner (bio in production) so their charges discharge even while
    // the sink and the executor still hold the inbox (2a-ii M1).
    if let Err(e) = out.put(shared, &header) {
        discard_clone(out, shared, inbox, view::Pop::Empty);
        return Err(e);
    }

    let mut decoded = 0usize;
    loop {
        let pop = inbox.pop_wait(CLONE_POP_TIMEOUT);
        // Invariant #6 / the writer protocol: on EVERY return from `pop_wait`,
        // re-check the sink and the inbox. The sink abort is what discards a
        // sealed inbox that is no longer in the registry (it survives
        // `abort_run`), and the inbox abort releases a writer parked here.
        if shared.is_failed() {
            discard_clone(out, shared, inbox, pop);
            return Err(io::Error::other("snapshot writer failed"));
        }
        if shared.is_aborted() || inbox.is_aborted() {
            discard_clone(out, shared, inbox, pop);
            let reason = inbox.reason().unwrap_or("aborted");
            return Err(io::Error::other(format!("clone aborted: {reason}")));
        }
        match pop {
            view::Pop::Item(item) => {
                // M5/L10: count the fields/members actually decoded from the
                // payload and check the running total BEFORE writing anything.
                // An item that would overshoot `head.len` must not put a single
                // byte, so the writer never does pointless I/O for it.
                let counted = count_clone_item(&head, item.data());
                #[cfg(any(test, feature = "test-hooks"))]
                let n = counted.saturating_add(clone_item_overflow());
                #[cfg(not(any(test, feature = "test-hooks")))]
                let n = counted;
                if decoded.saturating_add(n) > head.len {
                    let mut rest = vec![item];
                    rest.extend(take_discarded(shared, inbox));
                    out.discard(rest);
                    return Err(io::Error::other("clone item count"));
                }
                let written = match write_clone_item(out, shared, &head, item.data()) {
                    Ok(n) => n,
                    Err(e) => {
                        let mut rest = vec![item];
                        rest.extend(take_discarded(shared, inbox));
                        out.discard(rest);
                        return Err(e);
                    }
                };
                let claimed = clone_item_claimed_count(&item);
                // Under test hooks a lying claim fails the writer in every
                // profile, so the count-lie injection also works in release
                // test runs (a `debug_assert!` alone is compiled out there).
                #[cfg(any(test, feature = "test-hooks"))]
                if claimed != written {
                    let mut rest = vec![item];
                    rest.extend(take_discarded(shared, inbox));
                    out.discard(rest);
                    return Err(io::Error::other(format!(
                        "clone item count: item.count() {claimed} != decoded {written}"
                    )));
                }
                debug_assert_eq!(
                    claimed, written,
                    "clone item count: item.count() {claimed} != decoded {written}"
                );
                decoded += written;
                // `item` drops here; its charge discharges after the write.
            }
            view::Pop::Empty => {
                // Transient: the re-checks above already ran on this return.
                #[cfg(feature = "test-hooks")]
                shared.clone_parks.fetch_add(1, Ordering::Relaxed);
                // B.7 writer-side head hook: while the writer is parked waiting
                // for the pump, the clone it waits on must be the run's first
                // open inbox (see `debug_check_clone_head`).
                #[cfg(any(test, feature = "test-hooks"))]
                debug_check_clone_head(shared, inbox, true);
            }
            view::Pop::Sealed => {
                if decoded != head.len {
                    return Err(io::Error::other("clone item count"));
                }
                return Ok(());
            }
            view::Pop::Aborted(reason) => {
                discard_clone(out, shared, inbox, view::Pop::Empty);
                return Err(io::Error::other(format!("clone aborted: {reason}")));
            }
        }
    }
}

/// Take every queued item out of an inbox for the abort/discard path, counting
/// them under test hooks so a test can prove the discard ran while items were
/// still queued (M1). Dropping them discharges their charges.
fn take_discarded(shared: &Shared, inbox: &view::CloneInbox) -> Vec<view::Item> {
    let items = inbox.take_items();
    #[cfg(any(test, feature = "test-hooks"))]
    if !items.is_empty() {
        shared
            .discarded_items
            .fetch_add(items.len(), Ordering::Relaxed);
    }
    #[cfg(not(any(test, feature = "test-hooks")))]
    let _ = shared;
    items
}

/// Hand a clone's still-queued items to their owner. `pop` is the item returned
/// by the last wait (if any), so an item popped just as the abort was observed
/// is discarded too instead of written.
fn discard_clone(
    out: &mut impl ItemSink,
    shared: &Shared,
    inbox: &view::CloneInbox,
    pop: view::Pop,
) {
    let mut rest = match pop {
        view::Pop::Item(item) => vec![item],
        _ => Vec::new(),
    };
    rest.extend(take_discarded(shared, inbox));
    out.discard(rest);
}

/// Count the fields/members in one item payload without writing it, so the
/// writer can check the running total before putting any bytes (L10).
fn count_clone_item(head: &view::CloneHead, data: &[u8]) -> usize {
    let mut n = 0usize;
    match head.type_byte {
        crate::hash::RDB_TYPE_HASH | crate::hash::RDB_TYPE_HASH_2 => {
            view::for_each_hash_item(data, head.with_expiry, |_, _, _| n += 1);
        }
        crate::set::RDB_TYPE_SET => {
            view::for_each_set_item(data, |_| n += 1);
        }
        _ => {}
    }
    n
}

/// Write one item payload (a concatenation of whole hash/set items) through the
/// matching decoder, exactly as `HashOps::rdb_dump`/`SetOps::rdb_dump` encode.
fn write_clone_item(
    out: &mut impl ItemSink,
    shared: &Shared,
    head: &view::CloneHead,
    data: &[u8],
) -> io::Result<usize> {
    let mut err: Option<io::Error> = None;
    let mut decoded = 0usize;
    match head.type_byte {
        crate::hash::RDB_TYPE_HASH | crate::hash::RDB_TYPE_HASH_2 => {
            let with_expiry = head.with_expiry;
            view::for_each_hash_item(data, with_expiry, |field, value, expiry| {
                if err.is_some() {
                    return;
                }
                decoded += 1;
                let r = write_clone_string(out, shared, field)
                    .and_then(|()| write_clone_string(out, shared, value))
                    .and_then(|()| {
                        if with_expiry {
                            // `with_expiry` decodes a sentinel (`EXPIRY_NONE`) for a
                            // field with no expiry; emit it as `rdb_dump` does.
                            let mut b = Vec::with_capacity(8);
                            rdb_millisecond_time(&mut b, expiry.expect("with_expiry ⇒ Some"));
                            out.put(shared, &b)
                        } else {
                            Ok(())
                        }
                    });
                if let Err(e) = r {
                    err = Some(e);
                }
            });
        }
        crate::set::RDB_TYPE_SET => {
            view::for_each_set_item(data, |member| {
                if err.is_some() {
                    return;
                }
                decoded += 1;
                if let Err(e) = write_clone_string(out, shared, member) {
                    err = Some(e);
                }
            });
        }
        other => {
            return Err(io::Error::other(format!(
                "clone item stream of RDB type {other}"
            )));
        }
    }
    match err {
        Some(e) => Err(e),
        None => Ok(decoded),
    }
}

/// Write one clone string: an RDB string (integer/LZF/raw) for ≤ 1 MiB, and a
/// length-prefixed raw string above it so the LZF scratch is never allocated
/// (§2.6).
fn write_clone_string(out: &mut impl ItemSink, shared: &Shared, value: &[u8]) -> io::Result<()> {
    if value.len() > CLONE_RAW_STRING_MIN {
        let mut len = Vec::with_capacity(9);
        rdb_length(&mut len, value.len());
        out.put(shared, &len)?;
        out.put(shared, value)
    } else {
        let mut encoded = Vec::with_capacity(value.len() + 9);
        rdb_raw_string_dump(&mut encoded, value, rdb_compression());
        out.put(shared, &encoded)
    }
}

pub fn load(path: impl AsRef<Path>) -> io::Result<Vec<Record>> {
    let mut records = Vec::new();
    visit(path, |record| {
        records.push(record);
        Ok(())
    })?;
    Ok(records)
}

/// Decode one record at a time, so multi-GB snapshots can be checked without
/// holding another copy of the dataset in memory.
pub fn visit(
    path: impl AsRef<Path>,
    mut on_record: impl FnMut(Record) -> io::Result<()>,
) -> io::Result<()> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut magic = [0; 8];
    reader.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad snapshot magic",
        ));
    }
    let mut crc = crc64(0, MAGIC);
    let mut db = None;
    loop {
        let mut size = [0; 8];
        reader.read_exact(&mut size)?;
        crc = crc64(crc, &size);
        let len = u64::from_le_bytes(size);
        if len == 0 {
            let mut check = [0; 8];
            reader.read_exact(&mut check)?;
            if u64::from_le_bytes(check) != crc {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "CRC64 mismatch"));
            }
            if reader.read(&mut [0])? != 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing data"));
            }
            return Ok(());
        }
        if len > MAX_RECORD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversize record",
            ));
        }
        let mut payload = vec![0; len as usize];
        reader.read_exact(&mut payload)?;
        crc = crc64(crc, &payload);
        match payload.first() {
            Some(1) if payload.len() == 5 => {
                db = Some(u32::from_le_bytes(payload[1..5].try_into().expect("size")))
            }
            Some(2) if payload.len() >= 26 => {
                let current_db = db.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "record before SELECTDB")
                })?;
                let expire = i64::from_le_bytes(payload[2..10].try_into().expect("size"));
                let klen = u64::from_le_bytes(payload[10..18].try_into().expect("size")) as usize;
                let vlen = u64::from_le_bytes(payload[18..26].try_into().expect("size")) as usize;
                if payload[1] > 1
                    || klen.checked_add(vlen).and_then(|n| n.checked_add(26)) != Some(payload.len())
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid string record",
                    ));
                }
                on_record(Record {
                    db: current_db,
                    key: payload[26..26 + klen].to_vec(),
                    value: payload[26 + klen..].to_vec(),
                    expire: (payload[1] != 0).then_some(expire),
                })?;
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unknown snapshot record",
                ));
            }
        }
    }
}

pub type ExpectedState = BTreeMap<(u32, Vec<u8>), (Vec<u8>, Option<i64>)>;

pub fn verify_exact(records: &[Record], expected: &ExpectedState) -> Result<(), String> {
    let mut seen = BTreeMap::new();
    for record in records {
        let key = (record.db, record.key.clone());
        if seen
            .insert(key, (record.value.clone(), record.expire))
            .is_some()
        {
            return Err("duplicate key".into());
        }
    }
    if &seen != expected {
        return Err("snapshot differs from state at T".into());
    }
    Ok(())
}

#[cfg(test)]
mod streamed_head_tests {
    use super::*;
    struct Tiny;
    impl crate::StreamedRecord for Tiny {
        fn db(&self) -> u32 {
            0
        }
        fn key(&self) -> &[u8] {
            b"k"
        }
        fn expire(&self) -> Option<i64> {
            None
        }
        fn type_byte(&self) -> u8 {
            18
        }
        fn estimated_bytes(&self) -> usize {
            100
        }
        fn write_body(
            &self,
            emit: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
        ) -> std::io::Result<()> {
            emit(&[9; 100])?;
            Ok(())
        }
    }
    pub(super) fn test_shared(aborted: bool) -> Arc<Shared> {
        Arc::new(Shared {
            queue: Mutex::new(Queue {
                chunks: VecDeque::new(),
                done: None,
                hold: false,
            }),
            wake: Condvar::new(),
            bytes: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            peak_memory: AtomicUsize::new(0),
            records: AtomicUsize::new(0),
            written: AtomicUsize::new(0),
            error: Mutex::new(None),
            failed: std::sync::atomic::AtomicBool::new(false),
            aborted: std::sync::atomic::AtomicBool::new(aborted),
            #[cfg(feature = "test-hooks")]
            hold_in_view: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-hooks")]
            gate_parks: AtomicUsize::new(0),
            #[cfg(feature = "test-hooks")]
            gate_wakes: AtomicUsize::new(0),
            #[cfg(feature = "test-hooks")]
            clone_writes: AtomicUsize::new(0),
            #[cfg(feature = "test-hooks")]
            clone_parks: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            hold_after_failure: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            failure_holds: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            discarded_items: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            chunks_after_abort: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            head_inbox: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            clone_inboxes: Mutex::new(std::collections::HashMap::new()),
            hard_cap: 512 << 20,
            capped: AtomicUsize::new(0),
            over_cap: AtomicUsize::new(0),
            over_cap_bytes: AtomicUsize::new(0),
            over_cap_bytes_peak: AtomicUsize::new(0),
            view_est: AtomicUsize::new(0),
        })
    }
    /// An aborted view writes not even its head (red: the head was emitted before the first
    /// abort check).
    #[test]
    fn an_aborted_view_writes_no_head() {
        // Unique per call and per Miri seed: the many-seeds mode runs each seed as a
        // separate interpreter in one host process, so statics restart at 0 in every
        // seed and only the clock tells them apart.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ferro-abort-head-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        let file_path = dir.join("out.bin");
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&file_path)
            .expect("file");
        let shared = test_shared(true);
        let mut out = Out {
            output: BufWriter::new(file),
            crc: 0,
            written: 0,
            reclaimed: 0,
            rdb: true,
            #[cfg(feature = "gate-g9-throttle")]
            throttle: WriterThrottle::new(0),
        };
        let result = write_streamed(&mut out, &shared, &Tiny, 100);
        assert!(result.is_err(), "an aborted view must fail");
        assert_eq!(out.written, 0, "not even the head may be written");
        drop(out);
        let len = std::fs::metadata(&file_path).expect("meta").len();
        assert_eq!(len, 0, "the file holds no head bytes");
        let _ = std::fs::remove_file(&file_path);
        let _ = std::fs::remove_dir(&dir);
    }
}

/// ADR-0010 (c) step 2a-ii: the clone writer (`write_clone`) and its
/// two-thread interactions with the executor pump/abort (map §D, §E).
#[cfg(test)]
mod clone_writer_tests {
    #![allow(clippy::disallowed_methods)] // FUNNEL TEST: start-of-save attach driver (2a-ii M1).
    use super::*;
    use crate::{CloneRecord, KvStore, Record, SnapshotSink};
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    /// A sink is only needed to get the inbox out of `start_snapshot_run`; it
    /// never writes anything.
    struct CaptureSink {
        batches: Arc<Mutex<Vec<Vec<CloneRecord>>>>,
    }
    impl SnapshotSink for CaptureSink {
        fn record(&mut self, _record: Record) {}
        fn supports_clones(&self) -> bool {
            true
        }
        fn record_clones(&mut self, batch: Vec<CloneRecord>) -> Result<(), Vec<CloneRecord>> {
            self.batches.lock().unwrap().push(batch);
            Ok(())
        }
    }

    #[derive(Default)]
    struct VecSink {
        bytes: Vec<u8>,
        puts: usize,
        discarded: usize,
    }
    impl ItemSink for VecSink {
        fn put(&mut self, _shared: &Shared, bytes: &[u8]) -> io::Result<()> {
            self.puts += 1;
            self.bytes.extend_from_slice(bytes);
            Ok(())
        }
        fn discard(&mut self, items: Vec<view::Item>) {
            self.discarded += items.len();
            drop(items);
        }
    }

    fn deadline() -> Instant {
        let secs = if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            60
        };
        Instant::now() + Duration::from_secs(secs)
    }

    /// Attach the already-built hash `h` to a fresh `Run`.
    fn attach_existing(store: &mut KvStore) -> (view::Run, Arc<view::CloneInbox>) {
        let run = view::new_run();
        let batches = Arc::new(Mutex::new(Vec::new()));
        store.db(0).expect("db").start_snapshot_run(
            Box::new(CaptureSink {
                batches: Arc::clone(&batches),
            }),
            crate::DEFAULT_CLONE_MAX_BYTES,
            &run,
        );
        let inbox = {
            let mut batches = batches.lock().unwrap();
            let inbox = batches[0][0].inbox.clone();
            // The capture sink lives in the Db snapshot; drop its copy so it is
            // not an extra inbox owner in charge/abort tests.
            batches.clear();
            inbox
        };
        (run, inbox)
    }

    /// Build a set of large members (each >= 64 KiB, so each becomes one
    /// single-member item) and attach it to a fresh `Run`.
    fn attach_big_set(
        store: &mut KvStore,
        members: &[Vec<u8>],
    ) -> (view::Run, Arc<view::CloneInbox>) {
        {
            let db = store.db(0).expect("db");
            let mut w = db.set_create_for_add(b"s", &members[0], members.len());
            assert!(w.add(&members[0]));
            for member in &members[1..] {
                assert!(w.add(member));
            }
        }
        attach_existing(store)
    }

    /// Build a hashtable hash (fields are 20 KiB so the table crosses 64 KiB and
    /// is indexed) and attach it to a fresh `Run`.
    fn attach_hash(
        store: &mut KvStore,
        fields: &[(&[u8], Vec<u8>)],
    ) -> (view::Run, Arc<view::CloneInbox>) {
        {
            let db = store.db(0).expect("db");
            let mut h = db.hash_create(b"h");
            for (f, v) in fields {
                h.set(f, v, -1, false);
            }
        }
        attach_existing(store)
    }

    const FIELD: usize = 20 * 1024;
    fn fields4() -> Vec<(&'static [u8], Vec<u8>)> {
        vec![
            (b"f0", vec![b'a'; FIELD]),
            (b"f1", vec![b'b'; FIELD]),
            (b"f2", vec![b'c'; FIELD]),
            (b"f3", vec![b'd'; FIELD]),
        ]
    }

    fn seal(store: &mut KvStore, run: &view::Run) {
        let end = deadline();
        while view::run_open(run.id()) > 0 {
            assert!(Instant::now() < end, "clone never sealed");
            store.snapshot_pump(Instant::now() + Duration::from_millis(20));
        }
    }

    fn spawn_writer(
        inbox: Arc<view::CloneInbox>,
        shared: Arc<Shared>,
    ) -> std::thread::JoinHandle<(io::Result<()>, VecSink)> {
        std::thread::spawn(move || {
            let mut sink = VecSink::default();
            let result = write_clone(&mut sink, &shared, 0, b"h", None, &inbox);
            (result, sink)
        })
    }

    fn join_bound<T>(handle: std::thread::JoinHandle<T>) -> T {
        let end = deadline();
        while !handle.is_finished() {
            assert!(Instant::now() < end, "writer thread did not exit");
            std::thread::yield_now();
        }
        handle.join().expect("writer thread")
    }

    fn finish(store: &mut KvStore) {
        // The clone is sealed; the traversal skips the visited table and commits.
        let _ = store.db(0).expect("db").finish_snapshot();
    }

    /// The writer count check: with one item suppressed, the sealed record's
    /// decoded count is below the frozen `head.len`, so `write_clone` fails with
    /// "clone item count". Guard: the count check at seal; without it the writer
    /// returns `Ok` over a truncated record.
    #[test]
    fn clone_item_count_mismatch_fails() {
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &fields4());
        seal(&mut store, &run);
        assert_eq!(view::run_open(run.id()), 0, "the clone sealed");
        // Suppress one item: pop and drop it before the writer sees it.
        let suppressed = inbox.pop().expect("at least one queued item");
        drop(suppressed);
        let shared = super::streamed_head_tests::test_shared(false);
        let mut sink = VecSink::default();
        let err = write_clone(&mut sink, &shared, 0, b"h", None, &inbox)
            .expect_err("a suppressed item must fail the count check");
        assert!(
            err.to_string().contains("clone item count"),
            "unexpected error: {err}"
        );
        finish(&mut store);
        assert_eq!(run.bytes(), 0, "every item charge discharged");
    }

    /// L10: an item that would overshoot the frozen head length is rejected
    /// BEFORE any of its bytes are written. The header is the only put; the
    /// test-only per-thread overflow forces the first item over the limit.
    /// Guard: the running-total check before `write_clone_item`.
    #[test]
    fn overshoot_writes_no_item_bytes() {
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &fields4());
        seal(&mut store, &run);
        assert_eq!(view::run_open(run.id()), 0, "the clone sealed");
        assert!(inbox.queued() > 0, "items are queued");
        let shared = super::streamed_head_tests::test_shared(false);
        let mut sink = VecSink::default();
        super::set_clone_item_overflow(99);
        let result = write_clone(&mut sink, &shared, 0, b"h", None, &inbox);
        super::set_clone_item_overflow(0);
        let err = result.expect_err("an overshooting item must fail");
        assert!(
            err.to_string().contains("clone item count"),
            "unexpected error: {err}"
        );
        assert_eq!(
            sink.puts, 1,
            "only the header was written; the overshooting item wrote no bytes"
        );
        assert!(sink.discarded > 0, "the item and the rest were discarded");
        drop(sink);
        finish(&mut store);
        assert_eq!(run.bytes(), 0, "discarded items discharged");
    }

    /// A sealed clone with items still queued, then a sink abort: the writer
    /// writes no item body, discards the items (never writes them), and their
    /// charges discharge. Guard: the per-wait abort re-check in `write_clone`;
    /// without it the sealed items are written and the call returns `Ok`.
    #[test]
    fn abort_after_seal_discards_queued() {
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &fields4());
        seal(&mut store, &run);
        assert_eq!(view::run_open(run.id()), 0, "the clone sealed");
        assert!(inbox.queued() > 0, "items are still queued");
        let shared = super::streamed_head_tests::test_shared(false);
        shared.abort_sink();
        let mut sink = VecSink::default();
        let err = write_clone(&mut sink, &shared, 0, b"h", None, &inbox).expect_err("aborted");
        assert!(
            err.to_string().contains("clone aborted"),
            "unexpected error: {err}"
        );
        // M4: the abort is checked before the header is built, so an aborted
        // clone writes NOTHING (not even its head).
        assert!(
            sink.bytes.is_empty(),
            "an aborted clone writes nothing, not even its head"
        );
        assert!(sink.discarded > 0, "the queued items were discarded");
        drop(sink);
        finish(&mut store);
        assert_eq!(run.bytes(), 0, "discarded items discharged");
    }

    /// A sink that fails every `put` (the header) and hands discarded items to
    /// bio exactly as the production `Out` does.
    struct HeaderFailSink {
        discarded: usize,
    }
    impl ItemSink for HeaderFailSink {
        fn put(&mut self, _shared: &Shared, _bytes: &[u8]) -> io::Result<()> {
            Err(io::Error::other("injected header failure"))
        }
        fn discard(&mut self, items: Vec<view::Item>) {
            self.discarded += items.len();
            crate::lazyfree::submit_clone_items(items);
        }
    }

    /// M1: a writer failure must not strand clone charges behind a live sink.
    /// The header `put` fails, so the failure path hands the queued items to
    /// bio; the writer then stops while the clone stays open. Items queued by
    /// later pumps are freed when `abort_run` drops the registry, even though
    /// the `StreamSink` is STILL ALIVE. Guard: the sink keeps the run's
    /// counters, not an `Arc<CloneInbox>`; with the old probe the later items
    /// stay charged until the sink drops.
    #[test]
    fn writer_failure_does_not_strand_clone_charges() {
        let _serial = crate::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = crate::lazyfree::BioGuard::new();
        crate::lazyfree::ensure_started();
        let mut store = KvStore::new();
        // Many fields keep the clone open across the pumps below (a 4-field
        // table can seal in one pump).
        let fields: Vec<(Vec<u8>, Vec<u8>)> = (0..40)
            .map(|i| (format!("f{i}").into_bytes(), vec![b'a'; FIELD]))
            .collect();
        {
            let db = store.db(0).expect("db");
            let mut h = db.hash_create(b"h");
            for (f, v) in &fields {
                h.set(f, v, -1, false);
            }
        }
        let (run, inbox) = attach_existing(&mut store);
        let shared = super::streamed_head_tests::test_shared(false);
        let mut counts = [(0usize, 0usize); 16];
        counts[0] = (1, 0);
        let mut sink = StreamSink {
            shared: Arc::clone(&shared),
            pending: Vec::new(),
            pending_records: 0,
            db: None,
            limit: 8 << 20,
            completed: false,
            format: StreamFormat::Rdb {
                counts: Arc::new(counts),
            },
            clone_probe: None,
        };
        sink.record_clones(vec![CloneRecord {
            db: 0,
            key: b"h".to_vec().into_boxed_slice(),
            expire: None,
            inbox: Arc::clone(&inbox),
        }])
        .map_err(|_| "the clone is recorded")
        .expect("the clone is recorded");
        // One copy step queues items but leaves the clone open.
        let end = deadline();
        while inbox.queued() == 0 {
            assert!(Instant::now() < end, "the pump never queued an item");
            assert_eq!(view::run_open(run.id()), 1, "the clone stays open");
            store.snapshot_pump(Instant::now());
        }
        assert_eq!(view::run_open(run.id()), 1, "the clone is still open");
        // The writer took every queued chunk (the SELECTDB buffer and the
        // clone placeholder) and its header write now fails. Release the
        // chunk accounting as the writer does.
        let mut popped_clone = false;
        loop {
            let chunk = shared.lock_queue().chunks.pop_front();
            let Some(chunk) = chunk else { break };
            let len = chunk.bytes();
            if matches!(chunk, Chunk::Clone { .. }) {
                popped_clone = true;
            }
            shared.release(len);
            drop(chunk);
        }
        assert!(popped_clone, "the clone placeholder was queued");
        let jobs0 = crate::lazyfree::clone_item_jobs_done();
        let mut fail = HeaderFailSink { discarded: 0 };
        let err = write_clone(&mut fail, &shared, 0, b"h", None, &inbox).expect_err("header fails");
        assert!(
            err.to_string().contains("injected header failure"),
            "unexpected error: {err}"
        );
        assert!(
            fail.discarded > 0,
            "the header error path discarded the queued items"
        );
        assert_eq!(inbox.queued(), 0, "the failure path drained the inbox");
        let end = deadline();
        while crate::lazyfree::clone_item_jobs_done() == jobs0 {
            assert!(Instant::now() < end, "bio never ran the discarded items");
            std::thread::yield_now();
        }
        // The writer is dead; a later pump still queues into the open clone.
        shared.fail("injected writer failure");
        while inbox.queued() == 0 {
            assert!(Instant::now() < end, "the pump never queued a late item");
            store.snapshot_pump(Instant::now());
        }
        // Drop the test's own Arc so only the registry (and, on the old code,
        // the sink's probe) can own the inbox.
        drop(inbox);
        view::abort_run(run.id());
        while run.bytes() != 0 {
            assert!(
                Instant::now() < end,
                "a charge is stranded while the sink is still alive"
            );
            std::thread::yield_now();
        }
        assert_eq!(run.bytes(), 0, "no charge is stranded behind the live sink");
        assert_eq!(view::open_count(), 0, "the abort closed the clone");
        // The sink is STILL ALIVE here; only now may it drop.
        drop(sink);
        finish(&mut store);
    }

    /// M6: after `shutdown`, `submit_clone_items` must drop the items inline
    /// instead of going through `enqueue`/`ensure_started` (which would clear
    /// `SHUT_DOWN` and respawn the worker). Charges still discharge, no bio
    /// job runs, and the inline counter moves. Guard: the `is_shut_down()` arm
    /// of `submit_clone_items`; without it the worker respawns and the batch
    /// lands in a `CloneItems` bio job.
    #[test]
    fn clone_items_inline_after_shutdown() {
        let _serial = crate::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = crate::lazyfree::BioGuard::new();
        crate::lazyfree::ensure_started();
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &fields4());
        seal(&mut store, &run);
        let items = inbox.take_items();
        assert!(!items.is_empty(), "the sealed clone has queued items");
        assert!(run.bytes() > 0, "the items are charged");
        let jobs0 = crate::lazyfree::clone_item_jobs_done();
        let inline0 = crate::lazyfree::clone_item_inline_drops();
        crate::lazyfree::shutdown();
        assert!(crate::lazyfree::is_shut_down(), "the worker is shut down");
        crate::lazyfree::submit_clone_items(items);
        assert_eq!(run.bytes(), 0, "the inline drop discharged the charges");
        assert_eq!(
            crate::lazyfree::clone_item_jobs_done(),
            jobs0,
            "no bio CloneItems job was queued"
        );
        assert_eq!(
            crate::lazyfree::clone_item_inline_drops(),
            inline0 + 1,
            "the inline shutdown arm ran"
        );
        assert!(
            crate::lazyfree::is_shut_down(),
            "submit after shutdown did not respawn the worker"
        );
        finish(&mut store);
    }

    /// L-a: aborting an open clone takes its queued items out of the inbox and
    /// sends them to bio. Guard: the `take_items`+`submit_clone_items` in
    /// `abort_impl`; without it the items stay in the inbox and free inline on
    /// the executor when the registry's last `Arc` drops, so no bio
    /// `CloneItems` job runs. The test first proves the clone is open and an
    /// item is queued, so it cannot pass on an already-sealed clone.
    #[test]
    fn abort_run_sends_queued_clone_items_to_bio() {
        let _serial = crate::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = crate::lazyfree::BioGuard::new();
        crate::lazyfree::ensure_started();
        let mut store = KvStore::new();
        // Enough fields to spread over several buckets: one zero-budget pump
        // copies one bucket, queues its items, and leaves the clone open.
        let names: Vec<Vec<u8>> = (0..128).map(|i| format!("f{i}").into_bytes()).collect();
        let fields: Vec<(&[u8], Vec<u8>)> = names
            .iter()
            .map(|name| (name.as_slice(), vec![b'x'; 512]))
            .collect();
        let (run, inbox) = attach_hash(&mut store, &fields);
        let end = deadline();
        while inbox.queued() == 0 {
            assert!(Instant::now() < end, "the pump never queued an item");
            store.snapshot_pump(Instant::now());
        }
        assert_eq!(
            view::run_open(run.id()),
            1,
            "the clone is still open at the abort"
        );
        assert!(run.bytes() > 0, "the queued item is charged");
        let jobs0 = crate::lazyfree::clone_item_jobs_done();
        let inline0 = crate::lazyfree::clone_item_inline_drops();
        drop(inbox);
        view::abort_run(run.id());
        assert_eq!(view::open_count(), 0, "the abort closed the clone");
        while run.bytes() != 0 {
            assert!(
                Instant::now() < end,
                "the bio thread never discharged the queued items"
            );
            std::thread::yield_now();
        }
        // Miri-robust: `run.bytes()` reaching 0 and the bio job count have no
        // happens-before edge (the job counter is Relaxed and the charge is
        // released after it). Poll the counter itself instead of asserting it
        // in the same instant (Opus 2a-iii M2; Miri TB/SB failed here).
        while crate::lazyfree::clone_item_jobs_done() == jobs0 {
            assert!(
                Instant::now() < end,
                "the queued items never reached a bio CloneItems job"
            );
            std::thread::yield_now();
        }
        assert_eq!(
            crate::lazyfree::clone_item_jobs_done(),
            jobs0 + 1,
            "the queued items went to a bio CloneItems job"
        );
        assert_eq!(
            crate::lazyfree::clone_item_inline_drops(),
            inline0,
            "nothing was dropped inline on the executor"
        );
        finish(&mut store);
    }

    /// A sink that holds the writer at its SECOND `put` (the first item) so a
    /// sink abort can land while a sealed inbox is still draining.
    struct SecondPutSink {
        started: Option<std::sync::mpsc::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        puts: usize,
        discarded: usize,
    }
    impl ItemSink for SecondPutSink {
        fn put(&mut self, _shared: &Shared, _bytes: &[u8]) -> io::Result<()> {
            self.puts += 1;
            if self.puts == 2 {
                let _ = self.started.take().expect("started sender").send(());
                let _ = self.release.recv();
            }
            Ok(())
        }
        fn discard(&mut self, items: Vec<view::Item>) {
            self.discarded += items.len();
            drop(items);
        }
    }

    /// M3: a sink abort that lands while the writer is draining a SEALED inbox
    /// is caught by the in-loop re-check after `pop_wait`: the current item is
    /// written, the rest are discarded, and the writer fails "clone aborted"
    /// instead of writing the whole clone. Guard: the in-loop
    /// `shared.is_aborted()` check; without it the remaining item is written
    /// and `write_clone` returns `Ok`.
    #[test]
    fn abort_during_sealed_drain_discards_remaining_items() {
        let mut store = KvStore::new();
        let (run, inbox) =
            attach_big_set(&mut store, &[vec![b'a'; 70 * 1024], vec![b'b'; 70 * 1024]]);
        // Seal the clone with both one-member items still queued.
        let end = deadline();
        while view::run_open(run.id()) > 0 {
            assert!(Instant::now() < end, "the clone never sealed");
            store.snapshot_pump(Instant::now());
        }
        assert!(inbox.is_sealed(), "the inbox is sealed");
        assert_eq!(inbox.queued(), 2, "two big members are two items");
        let shared = super::streamed_head_tests::test_shared(false);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_inbox = Arc::clone(&inbox);
        let writer_shared = Arc::clone(&shared);
        let writer = std::thread::spawn(move || {
            let mut sink = SecondPutSink {
                started: Some(started_tx),
                release: release_rx,
                puts: 0,
                discarded: 0,
            };
            let result = write_clone(&mut sink, &writer_shared, 0, b"s", None, &writer_inbox);
            (result, sink)
        });
        let wait = Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            10
        });
        started_rx
            .recv_timeout(wait)
            .expect("the writer reached its second put with an item still queued");
        assert_eq!(
            inbox.queued(),
            1,
            "one item is still queued behind the one being written"
        );
        shared.abort_sink();
        release_tx.send(()).expect("release the writer");
        let (result, sink) = join_bound(writer);
        let err = result.expect_err("the in-loop re-check sees the sink abort");
        assert!(
            err.to_string().contains("clone aborted"),
            "unexpected error: {err}"
        );
        assert_eq!(
            sink.puts, 2,
            "only the header and the one in-flight item were written"
        );
        assert_eq!(sink.discarded, 1, "the remaining queued item was discarded");
        assert_eq!(inbox.queued(), 0, "the inbox was drained");
        drop(sink);
        assert_eq!(run.bytes(), 0, "every charge discharged");
        assert_eq!(view::open_count(), 0);
        finish(&mut store);
    }

    /// The M3 shape with an executor-side `shared.fail` (the hard cap trips on
    /// the executor) instead of `abort_sink`. Guard: the in-loop
    /// `shared.is_failed()` check after `pop_wait`; without it the remaining
    /// item is written and `write_clone` returns `Ok`.
    #[test]
    fn fail_during_sealed_drain_discards_remaining_items() {
        let mut store = KvStore::new();
        let (run, inbox) =
            attach_big_set(&mut store, &[vec![b'a'; 70 * 1024], vec![b'b'; 70 * 1024]]);
        let end = deadline();
        while view::run_open(run.id()) > 0 {
            assert!(Instant::now() < end, "the clone never sealed");
            store.snapshot_pump(Instant::now());
        }
        assert_eq!(inbox.queued(), 2, "two big members are two items");
        let shared = super::streamed_head_tests::test_shared(false);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_inbox = Arc::clone(&inbox);
        let writer_shared = Arc::clone(&shared);
        let writer = std::thread::spawn(move || {
            let mut sink = SecondPutSink {
                started: Some(started_tx),
                release: release_rx,
                puts: 0,
                discarded: 0,
            };
            let result = write_clone(&mut sink, &writer_shared, 0, b"s", None, &writer_inbox);
            (result, sink)
        });
        let wait = Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            10
        });
        started_rx
            .recv_timeout(wait)
            .expect("the writer reached its second put with an item still queued");
        shared.fail("executor-side hard cap");
        release_tx.send(()).expect("release the writer");
        let (result, sink) = join_bound(writer);
        let err = result.expect_err("the in-loop re-check sees the failure");
        assert!(
            err.to_string().contains("snapshot writer failed"),
            "unexpected error: {err}"
        );
        assert_eq!(
            sink.puts, 2,
            "only the header and the one in-flight item were written"
        );
        assert_eq!(sink.discarded, 1, "the remaining queued item was discarded");
        assert_eq!(inbox.queued(), 0, "the inbox was drained");
        drop(sink);
        assert_eq!(run.bytes(), 0, "every charge discharged");
        assert_eq!(view::open_count(), 0);
        finish(&mut store);
    }

    /// A compressible 2 MiB field is written raw (length prefix + bytes), never
    /// through the LZF scratch (`§2.6`). Guard: the `> 1 MiB` raw path; routing
    /// it through `rdb_raw_string_dump` LZF-compresses it and the raw tail is
    /// absent.
    #[cfg(not(miri))]
    #[test]
    fn huge_string_lzf() {
        const BIG: usize = 2 * 1024 * 1024;
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &[(b"big", vec![b'x'; BIG])]);
        let shared = super::streamed_head_tests::test_shared(false);
        let writer = spawn_writer(Arc::clone(&inbox), Arc::clone(&shared));
        let end = deadline();
        while view::run_open(run.id()) > 0 || !writer.is_finished() {
            assert!(Instant::now() < end, "clone never finished");
            if view::run_open(run.id()) > 0 {
                store.snapshot_pump(Instant::now() + Duration::from_millis(20));
            }
            std::thread::yield_now();
        }
        let (result, sink) = writer.join().expect("writer");
        result.expect("the clone writes");
        let mut want = Vec::new();
        rdb_length(&mut want, BIG);
        want.extend(std::iter::repeat_n(b'x', BIG));
        assert!(
            sink.bytes.ends_with(&want),
            "a > 1 MiB field must be length-prefixed raw (no LZF)"
        );
        // L9: decode the dump and prove the 2 MiB field loads equal.
        let rec =
            crate::rdb_probe::hash_record_at(&sink.bytes, 0).expect("decode the clone record");
        assert_eq!(rec.key.as_slice(), b"h");
        let (value, expiry) = rec.map.get(b"big".as_slice()).expect("the big field");
        assert_eq!(value, &vec![b'x'; BIG], "the 2 MiB field decodes equal");
        assert_eq!(*expiry, None);
        assert_eq!(sink.discarded, 0);
        finish(&mut store);
        drop(sink);
        assert_eq!(run.bytes(), 0);
    }

    /// (a) The writer drains `Bytes` items while the executor pumps to seal.
    #[test]
    fn miri_two_thread_clone_writer_drains_while_executor_pumps() {
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &fields4());
        let shared = super::streamed_head_tests::test_shared(false);
        let writer = spawn_writer(Arc::clone(&inbox), Arc::clone(&shared));
        let end = deadline();
        while view::run_open(run.id()) > 0 || !writer.is_finished() {
            assert!(Instant::now() < end, "clone never finished");
            if view::run_open(run.id()) > 0 {
                store.snapshot_pump(Instant::now() + Duration::from_millis(20));
            }
            std::thread::yield_now();
        }
        let (result, sink) = join_bound(writer);
        result.expect("the concurrent writer drains and seals");
        assert!(!sink.bytes.is_empty(), "the record body was written");
        assert!(inbox.is_sealed(), "the clone sealed");
        assert_eq!(run.bytes(), 0, "all charges discharged");
        finish(&mut store);
    }

    /// (b) The executor aborts while the writer is genuinely draining items
    /// the pump is still producing (map §E(b)): six single-step pumps run with
    /// the writer live, then `abort_run` lands on a clone that is still OPEN
    /// (asserted, so the test cannot degenerate into a drain of a sealed
    /// clone: 64 fields of 1280 B stay open over six steps, while 4 x 20 KiB
    /// sealed on the first pump). The writer must report "clone aborted", and
    /// nothing stays queued or charged.
    #[test]
    fn miri_two_thread_clone_abort_during_drain() {
        let _serial = crate::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = crate::lazyfree::BioGuard::new();
        let mut store = KvStore::new();
        {
            let db = store.db(0).expect("db");
            let mut h = db.hash_create(b"h");
            for i in 0..64 {
                h.set(format!("f{i}").as_bytes(), &[b'a'; 1280], -1, false);
            }
        }
        let (run, inbox) = attach_existing(&mut store);
        let shared = super::streamed_head_tests::test_shared(false);
        let writer = spawn_writer(Arc::clone(&inbox), Arc::clone(&shared));
        let end = deadline();
        // Single-step pumps: the writer drains concurrently and may park on an
        // empty inbox between items.
        for _ in 0..6 {
            assert!(Instant::now() < end, "the clone never made progress");
            store.snapshot_pump(Instant::now());
            std::thread::yield_now();
        }
        assert_eq!(
            view::run_open(run.id()),
            1,
            "the abort must land while the clone is open"
        );
        view::abort_run(run.id());
        let (result, sink) = join_bound(writer);
        let err = result.expect_err("an abort of an open clone must fail the writer");
        assert!(
            err.to_string().contains("clone aborted"),
            "unexpected error: {err}"
        );
        drop(sink);
        assert_eq!(inbox.queued(), 0, "nothing left queued");
        // L-a sends the taken items to bio, so the charges discharge
        // asynchronously; wait (bounded) for the worker.
        let end = deadline();
        while run.bytes() != 0 {
            assert!(
                Instant::now() < end,
                "the bio thread never drained the items"
            );
            std::thread::yield_now();
        }
        assert_eq!(view::open_count(), 0);
        finish(&mut store);
    }

    /// A sink that holds the writer in the header `put` until the test
    /// releases it, so the abort deterministically lands while items are
    /// still queued (the writer cannot have drained them yet).
    struct BlockingSink {
        started: Option<std::sync::mpsc::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        bytes: usize,
        discarded: usize,
    }
    impl ItemSink for BlockingSink {
        fn put(&mut self, _shared: &Shared, bytes: &[u8]) -> io::Result<()> {
            if let Some(tx) = self.started.take() {
                let _ = tx.send(());
                let _ = self.release.recv();
            }
            self.bytes += bytes.len();
            Ok(())
        }
        fn discard(&mut self, items: Vec<view::Item>) {
            self.discarded += items.len();
            drop(items);
        }
    }

    /// (c) A two-thread abort of a still-unsealed clone whose writer is held in
    /// the header write. 2a-iii L-a: `abort_impl` takes the queued items itself
    /// while the writer is still live, so the writer's own discard finds the
    /// inbox empty. Guard: the `take_items`+bio hand-off in `abort_impl`;
    /// without it the released writer's discard is the one that takes the
    /// items, so `discarded_items` is non-zero instead of zero. The channels
    /// sequence the header write, so the abort always lands before the writer
    /// drains (the many-seeds modes explore the same order, 2a-ii L7).
    #[test]
    fn miri_two_thread_clone_take_items_discards_queued() {
        let _serial = crate::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = crate::lazyfree::BioGuard::new();
        let mut store = KvStore::new();
        // Two fields larger than a copy step (64 KiB native / 16 KiB under
        // Miri): completing the first one queues an item, while the second
        // slot is still uncaptured, so the clone stays unsealed.
        let big0 = vec![b'a'; 300 * 1024];
        let big1 = vec![b'b'; 300 * 1024];
        let (run, inbox) = attach_hash(&mut store, &[(b"f0", big0), (b"f1", big1)]);
        // Deadline `now` makes each pump take exactly one copy step, so queuing
        // does not race the seal.
        let end = deadline();
        while inbox.queued() == 0 {
            assert!(Instant::now() < end, "no clone item was ever queued");
            assert!(
                !inbox.is_sealed(),
                "the clone sealed before an item was queued"
            );
            store.snapshot_pump(Instant::now());
        }
        assert!(
            !inbox.is_sealed(),
            "the inbox must be unsealed for the race"
        );
        let shared = super::streamed_head_tests::test_shared(false);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_inbox = Arc::clone(&inbox);
        let writer_shared = Arc::clone(&shared);
        let writer = std::thread::spawn(move || {
            let mut sink = BlockingSink {
                started: Some(started_tx),
                release: release_rx,
                bytes: 0,
                discarded: 0,
            };
            let result = write_clone(&mut sink, &writer_shared, 0, b"h", None, &writer_inbox);
            (result, sink)
        });
        let wait = Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            10
        });
        started_rx
            .recv_timeout(wait)
            .expect("the writer reached the header write with items still queued");
        assert!(
            inbox.queued() > 0,
            "items are still queued when the abort lands"
        );
        // Abort while the writer is inside `write_clone`; `abort_with` takes
        // the inbox lock while the writer is about to `take_items`.
        view::abort_run(run.id());
        release_tx.send(()).expect("release the writer");
        let (result, sink) = join_bound(writer);
        // A never-sealed clone cannot complete: the writer either observed the
        // abort or the discarded items left the count short ("clone item
        // count"). Either way it must not report success.
        let err = result.expect_err("an aborted, never-sealed clone must fail");
        assert!(
            err.to_string().contains("clone aborted")
                || err.to_string().contains("clone item count"),
            "unexpected error: {err}"
        );
        // L-a: the abort took the queued items before the writer was released,
        // so the writer's discard finds an empty inbox. Without the L-a
        // hand-off the writer would take them and this counter would be > 0.
        assert_eq!(
            shared.discarded_items(),
            0,
            "the abort took the queued items before the writer could discard them"
        );
        assert_eq!(inbox.queued(), 0, "the abort drained the inbox");
        assert_eq!(sink.discarded, 0, "the writer found nothing to discard");
        drop(sink);
        // L-a hands the items to bio, so the charges discharge asynchronously.
        let end = deadline();
        while run.bytes() != 0 {
            assert!(
                Instant::now() < end,
                "the bio thread never drained the items"
            );
            std::thread::yield_now();
        }
        assert_eq!(run.pin(), 0, "no pin leak");
        assert_eq!(view::open_count(), 0, "the abort closed the clone");
        finish(&mut store);
    }

    /// A sink that fails its first write, so removing the entry-time head
    /// hook makes `write_clone` return promptly instead of hanging on an
    /// unsealed inbox (a clean RED: the `should_panic` test then does not
    /// panic).
    struct StopSink;
    impl ItemSink for StopSink {
        fn put(&mut self, _shared: &Shared, _bytes: &[u8]) -> io::Result<()> {
            Err(io::Error::other("stop"))
        }
        fn discard(&mut self, _items: Vec<view::Item>) {}
    }

    /// B.7 hook, positive case: force the recorded head to a still-OPEN inbox
    /// and start the writer on a different still-open inbox. The debug hook
    /// must fire. Guard: the entry-time `debug_check_clone_head` assertion
    /// (with no park needed, and with the recorded head still open).
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "non-head inbox")]
    fn clone_head_hook_fires_on_out_of_order_inbox() {
        let mut store = KvStore::new();
        for key in [b"h0".as_slice(), b"h1".as_slice()] {
            let mut h = store.db(0).expect("db").hash_create(key);
            for (f, v) in fields4() {
                h.set(f, &v, -1, false);
            }
        }
        let run = view::new_run();
        let batches = Arc::new(Mutex::new(Vec::new()));
        store.db(0).expect("db").start_snapshot_run(
            Box::new(CaptureSink {
                batches: Arc::clone(&batches),
            }),
            crate::DEFAULT_CLONE_MAX_BYTES,
            &run,
        );
        let inboxes = {
            let guard = batches.lock().unwrap();
            guard[0]
                .iter()
                .map(|r| (r.key.clone(), Arc::clone(&r.inbox)))
                .collect::<Vec<_>>()
        };
        assert_eq!(inboxes.len(), 2, "both hashes attach");
        let shared = super::streamed_head_tests::test_shared(false);
        {
            let mut map = shared.clone_inboxes.lock().unwrap();
            for (_, inbox) in &inboxes {
                map.insert(Arc::as_ptr(inbox) as usize, Arc::downgrade(inbox));
            }
        }
        // The recorded head is inbox 0 and is still open; the writer starts on
        // inbox 1, which is also open and unsealed: an out-of-order write.
        shared
            .head_inbox
            .store(Arc::as_ptr(&inboxes[0].1) as usize, Ordering::Relaxed);
        let mut sink = StopSink;
        let _ = write_clone(&mut sink, &shared, 0, &inboxes[1].0, None, &inboxes[1].1);
        let _ = run;
    }

    /// Clone-vs-whole-value equivalence (invariant #16): a hash with HASH_2
    /// fields (some expiring, some not) and a set, dumped via `write_clone`,
    /// decode to the SAME field/value/expiry maps as `rdb_dump` (byte order
    /// may differ because a hashtable iterates in its own order). This pins
    /// the head layout, the `len`/type capture, and the per-field `-1`
    /// sentinel for a field with no expiry.
    #[test]
    fn clone_matches_rdb_dump_for_hash2_and_set() {
        use crate::hash::ExpireFlag;
        let mut store = KvStore::new();
        {
            let db = store.db(0).expect("db");
            let mut h = db.hash_create(b"h");
            for i in 0..4 {
                h.set(format!("f{i}").as_bytes(), &vec![b'x'; FIELD], -1, false);
            }
            // Two volatile fields, one with the no-expiry sentinel value.
            assert_eq!(
                h.set_expire(b"f0", 4_000_000_000_000, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
            assert_eq!(
                h.set_expire(b"f2", 4_100_000_000_000, ExpireFlag::Always),
                crate::hash::SetExpireResult::Successful
            );
        }
        {
            let db = store.db(0).expect("db");
            let first = vec![b'm'; 70 * 1024];
            let mut w = db.set_create_for_add(b"s", &first, 2);
            w.add(&vec![b'n'; 70 * 1024]);
        }
        let expected = {
            let db = store.db(0).expect("db");
            let hash = encode_object_record(crate::BlobFormat::Rdb, b"h", None, &mut |out| {
                db.object(b"h").expect("hash").rdb_save(out)
            });
            let set = encode_object_record(crate::BlobFormat::Rdb, b"s", None, &mut |out| {
                db.object(b"s").expect("set").rdb_save(out)
            });
            (hash, set)
        };
        let run = view::new_run();
        let batches = Arc::new(Mutex::new(Vec::new()));
        store.db(0).expect("db").start_snapshot_run(
            Box::new(CaptureSink {
                batches: Arc::clone(&batches),
            }),
            crate::DEFAULT_CLONE_MAX_BYTES,
            &run,
        );
        let mut inboxes = std::collections::HashMap::new();
        {
            let guard = batches.lock().unwrap();
            for rec in guard.iter().flatten() {
                inboxes.insert(rec.key.clone(), Arc::clone(&rec.inbox));
            }
        }
        assert_eq!(inboxes.len(), 2, "both collections attach");
        seal(&mut store, &run);
        let shared = super::streamed_head_tests::test_shared(false);
        let mut out_h = VecSink::default();
        write_clone(
            &mut out_h,
            &shared,
            0,
            b"h",
            None,
            inboxes.get(b"h".as_slice()).expect("hash inbox"),
        )
        .expect("write hash clone");
        let mut out_s = VecSink::default();
        write_clone(
            &mut out_s,
            &shared,
            0,
            b"s",
            None,
            inboxes.get(b"s".as_slice()).expect("set inbox"),
        )
        .expect("write set clone");
        // Decoded maps: the writer and `rdb_dump` may emit the same map in a
        // different hashtable iteration order, so compare the fields/values/
        // expiries, not the byte order.
        let got_h = crate::rdb_probe::hash_record_at(&out_h.bytes, 0).expect("clone hash record");
        let want_h =
            crate::rdb_probe::hash_record_at(&expected.0, 0).expect("rdb_dump hash record");
        assert_eq!(got_h.key, want_h.key);
        assert_eq!(got_h.map, want_h.map, "decoded hash field maps equal");
        let got_s = crate::rdb_probe::set_record_at(&out_s.bytes, 0).expect("clone set record");
        let want_s = crate::rdb_probe::set_record_at(&expected.1, 0).expect("rdb_dump set record");
        assert_eq!(got_s.key, want_s.key);
        assert_eq!(got_s.members, want_s.members, "decoded set members equal");
        drop(out_h);
        drop(out_s);
        finish(&mut store);
        assert_eq!(run.bytes(), 0);
    }

    /// (d) The pin handoff to the real bio worker races the writer's drain:
    /// DEL adopts the attached hash, the reclaim walk copies it to the inbox,
    /// and the writer still writes the whole pre-image. Charges reach 0 after
    /// the bio drain.
    #[test]
    fn miri_two_thread_clone_pin_handoff() {
        let _serial = crate::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _bio = crate::lazyfree::BioGuard::new();
        crate::lazyfree::ensure_started();
        let mut store = KvStore::new();
        let (run, inbox) = attach_hash(&mut store, &fields4());
        let shared = super::streamed_head_tests::test_shared(false);
        let writer = spawn_writer(Arc::clone(&inbox), Arc::clone(&shared));
        // Adopt the attached table on the executor.
        let db = store.db(0).expect("db");
        db.set_allow_async(true);
        assert!(db.delete(b"h"), "the attached key is deleted");
        assert!(run.pin() > 0, "the adopted table is pinned");
        let end = deadline();
        while view::run_open(run.id()) > 0 || !writer.is_finished() {
            assert!(Instant::now() < end, "pinned clone never finished");
            if view::run_open(run.id()) > 0 {
                store.snapshot_pump(Instant::now() + Duration::from_millis(20));
            }
            std::thread::yield_now();
        }
        let (result, sink) = join_bound(writer);
        result.expect("the pinned clone still writes the pre-image");
        assert!(!sink.bytes.is_empty());
        finish(&mut store);
        drop(sink);
        assert!(crate::lazyfree::drain(Duration::from_secs(if cfg!(miri) {
            crate::MIRI_WAIT_SECS
        } else {
            30
        })));
        // `drain` only waits for key frees; the view jobs (`Job::Entries` /
        // `ValueTable`) hold the pin charge. Wait (bounded) for them to run.
        let end = deadline();
        while run.bytes() != 0 || run.pin() != 0 {
            assert!(Instant::now() < end, "bio view jobs never drained");
            std::thread::yield_now();
        }
        assert_eq!(run.bytes(), 0, "bytes balance after the bio drain");
        assert_eq!(run.pin(), 0, "the pin balances after the bio drain");
        assert_eq!(view::open_count(), 0);
    }
}
