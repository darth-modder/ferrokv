//! Fork-free scheme-C snapshot stream. Records are length-prefixed and checksummed
//! with the CRC64/Jones variant used by Valkey. The format is deliberately small;
//! it is not an RDB file.
use crate::{Record, SnapshotSink};
use alloc_acct::{Category, charge, discharge};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, remove_file};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

const MAGIC: &[u8; 8] = b"KSSNAP01";
const POLY: u64 = 0x95ac_9329_ac4b_c9b5; // reverse_bits(Valkey crc64.c POLY)
const CHUNK: usize = 64 * 1024;
const MAX_RECORD: u64 = 1 << 32;

const fn crc_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (if crc & 1 != 0 { POLY } else { 0 });
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}
const CRC_TABLE: [u64; 256] = crc_table();

pub fn crc64(mut crc: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        crc = CRC_TABLE[((crc as u8) ^ byte) as usize] ^ (crc >> 8);
    }
    crc
}

struct Queue {
    chunks: VecDeque<Vec<u8>>,
    done: Option<bool>,
}
struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
    bytes: AtomicUsize,
    peak: AtomicUsize,
    error: Mutex<Option<String>>,
}
impl Shared {
    fn enqueue(&self, bytes: Vec<u8>) {
        let len = bytes.len();
        charge(Category::SnapshotBuffer, len);
        let now = self.bytes.fetch_add(len, Ordering::Relaxed) + len;
        self.peak.fetch_max(now, Ordering::Relaxed);
        self.queue
            .lock()
            .expect("snapshot queue")
            .chunks
            .push_back(bytes);
        self.wake.notify_one();
    }
    fn complete(&self, success: bool) {
        let mut queue = self.queue.lock().expect("snapshot queue");
        if !success {
            for chunk in queue.chunks.drain(..) {
                self.bytes.fetch_sub(chunk.len(), Ordering::Relaxed);
                discharge(Category::SnapshotBuffer, chunk.len());
            }
        }
        queue.done = Some(success);
        self.wake.notify_one();
    }
}

pub struct StreamSink {
    shared: Arc<Shared>,
    pending: Vec<u8>,
    db: Option<u32>,
    limit: usize,
    completed: bool,
}
impl StreamSink {
    fn flush_pending(&mut self) {
        if !self.pending.is_empty() {
            self.shared.enqueue(std::mem::take(&mut self.pending));
        }
    }
    fn append(&mut self, payload: &[u8]) {
        self.pending
            .extend_from_slice(&(payload.len() as u64).to_le_bytes());
        self.pending.extend_from_slice(payload);
        if self.pending.len() >= CHUNK {
            self.flush_pending();
        }
    }
}
impl SnapshotSink for StreamSink {
    fn record(&mut self, record: Record) {
        if self.db != Some(record.db) {
            let mut select = vec![1];
            select.extend_from_slice(&record.db.to_le_bytes());
            self.append(&select);
            self.db = Some(record.db);
        }
        let mut payload = Vec::with_capacity(1 + 1 + 8 + 8 + record.key.len() + record.value.len());
        payload.push(2); // string record
        payload.push(u8::from(record.expire.is_some()));
        payload.extend_from_slice(&record.expire.unwrap_or_default().to_le_bytes());
        payload.extend_from_slice(&(record.key.len() as u64).to_le_bytes());
        payload.extend_from_slice(&(record.value.len() as u64).to_le_bytes());
        payload.extend_from_slice(&record.key);
        payload.extend_from_slice(&record.value);
        self.append(&payload);
    }
    fn backpressured(&self) -> bool {
        self.shared.bytes.load(Ordering::Relaxed) + self.pending.len() >= self.limit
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
    pub fn queued_bytes(&self) -> usize {
        self.shared.bytes.load(Ordering::Relaxed)
    }
    pub fn peak_bytes(&self) -> usize {
        self.shared.peak.load(Ordering::Relaxed)
    }
    pub fn wait(mut self) -> io::Result<()> {
        self.thread
            .take()
            .expect("writer thread")
            .join()
            .map_err(|_| io::Error::other("snapshot writer panicked"))??;
        if let Some(error) = self.shared.error.lock().expect("writer error").take() {
            return Err(io::Error::other(error));
        }
        Ok(())
    }
}

pub fn writer(
    path: impl AsRef<Path>,
    limit: usize,
) -> io::Result<(Box<dyn SnapshotSink>, StreamHandle)> {
    let path = path.as_ref().to_path_buf();
    let file = File::create(&path)?;
    let shared = Arc::new(Shared {
        queue: Mutex::new(Queue {
            chunks: VecDeque::new(),
            done: None,
        }),
        wake: Condvar::new(),
        bytes: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        error: Mutex::new(None),
    });
    let writer_shared = shared.clone();
    let thread = std::thread::Builder::new()
        .name("snapshot-writer".into())
        .spawn(move || write_loop(file, &path, &writer_shared))?;
    Ok((
        Box::new(StreamSink {
            shared: shared.clone(),
            pending: Vec::new(),
            db: None,
            limit,
            completed: false,
        }),
        StreamHandle {
            shared,
            thread: Some(thread),
        },
    ))
}
fn write_loop(file: File, path: &PathBuf, shared: &Shared) -> io::Result<()> {
    let mut output = BufWriter::new(file);
    let mut crc = crc64(0, MAGIC);
    output.write_all(MAGIC)?;
    loop {
        let (chunk, done) = {
            let mut queue = shared.queue.lock().expect("snapshot queue");
            while queue.chunks.is_empty() && queue.done.is_none() {
                queue = shared.wake.wait(queue).expect("snapshot queue");
            }
            (queue.chunks.pop_front(), queue.done)
        };
        if let Some(chunk) = chunk {
            let result = output.write_all(&chunk);
            if result.is_ok() {
                crc = crc64(crc, &chunk);
            }
            shared.bytes.fetch_sub(chunk.len(), Ordering::Relaxed);
            discharge(Category::SnapshotBuffer, chunk.len());
            if let Err(e) = result {
                *shared.error.lock().expect("writer error") = Some(e.to_string());
            }
            continue;
        }
        if let Some(success) = done {
            if success && shared.error.lock().expect("writer error").is_none() {
                output.write_all(&0u64.to_le_bytes())?;
                output.write_all(&crc64(crc, &0u64.to_le_bytes()).to_le_bytes())?;
                output.flush()?;
                return Ok(());
            }
            drop(output);
            remove_file(path)?;
            return Err(io::Error::other("snapshot aborted or write failed"));
        }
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
