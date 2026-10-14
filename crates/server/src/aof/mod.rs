// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
// BSD-3-Clause; see the repository NOTICE and LICENSE.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::{Client, Decoder, Server, TcpStream};
use resp::Command;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FsyncPolicy {
    Always,
    Everysec,
    No,
}

impl FsyncPolicy {
    pub(super) fn parse(value: &[u8]) -> Option<Self> {
        if value.eq_ignore_ascii_case(b"always") {
            Some(Self::Always)
        } else if value.eq_ignore_ascii_case(b"everysec") {
            Some(Self::Everysec)
        } else if value.eq_ignore_ascii_case(b"no") {
            Some(Self::No)
        } else {
            None
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::Always => 0,
            Self::Everysec => 1,
            Self::No => 2,
        }
    }
}

pub(super) struct Options {
    pub(super) dir: PathBuf,
    pub(super) dirname: String,
    pub(super) filename: String,
    pub(super) fsync: FsyncPolicy,
    pub(super) load_truncated: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            dir: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            dirname: "appendonlydir".into(),
            filename: "appendonly.aof".into(),
            fsync: FsyncPolicy::Everysec,
            load_truncated: true,
        }
    }
}

pub(super) struct Aof {
    file: File,
    buffer: Vec<u8>,
    selected_db: Option<u32>,
    size: u64,
    base_size: u64,
    prior_incr_size: u64,
    fsynced_size: Arc<AtomicU64>,
    requested_size: Arc<AtomicU64>,
    policy: Arc<AtomicU8>,
    pub(super) last_write_ok: bool,
}

impl Aof {
    pub(super) fn current_size(&self) -> u64 {
        self.base_size + self.prior_incr_size + self.size
    }
    pub(super) fn base_size(&self) -> u64 {
        self.base_size
    }
    pub(super) fn pending_len(&self) -> usize {
        self.buffer.len()
    }

    pub(super) fn set_policy(&mut self, policy: FsyncPolicy) {
        self.policy.store(policy.code(), Ordering::Release);
    }

    // port of valkey-9.1.2 aof.c:aofLoadManifestFromDisk
    // port of valkey-9.1.2 aof.c:aofOpenIfNeededOnServerStart
    pub(super) fn open(options: &Options, server: &mut Server) -> io::Result<Self> {
        for name in [&options.dirname, &options.filename] {
            if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "AOF name must be a basename",
                ));
            }
        }
        let directory = options.dir.join(&options.dirname);
        fs::create_dir_all(&directory)?;
        let manifest_path = directory.join(format!("{}.manifest", options.filename));
        let manifest = if manifest_path.exists() {
            Manifest::parse(&fs::read_to_string(&manifest_path)?)?
        } else {
            Manifest::default()
        };
        let manifest = if manifest.base.is_none() && manifest.incr.is_empty() {
            if options.dir.join(&options.filename).exists() {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "legacy single-file AOF upgrade is outside P0",
                ));
            }
            // Valkey creates an AOF-format BASE for an empty data set, then INCR.
            let base = format!("{}.1.base.aof", options.filename);
            let incr = format!("{}.1.incr.aof", options.filename);
            let base_file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(directory.join(&base))?;
            base_file.sync_all()?;
            let incr_file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(directory.join(&incr))?;
            incr_file.sync_all()?;
            let manifest = Manifest {
                base: Some(Entry {
                    name: base,
                    seq: 1,
                    kind: 'b',
                }),
                incr: vec![Entry {
                    name: incr,
                    seq: 1,
                    kind: 'i',
                }],
                history: Vec::new(),
            };
            persist_manifest(&directory, &options.filename, &manifest)?;
            manifest
        } else {
            load_files(&directory, &manifest, options.load_truncated, server)?;
            if manifest.incr.is_empty() {
                let mut manifest = manifest;
                let incr = format!("{}.1.incr.aof", options.filename);
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(directory.join(&incr))?;
                file.sync_all()?;
                manifest.incr.push(Entry {
                    name: incr,
                    seq: 1,
                    kind: 'i',
                });
                persist_manifest(&directory, &options.filename, &manifest)?;
                manifest
            } else {
                manifest
            }
        };
        let incr = manifest.incr.last().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "manifest has no INCR file")
        })?;
        let file = OpenOptions::new()
            .append(true)
            .open(directory.join(&incr.name))?;
        let size = file.metadata()?.len();
        let base_size = manifest.base.as_ref().map_or(Ok(0), |e| {
            fs::metadata(directory.join(&e.name)).map(|m| m.len())
        })?;
        let prior_incr_size = manifest.incr[..manifest.incr.len() - 1]
            .iter()
            .try_fold(0u64, |total, entry| {
                fs::metadata(directory.join(&entry.name)).map(|m| total + m.len())
            })?;
        let requested_size = Arc::new(AtomicU64::new(size));
        let fsynced_size = Arc::new(AtomicU64::new(size));
        let policy = Arc::new(AtomicU8::new(options.fsync.code()));
        spawn_everysec_fsync(
            file.try_clone()?,
            Arc::clone(&requested_size),
            Arc::clone(&fsynced_size),
            Arc::clone(&policy),
        );
        Ok(Self {
            file,
            buffer: Vec::new(),
            selected_db: None,
            size,
            base_size,
            prior_incr_size,
            requested_size,
            fsynced_size,
            policy,
            last_write_ok: true,
        })
    }

    // port of valkey-9.1.2 aof.c:feedAppendOnlyFile
    pub(super) fn feed(&mut self, db: Option<u32>, command: &[Vec<u8>]) {
        if let Some(db) = db
            && self.selected_db != Some(db)
        {
            cat_append_only_generic_command(
                &mut self.buffer,
                &[b"SELECT".to_vec(), db.to_string().into_bytes()],
            );
            self.selected_db = Some(db);
        }
        cat_append_only_generic_command(&mut self.buffer, command);
    }

    // port of valkey-9.1.2 aof.c:flushAppendOnlyFile
    pub(super) fn flush(&mut self) {
        if !self.buffer.is_empty() {
            let expected = self.buffer.len();
            let previous = self.size;
            let written = loop {
                match self.file.write(&self.buffer) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    other => break other,
                }
            };
            if !matches!(written, Ok(n) if n == expected) {
                match &written {
                    Ok(n) => eprintln!(
                        "Short write while writing to the AOF file: (nwritten={n}, expected={expected})"
                    ),
                    Err(e) => eprintln!("Error writing to the AOF file: {e}"),
                }
                if let Err(e) = self.file.set_len(previous) {
                    eprintln!(
                        "Could not remove short write from the append-only file. The server may refuse to load the AOF the next time it starts.  ftruncate: {e}"
                    );
                }
                self.last_write_ok = false;
                if self.policy.load(Ordering::Acquire) == FsyncPolicy::Always.code() {
                    eprintln!(
                        "Can't recover from AOF write error when the AOF fsync policy is 'always'. Exiting..."
                    );
                    std::process::exit(1);
                }
                return;
            }
            self.size += expected as u64;
            self.buffer.clear();
            self.last_write_ok = true;
            self.requested_size.store(self.size, Ordering::Release);
        }
        if self.policy.load(Ordering::Acquire) == FsyncPolicy::Always.code()
            && self.fsynced_size.load(Ordering::Acquire) < self.size
        {
            if let Err(e) = self.file.sync_data() {
                eprintln!(
                    "Can't persist AOF for fsync error when the AOF fsync policy is 'always': {e}. Exiting..."
                );
                std::process::exit(1);
            }
            self.fsynced_size.store(self.size, Ordering::Release);
        }
    }
}

// port of valkey-9.1.2 aof.c:catAppendOnlyGenericCommand
fn cat_append_only_generic_command(destination: &mut Vec<u8>, argv: &[Vec<u8>]) {
    destination.extend_from_slice(format!("*{}\r\n", argv.len()).as_bytes());
    for arg in argv {
        destination.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        destination.extend_from_slice(arg);
        destination.extend_from_slice(b"\r\n");
    }
}

// redesign of valkey-9.1.2 bio.c:bioProcessBackgroundJobs: one Rust thread
// syncs at one-second intervals; no fork/COW rewrite is used in P0.
fn spawn_everysec_fsync(
    file: File,
    requested: Arc<AtomicU64>,
    synced: Arc<AtomicU64>,
    policy: Arc<AtomicU8>,
) {
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(Duration::from_secs(1));
            if policy.load(Ordering::Acquire) == FsyncPolicy::Everysec.code() {
                let target = requested.load(Ordering::Acquire);
                if target > synced.load(Ordering::Acquire) {
                    if let Err(e) = file.sync_data() {
                        eprintln!("AOF background fsync error: {e}");
                        std::process::exit(1);
                    }
                    synced.store(target, Ordering::Release);
                }
            }
        }
    });
}

// port of valkey-9.1.2 aof.c:writeAofManifestFile
fn persist_manifest(directory: &Path, filename: &str, manifest: &Manifest) -> io::Result<()> {
    let temp = directory.join(format!("temp-{filename}.manifest"));
    let destination = directory.join(format!("{filename}.manifest"));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp)?;
    file.write_all(manifest.encode().as_bytes())?;
    file.sync_all()?;
    fs::rename(temp, destination)?;
    File::open(directory)?.sync_all()
}

// port of valkey-9.1.2 aof.c:loadAppendOnlyFiles
fn load_files(
    directory: &Path,
    manifest: &Manifest,
    truncate_tail: bool,
    server: &mut Server,
) -> io::Result<()> {
    let files: Vec<_> = manifest.base.iter().chain(&manifest.incr).collect();
    if files.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "AOF manifest has no files",
        ));
    }
    let listener = std::net::TcpListener::bind(("127.0.0.1", 16599))?;
    let fake = std::net::TcpStream::connect(listener.local_addr()?)?;
    let (_other, _) = listener.accept()?;
    fake.set_nonblocking(true)?;
    let now = Instant::now();
    let mut client = Client {
        socket: TcpStream::from_std(fake),
        decoder: Decoder::default(),
        db: 0,
        output: Vec::new(),
        written: 0,
        held: Vec::new(),
        id: 0,
        name: None,
        connected_at: now,
        last_interaction: now,
        resp: 2,
        lib_name: None,
        lib_ver: None,
        commands_processed: 0,
        last_command: Vec::new(),
        replica: false,
        close_after_reply: false,
        transaction: None,
    };
    let old_capture = server.capture_propagation;
    server.capture_propagation = false;
    for (index, entry) in files.iter().enumerate() {
        let truncated = load_single(directory, &entry.name, truncate_tail, server, &mut client)?;
        if truncated && index + 1 != files.len() {
            eprintln!("Fatal error: the truncated file is not the last file");
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated AOF file is not last",
            ));
        }
    }
    server.capture_propagation = old_capture;
    server.current_offset = 0;
    server.fsynced_offset = 0;
    server.last_propagated_db = None;
    Ok(())
}

fn bad_format(name: &str) -> io::Error {
    eprintln!(
        "Bad file format reading the append only file {name}: make a backup of your AOF file, then use ./valkey-check-aof --fix <filename.manifest>"
    );
    io::Error::new(io::ErrorKind::InvalidData, "Bad AOF format")
}

// port of valkey-9.1.2 aof.c:loadSingleAppendOnlyFile
fn load_single(
    directory: &Path,
    name: &str,
    truncate_tail: bool,
    server: &mut Server,
    client: &mut Client,
) -> io::Result<bool> {
    let path = directory.join(name);
    let file = OpenOptions::new().read(true).write(true).open(&path)?;
    let mut input = BufReader::new(file);
    if input.fill_buf()?.starts_with(b"REDIS") || input.fill_buf()?.starts_with(b"VALKEY") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "RDB preamble AOF is outside P0",
        ));
    }
    let mut valid = 0;
    let mut before_multi = 0;
    loop {
        let start = input.stream_position()?;
        let parsed = read_command(&mut input);
        if let Err(e) = &parsed
            && e.kind() != io::ErrorKind::UnexpectedEof
        {
            return if e.kind() == io::ErrorKind::InvalidData {
                Err(bad_format(name))
            } else {
                Err(io::Error::new(e.kind(), e.to_string()))
            };
        }
        match parsed {
            Ok(Some(argv)) => {
                if argv[0].eq_ignore_ascii_case(b"MULTI") {
                    before_multi = start;
                }
                let reply = server.execute(client, Command(argv));
                // aof.c:loadSingleAppendOnlyFile only fails on lookupCommand /
                // commandCheckExistence / commandCheckArity errors; replies of
                // executed handlers (e.g. "no such key") are ignored.
                if reply.starts_with(b"-ERR unknown command")
                    || reply.starts_with(b"-ERR wrong number of arguments")
                {
                    eprintln!(
                        "Error reading the append only file {name}, error: {}",
                        String::from_utf8_lossy(&reply)
                    );
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "AOF command failed",
                    ));
                }
                valid = input.stream_position()?;
            }
            Ok(None) if client.transaction.is_none() => return Ok(false),
            Ok(None) | Err(_) => {
                if client.transaction.is_some() {
                    eprintln!("Revert incomplete MULTI/EXEC transaction in AOF file {name}");
                    valid = before_multi;
                    client.transaction = None;
                }
                if !truncate_tail {
                    eprintln!(
                        "Unexpected end of file reading the append only file {name}. You can: 1) Make a backup of your AOF file, then use ./valkey-check-aof --fix <filename.manifest>. 2) Alternatively you can set the 'aof-load-truncated' configuration option to yes and restart the server."
                    );
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "AOF truncated",
                    ));
                }
                eprintln!("!!! Warning: short read while loading the AOF file {name}!!!");
                eprintln!("!!! Truncating the AOF {name} at offset {valid} !!!");
                input.get_ref().set_len(valid)?;
                eprintln!("AOF {name} loaded anyway because aof-load-truncated is enabled");
                return Ok(true);
            }
        }
    }
}

fn read_line<R: BufRead>(input: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    if input.read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    if !line.ends_with(b"\r\n") {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short AOF line",
        ));
    }
    line.truncate(line.len() - 2);
    Ok(Some(line))
}

fn number(line: &[u8], prefix: u8) -> io::Result<usize> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid AOF count");
    if line.first() != Some(&prefix) {
        return Err(invalid());
    }
    std::str::from_utf8(&line[1..])
        .map_err(|_| invalid())?
        .parse::<usize>()
        .map_err(|_| invalid())
}

// port of valkey-9.1.2 aof.c:loadSingleAppendOnlyFile
fn read_command<R: BufRead>(input: &mut R) -> io::Result<Option<Vec<Vec<u8>>>> {
    let count = loop {
        let Some(line) = read_line(input)? else {
            return Ok(None);
        };
        if line.starts_with(b"#") {
            continue;
        }
        let count = number(&line, b'*')?;
        if count == 0 || count > 1_000_000 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid AOF argc",
            ));
        }
        break count;
    };
    let mut argv = Vec::with_capacity(count);
    for _ in 0..count {
        let line =
            read_line(input)?.ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let len = number(&line, b'$')?;
        if len > 512 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "AOF bulk too large",
            ));
        }
        let mut arg = vec![0; len];
        input.read_exact(&mut arg)?;
        let mut terminator = [0; 2];
        input.read_exact(&mut terminator)?;
        if terminator != *b"\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid AOF CRLF",
            ));
        }
        argv.push(arg);
    }
    Ok(Some(argv))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    name: String,
    seq: u64,
    kind: char,
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Manifest {
    base: Option<Entry>,
    history: Vec<Entry>,
    incr: Vec<Entry>,
}

impl Manifest {
    // port of valkey-9.1.2 aof.c:getAofManifestAsString
    fn encode(&self) -> String {
        let mut output = String::new();
        for entry in self.base.iter().chain(&self.history).chain(&self.incr) {
            let name = manifest_name_repr(&entry.name);
            output.push_str(&format!(
                "file {} seq {} type {}\n",
                name, entry.seq, entry.kind
            ));
        }
        output
    }

    // port of valkey-9.1.2 aof.c:aofLoadManifestFromFile
    fn parse(input: &str) -> io::Result<Self> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid AOF manifest file format",
            )
        };
        if input.is_empty() {
            return Err(invalid());
        }
        let mut manifest = Self::default();
        let mut max_incr = 0;
        for line in input.lines() {
            if line.starts_with('#') {
                continue;
            }
            if line.len() > 1024 {
                return Err(invalid());
            }
            let fields = manifest_words(line).ok_or_else(invalid)?;
            if fields.len() < 6 || fields.len() % 2 != 0 {
                return Err(invalid());
            }
            let mut name = None;
            let mut seq = None;
            let mut kind = None;
            for pair in fields.as_chunks::<2>().0 {
                if pair[0].eq_ignore_ascii_case("file") {
                    if pair[1].is_empty()
                        || pair[1] == "."
                        || pair[1] == ".."
                        || pair[1].contains(['/', '\\'])
                    {
                        return Err(invalid());
                    }
                    name = Some(pair[1].clone());
                } else if pair[0].eq_ignore_ascii_case("seq") {
                    seq = pair[1].parse::<u64>().ok().filter(|n| *n > 0);
                } else if pair[0].eq_ignore_ascii_case("type") {
                    kind = pair[1].chars().next();
                }
            }
            let entry = Entry {
                name: name.ok_or_else(invalid)?,
                seq: seq.ok_or_else(invalid)?,
                kind: kind.ok_or_else(invalid)?,
            };
            match entry.kind {
                'b' if manifest.base.is_none() => manifest.base = Some(entry),
                'h' => manifest.history.push(entry),
                'i' if entry.seq > max_incr => {
                    max_incr = entry.seq;
                    manifest.incr.push(entry);
                }
                _ => return Err(invalid()),
            }
        }
        Ok(manifest)
    }
}

// port of valkey-9.1.2 sds.c:sdsneedsrepr
// port of valkey-9.1.2 sds.c:sdscatrepr
fn manifest_name_repr(name: &str) -> String {
    if !name
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control() || ch == '"' || ch == '\\')
    {
        return name.to_owned();
    }
    let mut repr = String::from("\"");
    for ch in name.chars() {
        match ch {
            '\\' => repr.push_str("\\\\"),
            '"' => repr.push_str("\\\""),
            '\n' => repr.push_str("\\n"),
            '\r' => repr.push_str("\\r"),
            '\t' => repr.push_str("\\t"),
            other if other.is_control() => repr.push_str(&format!("\\x{:02x}", other as u32)),
            other => repr.push(other),
        }
    }
    repr.push('"');
    repr
}

// port of valkey-9.1.2 sds.c:sdssplitargs
fn manifest_words(line: &str) -> Option<Vec<String>> {
    let bytes = line.as_bytes();
    let mut words = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        while bytes.get(index).is_some_and(u8::is_ascii_whitespace) {
            index += 1;
        }
        if index == bytes.len() {
            break;
        }
        let mut token = Vec::new();
        let mut quoted = false;
        let mut quote_closed = false;
        while index < bytes.len() {
            let byte = bytes[index];
            if !quoted && byte.is_ascii_whitespace() {
                break;
            }
            if byte == b'"' {
                if quoted {
                    quoted = false;
                    quote_closed = true;
                } else if !quote_closed {
                    quoted = true;
                } else {
                    return None;
                }
                index += 1;
                continue;
            }
            if quote_closed {
                return None;
            }
            if quoted && byte == b'\\' {
                index += 1;
                let escaped = *bytes.get(index)?;
                match escaped {
                    b'n' => token.push(b'\n'),
                    b'r' => token.push(b'\r'),
                    b't' => token.push(b'\t'),
                    b'b' => token.push(8),
                    b'a' => token.push(7),
                    b'x' => {
                        let pair = bytes.get(index + 1..index + 3)?;
                        let hex = std::str::from_utf8(pair).ok()?;
                        token.push(u8::from_str_radix(hex, 16).ok()?);
                        index += 2;
                    }
                    other => token.push(other),
                }
            } else {
                token.push(byte);
            }
            index += 1;
        }
        if quoted {
            return None;
        }
        words.push(String::from_utf8(token).ok()?);
    }
    Some(words)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::array;
    use std::sync::atomic::AtomicUsize;
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    fn options() -> Options {
        Options {
            dir: PathBuf::from(std::env::var("CARGO_TARGET_DIR").unwrap())
                .join("aof-tests")
                .join(format!(
                    "{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                )),
            fsync: FsyncPolicy::Always,
            ..Options::default()
        }
    }

    #[test]
    fn manifest_roundtrips_base_history_and_incr_in_valkey_order() {
        let manifest = Manifest {
            base: Some(Entry {
                name: "appendonly.aof.2.base.aof".into(),
                seq: 2,
                kind: 'b',
            }),
            history: vec![Entry {
                name: "appendonly.aof.1.incr.aof".into(),
                seq: 1,
                kind: 'h',
            }],
            incr: vec![Entry {
                name: "appendonly.aof.2.incr.aof".into(),
                seq: 2,
                kind: 'i',
            }],
        };
        let expected = "file appendonly.aof.2.base.aof seq 2 type b\nfile appendonly.aof.1.incr.aof seq 1 type h\nfile appendonly.aof.2.incr.aof seq 2 type i\n";
        assert_eq!(manifest.encode(), expected);
        assert_eq!(Manifest::parse(expected).unwrap(), manifest);
    }

    #[test]
    fn manifest_rejects_non_monotonic_increments_and_paths() {
        assert!(Manifest::parse("file x seq 2 type i\nfile y seq 1 type i\n").is_err());
        assert!(Manifest::parse("file ../x seq 1 type i\n").is_err());
    }

    #[test]
    fn manifest_quotes_filename_with_spaces() {
        let manifest = Manifest {
            base: Some(Entry {
                name: "append only.1.base.aof".into(),
                seq: 1,
                kind: 'b',
            }),
            ..Manifest::default()
        };
        let text = "file \"append only.1.base.aof\" seq 1 type b\n";
        assert_eq!(manifest.encode(), text);
        assert_eq!(Manifest::parse(text).unwrap(), manifest);
    }

    #[test]
    fn empty_start_creates_base_manifest_and_append_only_increment() {
        let options = options();
        let mut server = Server::new();
        let mut aof = Aof::open(&options, &mut server).unwrap();
        let directory = options.dir.join(&options.dirname);
        assert_eq!(
            fs::read_to_string(directory.join("appendonly.aof.manifest")).unwrap(),
            "file appendonly.aof.1.base.aof seq 1 type b\nfile appendonly.aof.1.incr.aof seq 1 type i\n"
        );
        aof.feed(Some(1), &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
        assert_eq!(aof.current_size(), 0);
        assert!(aof.pending_len() > 0);
        aof.flush();
        let increment = fs::read(directory.join("appendonly.aof.1.incr.aof")).unwrap();
        assert_eq!(aof.current_size(), increment.len() as u64);
        assert_eq!(
            increment,
            [
                array(&[b"SELECT".to_vec(), b"1".to_vec()]),
                array(&[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()])
            ]
            .concat()
        );
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn handler_error_replies_do_not_fail_loading() {
        let options = options();
        let mut writer = Server::new();
        let mut aof = Aof::open(&options, &mut writer).unwrap();
        aof.feed(
            Some(0),
            &[b"RENAME".to_vec(), b"nokey".to_vec(), b"x".to_vec()],
        );
        aof.feed(Some(0), &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
        aof.flush();
        drop(aof);
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert_eq!(restored.store.db(0).unwrap().get(b"k"), Some(b"v".to_vec()));
        fs::remove_dir_all(options.dir).unwrap();
    }

    #[test]
    fn truncated_increment_replays_valid_commands_and_logs_tail() {
        let options = options();
        let mut writer = Server::new();
        let mut aof = Aof::open(&options, &mut writer).unwrap();
        aof.feed(Some(2), &[b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
        aof.flush();
        drop(aof);
        let path = options
            .dir
            .join(&options.dirname)
            .join("appendonly.aof.1.incr.aof");
        let before = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$")
            .unwrap();
        let mut restored = Server::new();
        let _aof = Aof::open(&options, &mut restored).unwrap();
        assert_eq!(restored.store.db(2).unwrap().get(b"k"), Some(b"v".to_vec()));
        assert_eq!(fs::metadata(&path).unwrap().len(), before);
        fs::remove_dir_all(options.dir).unwrap();
    }
}
