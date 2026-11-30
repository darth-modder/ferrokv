// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
// BSD-3-Clause; see the repository NOTICE and LICENSE.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::time::Instant;

use super::arity::{COMMANDS, SUBCOMMANDS};
use super::manifest::Manifest;
use crate::{Client, Decoder, Server};
use resp::Command;

/// Mirrors aof.h AOF_OK / AOF_NOT_EXIST / AOF_EMPTY / AOF_OPEN_ERR /
/// AOF_FAILED / AOF_TRUNCATED.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Load {
    Ok,
    NotExist,
    Empty,
    OpenErr,
    Failed,
    Truncated,
}

const AOF_ANNOTATION_LINE_MAX_LEN: usize = 1024;
/// Commands between `pending()` checks in the synchronous AOF replay. A
/// pending signal aborts the rest of the load, as Valkey's `whileBlockedCron`
/// loading branch does; 1024 commands is negligible next to replaying one.
const SIGNAL_CHECK_INTERVAL: usize = 1024;

pub(super) fn strerror(error: &io::Error) -> String {
    let text = error.to_string();
    match text.find(" (os error") {
        Some(index) => text[..index].to_owned(),
        None => text,
    }
}

// port of valkey-9.1.2 aof.c:createAOFClient
// The AOF replay client has no network connection. Socket operations are only
// performed by the event loop, which never stores this synthetic client.
pub(super) fn create_aof_client() -> io::Result<Client> {
    let now = super::super::unix_ms() / 1000;
    Ok(Client {
        socket: None,
        decoder: Decoder::default(),
        db: 0,
        output: Vec::new(),
        written: 0,
        held: Vec::new(),
        id: u64::MAX, // CLIENT_ID_AOF
        name: None,
        connected_at: now,
        last_interaction: now,
        resp: 2,
        lib_name: None,
        lib_ver: None,
        commands_processed: 0,
        last_command: "",
        replica: false,
        close_after_reply: false,
        transaction: None,
        transaction_dirty: false,
        multi_state: false,
        mstate_flags: 0,
        is_local: false,
        blocking: crate::blocked::ClientBlocking::for_internal_client(),
    })
}

/// A stdio FILE* look-alike: fgets/fread with an EOF indicator and a byte
/// position, so the loader can tell a real EOF from a malformed line the way
/// feof(fp) does in loadSingleAppendOnlyFile.
struct Fp {
    inner: BufReader<File>,
    pos: u64,
    eof: bool,
}

impl Fp {
    fn new(file: File) -> Self {
        Self {
            inner: BufReader::with_capacity(1 << 16, file),
            pos: 0,
            eof: false,
        }
    }

    /// fgets(buf, size, fp): at most size-1 bytes, through the first '\n'.
    /// Returns None when nothing could be read (EOF set).
    fn fgets(&mut self, size: usize) -> io::Result<Option<Vec<u8>>> {
        let mut line = Vec::new();
        while line.len() + 1 < size {
            let chunk = self.inner.fill_buf()?;
            if chunk.is_empty() {
                self.eof = true;
                break;
            }
            let room = size - 1 - line.len();
            let window = &chunk[..chunk.len().min(room)];
            let (take, done) = match window.iter().position(|b| *b == b'\n') {
                Some(index) => (index + 1, true),
                None => (window.len(), false),
            };
            line.extend_from_slice(&window[..take]);
            self.inner.consume(take);
            self.pos += take as u64;
            if done {
                break;
            }
        }
        Ok(if line.is_empty() { None } else { Some(line) })
    }

    /// fread(buf, len, 1, fp): None on a short read (EOF set, bytes consumed).
    fn fread(&mut self, len: u64) -> io::Result<Option<Vec<u8>>> {
        let mut data = Vec::new();
        (&mut self.inner).take(len).read_to_end(&mut data)?;
        self.pos += data.len() as u64;
        if (data.len() as u64) < len {
            self.eof = true;
            return Ok(None);
        }
        Ok(Some(data))
    }

    fn rewind(&mut self) -> io::Result<()> {
        self.inner.seek(SeekFrom::Start(0))?;
        self.pos = 0;
        self.eof = false;
        Ok(())
    }
}

fn atoi(bytes: &[u8]) -> i32 {
    let text = String::from_utf8_lossy(bytes);
    let trimmed = text.trim_start();
    let (sign, digits) = match trimmed.as_bytes().first() {
        Some(b'-') => (-1i64, &trimmed[1..]),
        Some(b'+') => (1, &trimmed[1..]),
        _ => (1, trimmed),
    };
    let end = digits
        .bytes()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(digits.len());
    let value = digits[..end].parse::<i64>().unwrap_or(0);
    (sign * value).clamp(i32::MIN as i64, i32::MAX as i64) as i32
}

fn strtol(bytes: &[u8]) -> i64 {
    let text = String::from_utf8_lossy(bytes);
    let trimmed = text.trim_start();
    let (sign, digits) = match trimmed.as_bytes().first() {
        Some(b'-') => (-1i128, &trimmed[1..]),
        Some(b'+') => (1, &trimmed[1..]),
        _ => (1, trimmed),
    };
    let end = digits
        .bytes()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(digits.len());
    let value = digits[..end].parse::<i128>().unwrap_or(0);
    (sign * value).clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Verb {
    Multi,
    Exec,
    Other,
}

// port of valkey-9.1.2 server.c:lookupCommand
// port of valkey-9.1.2 server.c:commandCheckExistence
// port of valkey-9.1.2 server.c:commandCheckArity
fn check_command(argv: &[Vec<u8>]) -> Result<(Verb, bool), String> {
    let name = String::from_utf8_lossy(&argv[0]).to_ascii_lowercase();
    let Some((_, arity, base_write)) = COMMANDS.iter().find(|(n, _, _)| *n == name) else {
        let mut message = format!(
            "unknown command '{}', with args beginning with: ",
            String::from_utf8_lossy(&argv[0])
                .chars()
                .take(128)
                .collect::<String>()
        );
        let mut used = 0;
        for arg in &argv[1..] {
            if used >= 128 {
                break;
            }
            message.push_str(&format!("'{}' ", String::from_utf8_lossy(arg)));
            used += arg.len();
        }
        return Err(message);
    };
    let (full_name, arity, write) =
        if SUBCOMMANDS.iter().any(|(c, _, _, _)| *c == name) && argv.len() >= 2 {
            let sub = String::from_utf8_lossy(&argv[1]).to_ascii_lowercase();
            match SUBCOMMANDS
                .iter()
                .find(|(c, s, _, _)| *c == name && *s == sub)
            {
                Some((c, s, arity, write)) => (format!("{c}|{s}"), *arity, *write),
                None => {
                    return Err(format!(
                        "unknown subcommand '{}'. Try {} HELP.",
                        String::from_utf8_lossy(&argv[1])
                            .chars()
                            .take(128)
                            .collect::<String>(),
                        name.to_ascii_uppercase()
                    ));
                }
            }
        } else {
            (name.clone(), *arity, *base_write)
        };
    let argc = argv.len() as i32;
    if (arity > 0 && arity != argc) || argc < -arity {
        return Err(format!(
            "wrong number of arguments for '{full_name}' command"
        ));
    }
    let verb = match name.as_str() {
        "multi" => Verb::Multi,
        "exec" => Verb::Exec,
        _ => Verb::Other,
    };
    Ok((verb, write))
}

/// (verb, is_write) when the command exists and its arity is valid.
pub(super) fn lookup(argv: &[Vec<u8>]) -> Option<(Verb, bool)> {
    check_command(argv).ok()
}

pub(super) fn command_is_write(full_name: &str) -> bool {
    if let Some((command, subcommand)) = full_name.split_once('|') {
        return SUBCOMMANDS
            .iter()
            .find(|(name, sub, _, _)| *name == command && *sub == subcommand)
            .is_some_and(|(_, _, _, is_write)| *is_write);
    }
    if let Some((_, _, is_write)) = COMMANDS.iter().find(|(name, _, _)| *name == full_name) {
        return *is_write;
    }
    false
}

enum Stop {
    /// `goto readerr`
    ReadErr,
    /// `goto fmterr`
    FmtErr,
    /// `goto cleanup` with ret already decided
    Ret(Load),
}

// port of valkey-9.1.2 aof.c:loadSingleAppendOnlyFile
pub(super) fn load_single(
    directory: &Path,
    filename: &str,
    load_truncated: bool,
    server: &mut Server,
) -> Load {
    let path = directory.join(filename);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) => {
            if fs::metadata(&path).is_ok() || error.kind() != io::ErrorKind::NotFound {
                eprintln!(
                    "Fatal error: can't open the append log file {filename} for reading: {}",
                    strerror(&error)
                );
                return Load::OpenErr;
            }
            eprintln!(
                "The append log file {filename} doesn't exist: {}",
                strerror(&error)
            );
            return Load::NotExist;
        }
    };
    if file.metadata().is_ok_and(|m| m.len() == 0) {
        return Load::Empty;
    }
    let mut fp = Fp::new(file);
    let mut client = match create_aof_client() {
        Ok(client) => client,
        Err(error) => {
            eprintln!("Fatal error: can't create the AOF client: {error}");
            return Load::Failed;
        }
    };

    let mut valid_up_to: u64 = 0;
    let mut valid_before_multi: u64 = 0;
    // Check if the AOF file is in RDB format.
    let sig = fp.fread(6);
    let is_rdb = matches!(&sig, Ok(Some(sig)) if sig == b"REDIS0" || sig == b"VALKEY");
    if is_rdb {
        eprintln!(
            "Error reading the RDB base file {filename}, AOF loading aborted (RDB-format AOF bases are outside P0; use aof-use-rdb-preamble no)"
        );
        return Load::Failed;
    }
    if fp.rewind().is_err() {
        return Load::Failed;
    }

    let outcome = (|| -> Result<(), Stop> {
        let mut commands_since_signal_check = 0usize;
        loop {
            // fgets(buf, sizeof(buf), fp)
            let line = match fp.fgets(AOF_ANNOTATION_LINE_MAX_LEN) {
                Ok(Some(line)) => line,
                Ok(None) if fp.eof => break,
                _ => return Err(Stop::ReadErr),
            };
            if line[0] == b'#' {
                continue; // Skip annotations
            }
            if line[0] != b'*' {
                return Err(Stop::FmtErr);
            }
            if line.len() < 2 {
                // buf[1] == '\0'
                return Err(Stop::ReadErr);
            }
            let argc = atoi(&line[1..]);
            if argc < 1 {
                return Err(Stop::FmtErr);
            }
            // Load the next command in the AOF as our fake client argv. The
            // vector grows as arguments arrive, so a lying header cannot force
            // a huge allocation up front.
            let mut argv: Vec<Vec<u8>> = Vec::new();
            for _ in 0..argc {
                let header = match fp.fgets(AOF_ANNOTATION_LINE_MAX_LEN) {
                    Ok(Some(header)) => header,
                    _ => return Err(Stop::ReadErr),
                };
                if header[0] != b'$' {
                    return Err(Stop::FmtErr);
                }
                let len = strtol(&header[1..]);
                if len < 0 {
                    // sdsnewlen() of a huge size aborts in Valkey; a clean
                    // fatal error is the closest safe equivalent.
                    return Err(Stop::FmtErr);
                }
                let arg = if len == 0 {
                    Vec::new()
                } else {
                    match fp.fread(len as u64) {
                        Ok(Some(arg)) => arg,
                        _ => return Err(Stop::ReadErr),
                    }
                };
                // Discard CRLF.
                match fp.fread(2) {
                    Ok(Some(_)) => {}
                    _ => return Err(Stop::ReadErr),
                }
                argv.push(arg);
            }

            // Command lookup
            let verb = match check_command(&argv) {
                Ok((verb, _)) => verb,
                Err(message) => {
                    eprintln!("Error reading the append only file {filename}, error: {message}");
                    return Err(Stop::Ret(Load::Failed));
                }
            };
            if verb == Verb::Multi {
                valid_before_multi = valid_up_to;
            }
            // Run the command in the context of a fake client. Replies of
            // executed handlers (e.g. "no such key") are ignored, as in C.
            let _ = server.process_command(&mut client, Command(argv));
            if load_truncated {
                valid_up_to = fp.pos;
            }
            commands_since_signal_check += 1;
            if commands_since_signal_check >= SIGNAL_CHECK_INTERVAL {
                commands_since_signal_check = 0;
                if platform::signals::pending() != 0 {
                    // Stop replaying; the caller records the loading NOSAVE
                    // latch and the event loop exits without saving.
                    return Err(Stop::Ret(Load::Ok));
                }
            }
        }
        // This point can only be reached when EOF is reached without errors.
        // If the client is in the middle of a MULTI/EXEC, handle it as it was
        // a short read, even if technically the protocol is correct.
        if client.transaction.is_some() {
            return Err(Stop::ReadErr);
        }
        Ok(())
    })();

    match outcome {
        Ok(()) => return Load::Ok,
        Err(Stop::Ret(r)) => return r,
        Err(Stop::FmtErr) => {
            eprintln!(
                "Bad file format reading the append only file {filename}: make a backup of your AOF file, then use ./valkey-check-aof --fix <filename.manifest>"
            );
            return Load::Failed;
        }
        Err(Stop::ReadErr) => {
            // Read error. If feof(fp) is true, fall through to unexpected EOF.
            if !fp.eof {
                eprintln!("Unrecoverable error reading the append only file {filename}");
                return Load::Failed;
            }
        }
    }

    // uxeof: Unexpected AOF end of file.
    if client.transaction.is_some() {
        eprintln!("Revert incomplete MULTI/EXEC transaction in AOF file {filename}");
        valid_up_to = valid_before_multi;
    }
    if load_truncated {
        eprintln!("!!! Warning: short read while loading the AOF file {filename}!!!");
        eprintln!("!!! Truncating the AOF {filename} at offset {valid_up_to} !!!");
        let truncated = OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|f| f.set_len(valid_up_to));
        match truncated {
            Ok(()) => {
                eprintln!("AOF {filename} loaded anyway because aof-load-truncated is enabled");
                return Load::Truncated;
            }
            Err(error) => eprintln!(
                "Error truncating the AOF file {filename}: {}",
                strerror(&error)
            ),
        }
    }
    eprintln!(
        "Unexpected end of file reading the append only file {filename}. You can: 1) Make a backup of your AOF file, then use ./valkey-check-aof --fix <filename.manifest>. 2) Alternatively you can set the 'aof-load-truncated' configuration option to yes and restart the server."
    );
    Load::Failed
}

// port of valkey-9.1.2 aof.c:getAppendOnlyFileSize
fn append_only_file_size(directory: &Path, filename: &str) -> (u64, Load) {
    match fs::metadata(directory.join(filename)) {
        Ok(meta) => (meta.len(), Load::Ok),
        Err(error) => {
            eprintln!(
                "Unable to obtain the AOF file {filename} length. stat: {}",
                strerror(&error)
            );
            let status = if error.kind() == io::ErrorKind::NotFound {
                Load::NotExist
            } else {
                Load::OpenErr
            };
            (0, status)
        }
    }
}

// port of valkey-9.1.2 aof.c:loadAppendOnlyFiles
pub(super) fn load_append_only_files(
    directory: &Path,
    manifest: &Manifest,
    load_truncated: bool,
    server: &mut Server,
) -> Load {
    if manifest.base.is_none() && manifest.incr.is_empty() {
        return Load::NotExist;
    }
    let files: Vec<(&str, bool)> = manifest
        .base
        .iter()
        .map(|e| (e.name.as_str(), true))
        .chain(manifest.incr.iter().map(|e| (e.name.as_str(), false)))
        .collect();
    // getBaseAndIncrAppendOnlyFilesSize
    let mut total_size = 0;
    for (name, _) in &files {
        let (size, status) = append_only_file_size(directory, name);
        if status != Load::Ok {
            // If an AOF exists in the manifest but not on the disk, we
            // consider this to be a fatal error.
            return if status == Load::NotExist {
                Load::Failed
            } else {
                status
            };
        }
        total_size += size;
    }
    if total_size == 0 {
        return Load::Empty;
    }

    // startLoading: no expiry, no AOF feed while the files are replayed. The
    // command counters are restored afterwards because the C loader calls
    // cmd->proc directly instead of call().
    let old_capture = server.capture_propagation;
    server.capture_propagation = false;
    server.loading = true;
    let saved = server.save_stats();

    let mut ret = Load::Ok;
    for (index, (name, is_base)) in files.iter().enumerate() {
        let last_file = index + 1 == files.len();
        let started = Instant::now();
        ret = load_single(directory, name, load_truncated, server);
        // A pending signal stopped the replay inside `load_single`; do not
        // start the next file.
        let signal_stopped = platform::signals::pending() != 0;
        if ret == Load::Ok || (ret == Load::Truncated && last_file) {
            eprintln!(
                "DB loaded from {} file {name}: {:.3} seconds",
                if *is_base { "base" } else { "incr" },
                started.elapsed().as_secs_f32()
            );
        }
        // We know that (at least) one of the AOF files has data (total_size >
        // 0), so an empty incr AOF file doesn't count as AOF_EMPTY.
        if ret == Load::Empty && !*is_base {
            ret = Load::Ok;
        }
        // If the truncated file is not the last file, we consider this to be a
        // fatal error.
        if ret == Load::Truncated && !last_file {
            ret = Load::Failed;
            eprintln!("Fatal error: the truncated file is not the last file");
        }
        if signal_stopped || ret == Load::OpenErr || ret == Load::Failed {
            break;
        }
    }

    // server.c:serverCron's loading branch: a signal that arrived while the
    // AOF was loading shuts down with SHUTDOWN_NOSAVE. The load is synchronous,
    // so remember it here for the event loop that consumes the latch next
    // (same as the RDB loader).
    if platform::signals::pending() != 0 {
        server.signal_during_load = true;
    }

    // stopLoading
    server.loading = false;
    server.restore_stats(saved);
    server.capture_propagation = old_capture;
    server.last_propagated_db = None;
    ret
}
