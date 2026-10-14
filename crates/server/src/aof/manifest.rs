// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
// BSD-3-Clause; see the repository NOTICE and LICENSE.

use std::fmt;

const MANIFEST_MAX_LINE: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Entry {
    pub(super) name: String,
    pub(super) seq: u64,
    pub(super) kind: char,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct Manifest {
    pub(super) base: Option<Entry>,
    pub(super) history: Vec<Entry>,
    pub(super) incr: Vec<Entry>,
}

/// A manifest load failure: aof.c logs it as a FATAL block and exits.
#[derive(Debug)]
pub(super) struct ManifestError {
    pub(super) message: &'static str,
    pub(super) line: Option<(usize, String)>,
}

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message)
    }
}

impl ManifestError {
    /// Log exactly the lines aofLoadManifestFromFile logs at its loaderr label.
    pub(super) fn log(&self) {
        eprintln!("\n*** FATAL AOF MANIFEST FILE ERROR ***\n");
        if let Some((number, line)) = &self.line {
            eprintln!("Reading the manifest file, at line {number}\n");
            eprintln!(">>> '{line}'\n");
        }
        eprintln!("{}\n", self.message);
    }
}

fn atoll(text: &str) -> i64 {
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
    sign * digits[..end].parse::<i64>().unwrap_or(0)
}

impl Manifest {
    // port of valkey-9.1.2 aof.c:getAofManifestAsString
    // port of valkey-9.1.2 aof.c:aofInfoFormat
    pub(super) fn encode(&self) -> String {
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
    pub(super) fn parse(input: &str) -> Result<Self, ManifestError> {
        let mut manifest = Self::default();
        let mut max_seq = 0i64;
        let mut line_number = 0usize;
        for raw in input.split_inclusive('\n') {
            line_number += 1;
            // Skip comments lines
            if raw.starts_with('#') {
                continue;
            }
            let fail = |message: &'static str, line: Option<&str>| ManifestError {
                message,
                line: line.map(|l| (line_number, l.to_owned())),
            };
            if raw.len() > MANIFEST_MAX_LINE || !raw.ends_with('\n') {
                return Err(fail("The AOF manifest file contains too long line", None));
            }
            let line = raw.trim_matches([' ', '\t', '\r', '\n']);
            if line.is_empty() {
                return Err(fail("Invalid AOF manifest file format", Some(line)));
            }
            let fields = match manifest_words(line) {
                Some(fields) if fields.len() >= 6 && fields.len() % 2 == 0 => fields,
                _ => return Err(fail("Invalid AOF manifest file format", Some(line))),
            };
            let (mut name, mut seq, mut kind) = (None, 0i64, None);
            for pair in fields.as_chunks::<2>().0 {
                if pair[0].eq_ignore_ascii_case("file") {
                    if pair[1].is_empty()
                        || pair[1] == "."
                        || pair[1] == ".."
                        || pair[1].contains(['/', '\\'])
                    {
                        return Err(fail("File can't be a path, just a filename", Some(line)));
                    }
                    name = Some(pair[1].clone());
                } else if pair[0].eq_ignore_ascii_case("seq") {
                    seq = atoll(&pair[1]);
                } else if pair[0].eq_ignore_ascii_case("type") {
                    kind = pair[1].chars().next();
                }
            }
            let (Some(name), Some(kind), true) = (name, kind, seq != 0) else {
                return Err(fail("Invalid AOF manifest file format", Some(line)));
            };
            let entry = Entry {
                name,
                seq: seq as u64,
                kind,
            };
            match entry.kind {
                'b' => {
                    if manifest.base.is_some() {
                        return Err(fail("Found duplicate base file information", Some(line)));
                    }
                    manifest.base = Some(entry);
                }
                'h' => manifest.history.push(entry),
                'i' => {
                    if seq <= max_seq {
                        return Err(fail("Found a non-monotonic sequence number", Some(line)));
                    }
                    max_seq = seq;
                    manifest.incr.push(entry);
                }
                _ => return Err(fail("Unknown AOF file type", Some(line))),
            }
        }
        if line_number == 0 {
            return Err(ManifestError {
                message: "Found an empty AOF manifest",
                line: None,
            });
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
