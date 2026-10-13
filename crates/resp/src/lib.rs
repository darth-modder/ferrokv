#![forbid(unsafe_code)]

//! Incremental RESP2/RESP3 decoding, Valkey inline command parsing, and reply encoding.
//!
//! [`Decoder`] retains incomplete input across calls. Its default wire limits follow
//! Valkey 9.1.2: 64 KiB line/count strings, 512 MiB bulk strings, a 1 GiB query
//! buffer, and unauthenticated caps. See [`Limits`] for the source locations.

use std::fmt;

const INLINE_LIMIT: usize = 64 * 1024;
const DEFAULT_BULK_LIMIT: usize = 512 * 1024 * 1024;
const DEFAULT_QUERY_LIMIT: usize = 1024 * 1024 * 1024;
const UNAUTHENTICATED_QUERY_LIMIT: usize = 1024 * 1024;
const UNAUTHENTICATED_BULK_LIMIT: usize = 16 * 1024;
const UNAUTHENTICATED_ARGC_LIMIT: usize = 10;

/// Wire and per-client limits. Defaults match Valkey 9.1.2.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// Valkey `proto-max-bulk-len`, default 512 MiB (`src/config.c:3461`).
    pub max_bulk_len: usize,
    /// Valkey `client-query-buffer-limit`, default 1 GiB (`src/config.c:3482`).
    pub max_query_buffer_len: usize,
    /// Whether the connection has not authenticated yet.
    pub unauthenticated: bool,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bulk_len: DEFAULT_BULK_LIMIT,
            max_query_buffer_len: DEFAULT_QUERY_LIMIT,
            unauthenticated: false,
        }
    }
}

impl Limits {
    /// Limits used before authentication, matching Valkey's unauthenticated parser caps.
    pub fn unauthenticated() -> Self {
        Self {
            unauthenticated: true,
            ..Self::default()
        }
    }
}

/// RESP value understood by the decoder and encoder.
#[derive(Clone, Debug, PartialEq)]
pub enum Frame {
    SimpleString(Vec<u8>),
    SimpleError(Vec<u8>),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Option<Vec<Frame>>),
    Boolean(bool),
    Double(Vec<u8>),
    BigNumber(Vec<u8>),
    BlobError(Vec<u8>),
    Verbatim {
        format: [u8; 3],
        data: Vec<u8>,
    },
    Map(Vec<(Frame, Frame)>),
    Set(Vec<Frame>),
    Push(Vec<Frame>),
    Attribute {
        pairs: Vec<(Frame, Frame)>,
        data: Box<Frame>,
    },
    Null,
}

/// A command parsed from either RESP arrays or Valkey's inline syntax.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command(pub Vec<Vec<u8>>);

impl Command {
    /// Borrow command arguments as byte strings.
    pub fn args(&self) -> &[Vec<u8>] {
        &self.0
    }

    /// Consume the command and return its arguments.
    pub fn into_args(self) -> Vec<Vec<u8>> {
        self.0
    }
}

/// A protocol error. `wire_message` is the exact Valkey error text for the
/// corresponding RESP command-parser failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Error {
    Protocol(&'static str),
    UnexpectedBulkType(u8),
    QueryBufferLimit,
    InvalidInlineEscape,
}

impl Error {
    /// Error body suitable for a RESP error reply, without the leading `-`.
    pub fn wire_message(&self) -> Option<Vec<u8>> {
        match self {
            Self::Protocol(message) => Some(message.as_bytes().to_vec()),
            Self::UnexpectedBulkType(byte) => {
                let mut message = b"Protocol error: expected '$', got '".to_vec();
                message.push(*byte);
                message.extend_from_slice(b"'");
                Some(message)
            }
            Self::QueryBufferLimit => None,
            Self::InvalidInlineEscape => {
                Some(b"Protocol error: unbalanced quotes in request".to_vec())
            }
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.wire_message() {
            Some(message) => f.write_str(&String::from_utf8_lossy(&message)),
            None => f.write_str("client query buffer limit reached"),
        }
    }
}

impl std::error::Error for Error {}

/// Incremental decoder for RESP frames and inline commands.
#[derive(Debug)]
pub struct Decoder {
    buffer: Vec<u8>,
    limits: Limits,
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new(Limits::default())
    }
}

impl Decoder {
    /// Create a decoder with the given per-connection limits.
    pub fn new(limits: Limits) -> Self {
        Self {
            buffer: Vec::new(),
            limits,
        }
    }

    /// Number of bytes currently retained for an incomplete frame.
    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }

    /// Change the unauthenticated parser caps after AUTH succeeds or the
    /// connection is reset.
    pub fn set_authenticated(&mut self, authenticated: bool) {
        self.limits.unauthenticated = !authenticated;
    }

    /// Add a network chunk and return every complete RESP2/RESP3 frame it contains.
    /// Incomplete trailing bytes remain buffered for the next call.
    pub fn feed(&mut self, input: &[u8]) -> Result<Vec<Frame>, Error> {
        self.append(input)?;
        let mut frames = Vec::new();
        let mut consumed = 0;
        loop {
            match parse_frame(&self.buffer[consumed..], self.limits, 0) {
                Ok((frame, size)) => {
                    frames.push(frame);
                    consumed += size;
                }
                Err(ParseFailure::Incomplete) => break,
                Err(ParseFailure::Invalid(error)) => {
                    if consumed > 0 {
                        self.buffer.drain(..consumed);
                    }
                    return Err(error);
                }
            }
        }
        if consumed > 0 {
            self.buffer.drain(..consumed);
        }
        Ok(frames)
    }

    /// Add a network chunk and parse complete commands. RESP commands are arrays of
    /// bulk strings; a non-RESP line is split using Valkey inline quoting rules.
    pub fn feed_commands(&mut self, input: &[u8]) -> Result<Vec<Command>, Error> {
        self.append(input)?;
        let mut commands = Vec::new();
        let mut consumed = 0;
        loop {
            let remaining = &self.buffer[consumed..];
            if remaining.is_empty() {
                break;
            }
            let parsed = if remaining[0] == b'*' {
                parse_command_array(remaining, self.limits)
            } else {
                parse_inline(remaining)
            };
            match parsed {
                Ok((command, size)) => {
                    if !command.0.is_empty() {
                        commands.push(command);
                    }
                    consumed += size;
                }
                Err(ParseFailure::Incomplete) => break,
                Err(ParseFailure::Invalid(error)) => {
                    if consumed > 0 {
                        self.buffer.drain(..consumed);
                    }
                    return Err(error);
                }
            }
        }
        if consumed > 0 {
            self.buffer.drain(..consumed);
        }
        Ok(commands)
    }

    fn append(&mut self, input: &[u8]) -> Result<(), Error> {
        let maximum = if self.limits.unauthenticated {
            self.limits
                .max_query_buffer_len
                .min(UNAUTHENTICATED_QUERY_LIMIT)
        } else {
            self.limits.max_query_buffer_len
        };
        if self.buffer.len().saturating_add(input.len()) > maximum {
            return Err(Error::QueryBufferLimit);
        }
        self.buffer.extend_from_slice(input);
        Ok(())
    }
}

#[derive(Debug)]
enum ParseFailure {
    Incomplete,
    Invalid(Error),
}

fn parse_command_array(input: &[u8], limits: Limits) -> Result<(Command, usize), ParseFailure> {
    let (count_line, line_size) =
        read_line(&input[1..], "Protocol error: too big mbulk count string")?;
    let count = parse_decimal(count_line).ok_or({
        ParseFailure::Invalid(Error::Protocol("Protocol error: invalid multibulk length"))
    })?;
    if count <= 0 || count > i32::MAX as i64 {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: invalid multibulk length",
        )));
    }
    let count = count as usize;
    if limits.unauthenticated && count > UNAUTHENTICATED_ARGC_LIMIT {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: unauthenticated multibulk length",
        )));
    }
    let mut cursor = line_size + 1;
    let mut args = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        if input.len().saturating_sub(cursor) > INLINE_LIMIT && find_cr(input, cursor).is_none() {
            return Err(ParseFailure::Invalid(Error::Protocol(
                "Protocol error: too big bulk count string",
            )));
        }
        let (length_line, length_size) = read_line(
            &input[cursor..],
            "Protocol error: too big bulk count string",
        )?;
        if length_line.first() != Some(&b'$') {
            return Err(ParseFailure::Invalid(Error::UnexpectedBulkType(
                input[cursor],
            )));
        }
        let length = parse_decimal(&length_line[1..]).ok_or({
            ParseFailure::Invalid(Error::Protocol("Protocol error: invalid bulk length"))
        })?;
        if length < 0 || length as u128 > limits.max_bulk_len as u128 {
            return Err(ParseFailure::Invalid(Error::Protocol(
                "Protocol error: invalid bulk length",
            )));
        }
        if limits.unauthenticated && length as usize > UNAUTHENTICATED_BULK_LIMIT {
            return Err(ParseFailure::Invalid(Error::Protocol(
                "Protocol error: unauthenticated bulk length",
            )));
        }
        cursor += length_size;
        let length = length as usize;
        let end = cursor.checked_add(length).ok_or({
            ParseFailure::Invalid(Error::Protocol("Protocol error: invalid bulk length"))
        })?;
        if end + 2 > input.len() {
            return Err(ParseFailure::Incomplete);
        }
        if &input[end..end + 2] != b"\r\n" {
            return Err(ParseFailure::Invalid(Error::Protocol(
                "Protocol error: invalid CRLF in request",
            )));
        }
        args.push(input[cursor..end].to_vec());
        cursor = end + 2;
    }
    Ok((Command(args), cursor))
}

fn parse_inline(input: &[u8]) -> Result<(Command, usize), ParseFailure> {
    let Some(newline) = input.iter().position(|byte| *byte == b'\n') else {
        if input.len() > INLINE_LIMIT {
            return Err(ParseFailure::Invalid(Error::Protocol(
                "Protocol error: too big inline request",
            )));
        }
        return Err(ParseFailure::Incomplete);
    };
    let mut line_end = newline;
    if line_end > 0 && input[line_end - 1] == b'\r' {
        line_end -= 1;
    }
    let args = split_inline(&input[..line_end])?;
    Ok((Command(args), newline + 1))
}

fn split_inline(input: &[u8]) -> Result<Vec<Vec<u8>>, ParseFailure> {
    let mut args = Vec::new();
    let mut i = 0;
    while i < input.len() {
        while i < input.len() && input[i].is_ascii_whitespace() {
            i += 1;
        }
        if i == input.len() {
            break;
        }
        let quote = match input[i] {
            b'\'' | b'"' => {
                let quote = input[i];
                i += 1;
                Some(quote)
            }
            _ => None,
        };
        let mut arg = Vec::new();
        let mut closed = quote.is_none();
        while i < input.len() {
            if let Some(quote) = quote {
                if input[i] == quote {
                    i += 1;
                    closed = true;
                    break;
                }
            } else if input[i].is_ascii_whitespace() {
                break;
            }
            if input[i] == b'\\' {
                i += 1;
                if i == input.len() {
                    return Err(ParseFailure::Invalid(Error::InvalidInlineEscape));
                }
                match input[i] {
                    b'x' if i + 2 < input.len() => {
                        let high = hex(input[i + 1]);
                        let low = hex(input[i + 2]);
                        if let (Some(high), Some(low)) = (high, low) {
                            arg.push((high << 4) | low);
                            i += 3;
                        } else {
                            arg.push(b'x');
                            i += 1;
                        }
                    }
                    b'n' => {
                        arg.push(b'\n');
                        i += 1;
                    }
                    b'r' => {
                        arg.push(b'\r');
                        i += 1;
                    }
                    b't' => {
                        arg.push(b'\t');
                        i += 1;
                    }
                    b'b' => {
                        arg.push(8);
                        i += 1;
                    }
                    b'a' => {
                        arg.push(7);
                        i += 1;
                    }
                    byte => {
                        arg.push(byte);
                        i += 1;
                    }
                }
            } else {
                arg.push(input[i]);
                i += 1;
            }
        }
        if !closed {
            return Err(ParseFailure::Invalid(Error::InvalidInlineEscape));
        }
        args.push(arg);
        while i < input.len() && input[i].is_ascii_whitespace() {
            i += 1;
        }
    }
    Ok(args)
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn parse_frame(input: &[u8], limits: Limits, depth: usize) -> Result<(Frame, usize), ParseFailure> {
    if depth > 128 {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: nesting limit exceeded",
        )));
    }
    let Some(&kind) = input.first() else {
        return Err(ParseFailure::Incomplete);
    };
    match kind {
        b'+' | b'-' | b':' | b',' | b'(' | b'#' => {
            let (line, size) = read_line(&input[1..], "Protocol error: too big inline request")?;
            let frame = match kind {
                b'+' => Frame::SimpleString(line.to_vec()),
                b'-' => Frame::SimpleError(line.to_vec()),
                b':' => Frame::Integer(parse_decimal(line).ok_or_else(invalid_number)?),
                b',' => Frame::Double(line.to_vec()),
                b'(' => Frame::BigNumber(line.to_vec()),
                b'#' if line == b"t" => Frame::Boolean(true),
                b'#' if line == b"f" => Frame::Boolean(false),
                b'#' => return Err(invalid_number()),
                _ => unreachable!(),
            };
            Ok((frame, size + 1))
        }
        b'_' => {
            let (line, size) = read_line(&input[1..], "Protocol error: too big inline request")?;
            if !line.is_empty() {
                return Err(invalid_number());
            }
            Ok((Frame::Null, size + 1))
        }
        b'$' | b'!' | b'=' => parse_blob(input, kind, limits),
        b'*' | b'~' | b'>' => parse_sequence(input, kind, limits, depth),
        b'%' | b'|' => parse_pairs(input, kind, limits, depth),
        _ => Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: invalid type byte",
        ))),
    }
}

fn parse_blob(input: &[u8], kind: u8, limits: Limits) -> Result<(Frame, usize), ParseFailure> {
    let (line, head) = read_line(&input[1..], "Protocol error: too big bulk count string")?;
    if line == b"?" && kind == b'$' {
        return parse_streamed_blob(input, head + 1, limits);
    }
    let len = parse_decimal(line).ok_or_else(invalid_number)?;
    if len == -1 && kind == b'$' {
        return Ok((Frame::BulkString(None), head + 1));
    }
    if len < 0 || len as u128 > limits.max_bulk_len as u128 {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: invalid bulk length",
        )));
    }
    if limits.unauthenticated && len as usize > UNAUTHENTICATED_BULK_LIMIT {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: unauthenticated bulk length",
        )));
    }
    let start = head + 1;
    let end = start.checked_add(len as usize).ok_or_else(invalid_number)?;
    if end + 2 > input.len() {
        return Err(ParseFailure::Incomplete);
    }
    if &input[end..end + 2] != b"\r\n" {
        return Err(invalid_crlf());
    }
    let data = &input[start..end];
    let frame = match kind {
        b'$' => Frame::BulkString(Some(data.to_vec())),
        b'!' => Frame::BlobError(data.to_vec()),
        b'=' if data.len() >= 4 && data[3] == b':' => Frame::Verbatim {
            format: [data[0], data[1], data[2]],
            data: data[4..].to_vec(),
        },
        b'=' => return Err(invalid_number()),
        _ => unreachable!(),
    };
    Ok((frame, end + 2))
}

fn parse_streamed_blob(
    input: &[u8],
    mut cursor: usize,
    limits: Limits,
) -> Result<(Frame, usize), ParseFailure> {
    let mut data = Vec::new();
    loop {
        if cursor == input.len() {
            return Err(ParseFailure::Incomplete);
        }
        if input[cursor] != b';' {
            return Err(invalid_crlf());
        }
        let (line, header_size) = read_line(
            &input[cursor + 1..],
            "Protocol error: too big bulk count string",
        )?;
        let chunk_len = parse_decimal(line).ok_or_else(invalid_number)?;
        if chunk_len < 0 || chunk_len as u128 > limits.max_bulk_len as u128 {
            return Err(ParseFailure::Invalid(Error::Protocol(
                "Protocol error: invalid bulk length",
            )));
        }
        cursor += header_size + 1;
        if chunk_len == 0 {
            return Ok((Frame::BulkString(Some(data)), cursor));
        }
        let chunk_len = chunk_len as usize;
        let end = cursor.checked_add(chunk_len).ok_or_else(invalid_number)?;
        if end + 2 > input.len() {
            return Err(ParseFailure::Incomplete);
        }
        if &input[end..end + 2] != b"\r\n" {
            return Err(invalid_crlf());
        }
        if data.len().saturating_add(chunk_len) > limits.max_query_buffer_len {
            return Err(ParseFailure::Invalid(Error::QueryBufferLimit));
        }
        data.extend_from_slice(&input[cursor..end]);
        cursor = end + 2;
    }
}

fn parse_sequence(
    input: &[u8],
    kind: u8,
    limits: Limits,
    depth: usize,
) -> Result<(Frame, usize), ParseFailure> {
    let (line, head) = read_line(&input[1..], "Protocol error: too big mbulk count string")?;
    if line == b"?" {
        return parse_streamed_sequence(input, head + 1, kind, limits, depth);
    }
    let count = parse_decimal(line).ok_or_else(invalid_number)?;
    if count == -1 && kind == b'*' {
        return Ok((Frame::Array(None), head + 1));
    }
    if count < 0 || count > i32::MAX as i64 {
        return Err(invalid_number());
    }
    if limits.unauthenticated && count > UNAUTHENTICATED_ARGC_LIMIT as i64 {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: unauthenticated multibulk length",
        )));
    }
    let mut cursor = head + 1;
    let mut values = Vec::with_capacity((count as usize).min(1024));
    for _ in 0..count {
        let (frame, size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        values.push(frame);
        cursor += size;
    }
    let frame = match kind {
        b'*' => Frame::Array(Some(values)),
        b'~' => Frame::Set(values),
        b'>' => Frame::Push(values),
        _ => unreachable!(),
    };
    Ok((frame, cursor))
}

fn parse_streamed_sequence(
    input: &[u8],
    mut cursor: usize,
    kind: u8,
    limits: Limits,
    depth: usize,
) -> Result<(Frame, usize), ParseFailure> {
    let mut values = Vec::new();
    loop {
        if input.len().saturating_sub(cursor) >= 3 && &input[cursor..cursor + 3] == b".\r\n" {
            let frame = match kind {
                b'*' => Frame::Array(Some(values)),
                b'~' => Frame::Set(values),
                b'>' => Frame::Push(values),
                _ => unreachable!(),
            };
            return Ok((frame, cursor + 3));
        }
        if cursor >= input.len() {
            return Err(ParseFailure::Incomplete);
        }
        if input[cursor] == b'.' && input.len() - cursor < 3 {
            return Err(ParseFailure::Incomplete);
        }
        let (frame, size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        values.push(frame);
        cursor += size;
    }
}

fn parse_pairs(
    input: &[u8],
    kind: u8,
    limits: Limits,
    depth: usize,
) -> Result<(Frame, usize), ParseFailure> {
    let (line, head) = read_line(&input[1..], "Protocol error: too big mbulk count string")?;
    if line == b"?" && kind == b'%' {
        return parse_streamed_pairs(input, head + 1, limits, depth);
    }
    let count = parse_decimal(line).ok_or_else(invalid_number)?;
    if count < 0 || count > i32::MAX as i64 {
        return Err(invalid_number());
    }
    if limits.unauthenticated && count > UNAUTHENTICATED_ARGC_LIMIT as i64 {
        return Err(ParseFailure::Invalid(Error::Protocol(
            "Protocol error: unauthenticated multibulk length",
        )));
    }
    let mut cursor = head + 1;
    let mut pairs = Vec::with_capacity((count as usize).min(1024));
    for _ in 0..count {
        let (key, key_size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        cursor += key_size;
        let (value, value_size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        cursor += value_size;
        pairs.push((key, value));
    }
    if kind == b'|' {
        let (data, size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        Ok((
            Frame::Attribute {
                pairs,
                data: Box::new(data),
            },
            cursor + size,
        ))
    } else {
        Ok((Frame::Map(pairs), cursor))
    }
}

fn parse_streamed_pairs(
    input: &[u8],
    mut cursor: usize,
    limits: Limits,
    depth: usize,
) -> Result<(Frame, usize), ParseFailure> {
    let mut pairs = Vec::new();
    loop {
        if input.len().saturating_sub(cursor) >= 3 && &input[cursor..cursor + 3] == b".\r\n" {
            return Ok((Frame::Map(pairs), cursor + 3));
        }
        if cursor >= input.len() {
            return Err(ParseFailure::Incomplete);
        }
        if input[cursor] == b'.' && input.len() - cursor < 3 {
            return Err(ParseFailure::Incomplete);
        }
        let (key, key_size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        cursor += key_size;
        let (value, value_size) = parse_frame(&input[cursor..], limits, depth + 1)?;
        cursor += value_size;
        pairs.push((key, value));
    }
}

fn read_line<'a>(
    input: &'a [u8],
    too_big_error: &'static str,
) -> Result<(&'a [u8], usize), ParseFailure> {
    let Some(cr) = input.iter().position(|byte| *byte == b'\r') else {
        if input.len() > INLINE_LIMIT {
            return Err(ParseFailure::Invalid(Error::Protocol(too_big_error)));
        }
        return Err(ParseFailure::Incomplete);
    };
    if cr + 1 == input.len() {
        return Err(ParseFailure::Incomplete);
    }
    if input[cr + 1] != b'\n' {
        return Err(invalid_crlf());
    }
    if input[..cr].contains(&b'\n') {
        return Err(invalid_crlf());
    }
    Ok((&input[..cr], cr + 2))
}

fn find_cr(input: &[u8], start: usize) -> Option<usize> {
    input.get(start..)?.iter().position(|byte| *byte == b'\r')
}

fn parse_decimal(bytes: &[u8]) -> Option<i64> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn invalid_number() -> ParseFailure {
    ParseFailure::Invalid(Error::Protocol("Protocol error: invalid multibulk length"))
}

fn invalid_crlf() -> ParseFailure {
    ParseFailure::Invalid(Error::Protocol("Protocol error: invalid CRLF in request"))
}

/// Encode a RESP2/RESP3 frame.
pub fn encode(frame: &Frame, protocol: Protocol) -> Vec<u8> {
    let mut output = Vec::new();
    encode_into(frame, protocol, &mut output);
    output
}

/// Reply protocol used by [`encode`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

fn encode_into(frame: &Frame, protocol: Protocol, output: &mut Vec<u8>) {
    match frame {
        Frame::SimpleString(bytes) => {
            output.push(b'+');
            output.extend_from_slice(bytes);
            output.extend_from_slice(b"\r\n");
        }
        Frame::SimpleError(bytes) => {
            output.push(b'-');
            output.extend_from_slice(bytes);
            output.extend_from_slice(b"\r\n");
        }
        Frame::Integer(value) => {
            output.push(b':');
            output.extend_from_slice(value.to_string().as_bytes());
            output.extend_from_slice(b"\r\n");
        }
        Frame::BulkString(Some(bytes)) => encode_blob(b'$', bytes, output),
        Frame::BulkString(None) | Frame::Null if protocol == Protocol::Resp2 => {
            output.extend_from_slice(b"$-1\r\n")
        }
        Frame::BulkString(None) | Frame::Null => output.extend_from_slice(b"_\r\n"),
        Frame::Array(Some(values)) => encode_sequence(b'*', values, protocol, output),
        Frame::Array(None) if protocol == Protocol::Resp2 => output.extend_from_slice(b"*-1\r\n"),
        Frame::Array(None) => output.extend_from_slice(b"_\r\n"),
        Frame::Boolean(value) if protocol == Protocol::Resp2 => {
            output.push(b':');
            output.extend_from_slice(if *value { b"1\r\n" } else { b"0\r\n" });
        }
        Frame::Boolean(value) => {
            output.extend_from_slice(if *value { b"#t\r\n" } else { b"#f\r\n" })
        }
        Frame::Double(bytes) if protocol == Protocol::Resp2 => encode_blob(b'$', bytes, output),
        Frame::Double(bytes) => {
            output.push(b',');
            output.extend_from_slice(bytes);
            output.extend_from_slice(b"\r\n");
        }
        Frame::BigNumber(bytes) if protocol == Protocol::Resp2 => encode_blob(b'$', bytes, output),
        Frame::BigNumber(bytes) => {
            output.push(b'(');
            output.extend_from_slice(bytes);
            output.extend_from_slice(b"\r\n");
        }
        Frame::BlobError(bytes) if protocol == Protocol::Resp2 => {
            output.push(b'-');
            output.extend_from_slice(bytes);
            output.extend_from_slice(b"\r\n");
        }
        Frame::BlobError(bytes) => encode_blob(b'!', bytes, output),
        Frame::Verbatim { format, data } => {
            if protocol == Protocol::Resp2 {
                let _ = format;
                return encode_blob(b'$', data, output);
            }
            output.push(b'=');
            decimal_line(data.len() + 4, output);
            output.extend_from_slice(format);
            output.push(b':');
            output.extend_from_slice(data);
            output.extend_from_slice(b"\r\n");
        }
        Frame::Map(values) if protocol == Protocol::Resp2 => {
            output.push(b'*');
            decimal_line(values.len() * 2, output);
            for (key, value) in values {
                encode_into(key, protocol, output);
                encode_into(value, protocol, output);
            }
        }
        Frame::Map(values) => encode_pairs(b'%', values, protocol, output),
        Frame::Set(values) => encode_sequence(b'~', values, protocol, output),
        Frame::Push(values) if protocol == Protocol::Resp2 => {
            encode_sequence(b'*', values, protocol, output)
        }
        Frame::Push(values) => encode_sequence(b'>', values, protocol, output),
        Frame::Attribute { pairs, data } => {
            if protocol == Protocol::Resp2 {
                let _ = pairs;
                return encode_into(data, protocol, output);
            }
            encode_pairs(b'|', pairs, protocol, output);
            encode_into(data, protocol, output);
        }
    }
}

fn encode_blob(marker: u8, bytes: &[u8], output: &mut Vec<u8>) {
    output.push(marker);
    decimal_line(bytes.len(), output);
    output.extend_from_slice(bytes);
    output.extend_from_slice(b"\r\n");
}

fn decimal_line(value: usize, output: &mut Vec<u8>) {
    output.extend_from_slice(value.to_string().as_bytes());
    output.extend_from_slice(b"\r\n");
}

fn encode_sequence(marker: u8, values: &[Frame], protocol: Protocol, output: &mut Vec<u8>) {
    if marker == b'~' && protocol == Protocol::Resp2 {
        return encode_sequence(b'*', values, protocol, output);
    }
    output.push(marker);
    decimal_line(values.len(), output);
    for value in values {
        encode_into(value, protocol, output);
    }
}

fn encode_pairs(marker: u8, values: &[(Frame, Frame)], protocol: Protocol, output: &mut Vec<u8>) {
    output.push(marker);
    decimal_line(values.len(), output);
    for (key, value) in values {
        encode_into(key, protocol, output);
        encode_into(value, protocol, output);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn decodes_resp2_and_resp3_frames() {
        let mut decoder = Decoder::default();
        let frames = decoder
            .feed(b"+OK\r\n:42\r\n$3\r\nhey\r\n*2\r\n#t\r\n_\r\n%1\r\n+a\r\n:1\r\n")
            .unwrap();
        assert_eq!(frames.len(), 5);
        assert_eq!(frames[0], Frame::SimpleString(b"OK".to_vec()));
        assert_eq!(
            frames[3],
            Frame::Array(Some(vec![Frame::Boolean(true), Frame::Null,]))
        );
        assert_eq!(
            frames[4],
            Frame::Map(vec![(
                Frame::SimpleString(b"a".to_vec()),
                Frame::Integer(1)
            )])
        );
    }

    #[test]
    fn decodes_resumable_resp3_streams() {
        let mut decoder = Decoder::default();
        assert!(decoder.feed(b"$?\r\n;5\r\nhe").unwrap().is_empty());
        assert_eq!(
            decoder.feed(b"llo\r\n;0\r\n*?\r\n:7\r\n.\r\n").unwrap(),
            vec![
                Frame::BulkString(Some(b"hello".to_vec())),
                Frame::Array(Some(vec![Frame::Integer(7)])),
            ]
        );
    }

    #[test]
    fn resumes_bulk_and_inline_commands() {
        let mut decoder = Decoder::default();
        assert!(
            decoder
                .feed_commands(b"*2\r\n$3\r\nSET\r\n$5\r\nva")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            decoder.feed_commands(b"lue\r\nPING\r\n").unwrap(),
            vec![
                Command(vec![b"SET".to_vec(), b"value".to_vec()]),
                Command(vec![b"PING".to_vec()])
            ]
        );
        assert_eq!(
            decoder.feed_commands(b"SET \"a b\" c\\x21\r\n").unwrap(),
            vec![Command(vec![
                b"SET".to_vec(),
                b"a b".to_vec(),
                b"c!".to_vec()
            ])]
        );
    }

    #[test]
    fn emits_valkey_protocol_error_bodies() {
        let mut decoder = Decoder::default();
        assert_eq!(
            decoder
                .feed_commands(b"*1\r\n+X\r\n")
                .unwrap_err()
                .wire_message()
                .as_deref(),
            Some(&b"Protocol error: expected '$', got '+'"[..])
        );
        let mut decoder = Decoder::default();
        assert_eq!(
            decoder
                .feed_commands(b"*x\r\n")
                .unwrap_err()
                .wire_message()
                .as_deref(),
            Some(&b"Protocol error: invalid multibulk length"[..])
        );
    }

    #[test]
    fn preserves_unexpected_marker_bytes_in_error_reply() {
        let mut decoder = Decoder::default();
        let error = decoder.feed_commands(b"*1\r\n\xff\r\n").unwrap_err();
        assert_eq!(
            error.wire_message().as_deref(),
            Some(&b"Protocol error: expected '$', got '\xff'"[..])
        );
    }

    #[test]
    fn encodes_reply_for_both_protocols() {
        let value = Frame::Array(Some(vec![
            Frame::BulkString(Some(b"ok".to_vec())),
            Frame::Boolean(true),
        ]));
        assert_eq!(encode(&value, Protocol::Resp2), b"*2\r\n$2\r\nok\r\n:1\r\n");
        assert_eq!(encode(&value, Protocol::Resp3), b"*2\r\n$2\r\nok\r\n#t\r\n");
    }

    proptest! {
        #[test]
        fn every_single_split_resumes_to_same_command(args in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..48), 1..8)) {
            let mut wire = format!("*{}\r\n", args.len()).into_bytes();
            for arg in &args {
                wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
                wire.extend_from_slice(arg);
                wire.extend_from_slice(b"\r\n");
            }
            let expected = Command(args.clone());
            for split in 0..=wire.len() {
                let mut decoder = Decoder::default();
                let first = decoder.feed_commands(&wire[..split]).unwrap();
                let second = decoder.feed_commands(&wire[split..]).unwrap();
                prop_assert_eq!(first.into_iter().chain(second).collect::<Vec<_>>(), vec![expected.clone()]);
            }
        }
    }
}
