#![forbid(unsafe_code)]

//! Incremental RESP2/RESP3 reply decoding, Valkey client command parsing, and encoding.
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

/// Errors produced while decoding RESP reply frames. These are not client
/// command errors and deliberately have no RESP error-body conversion.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FrameError {
    Protocol(&'static str),
    QueryBufferLimit,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(message) => f.write_str(message),
            Self::QueryBufferLimit => f.write_str("client query buffer limit reached"),
        }
    }
}

impl std::error::Error for FrameError {}

/// Valkey client command parsing failure. `wire_message` includes the `ERR `
/// body prefix; the reply encoder must add only the RESP `-` marker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProtocolError {
    TooBigInlineRequest,
    TooBigMultibulkCountString,
    InvalidMultibulkLength,
    UnauthenticatedMultibulkLength,
    TooBigBulkCountString,
    UnexpectedBulkMarker(u8),
    InvalidBulkLength,
    UnauthenticatedBulkLength,
    UnbalancedQuotes,
    InvalidCrlf,
    QueryBufferLimit,
}

impl ProtocolError {
    /// Full error body sent by Valkey, including its `ERR ` prefix. The server
    /// or caller adds the RESP `-` marker when encoding the reply.
    pub fn wire_message(&self) -> Option<WireMessage> {
        let (body, marker, suffix): (&'static [u8], Option<u8>, &'static [u8]) = match self {
            Self::TooBigInlineRequest => (
                b"ERR Protocol error: too big inline request".as_slice(),
                None,
                b"".as_slice(),
            ),
            Self::TooBigMultibulkCountString => {
                (b"ERR Protocol error: too big mbulk count string", None, b"")
            }
            Self::InvalidMultibulkLength => {
                (b"ERR Protocol error: invalid multibulk length", None, b"")
            }
            Self::UnauthenticatedMultibulkLength => (
                b"ERR Protocol error: unauthenticated multibulk length",
                None,
                b"",
            ),
            Self::TooBigBulkCountString => {
                (b"ERR Protocol error: too big bulk count string", None, b"")
            }
            Self::UnexpectedBulkMarker(byte) => (
                b"ERR Protocol error: expected '$', got '",
                Some(*byte),
                b"'",
            ),
            Self::InvalidBulkLength => (b"ERR Protocol error: invalid bulk length", None, b""),
            Self::UnauthenticatedBulkLength => (
                b"ERR Protocol error: unauthenticated bulk length",
                None,
                b"",
            ),
            Self::UnbalancedQuotes => (
                b"ERR Protocol error: unbalanced quotes in request",
                None,
                b"",
            ),
            Self::InvalidCrlf => (b"ERR Protocol error: invalid CRLF in request", None, b""),
            Self::QueryBufferLimit => return None,
        };
        Some(WireMessage {
            body,
            marker,
            suffix,
        })
    }
}

/// Allocation-free protocol error body parts. `marker` is present only when
/// the offending bulk marker must be inserted between the static body parts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WireMessage {
    pub body: &'static [u8],
    pub marker: Option<u8>,
    pub suffix: &'static [u8],
}

impl WireMessage {
    /// Append the error body to an existing output buffer.
    pub fn write_to(self, output: &mut Vec<u8>) {
        output.extend_from_slice(self.body);
        if let Some(marker) = self.marker {
            output.push(marker);
        }
        output.extend_from_slice(self.suffix);
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.wire_message() {
            Some(message) => {
                f.write_str(&String::from_utf8_lossy(message.body))?;
                if let Some(marker) = message.marker {
                    write!(f, "{}", char::from(marker))?;
                }
                f.write_str(&String::from_utf8_lossy(message.suffix))
            }
            None => f.write_str("client query buffer limit reached"),
        }
    }
}

impl std::error::Error for ProtocolError {}

/// Incremental decoder for RESP frames and inline commands.
#[derive(Debug)]
pub struct Decoder {
    buffer: Vec<u8>,
    command_base: usize,
    limits: Limits,
    command_state: CommandState,
    multibulklen: usize,
    bulklen: Option<usize>,
    command_args: Vec<Vec<u8>>,
    #[cfg(test)]
    work_bytes: usize,
}

/// Incremental RESP2/RESP3 reply decoder, separate from client command parsing.
#[derive(Debug)]
pub struct FrameDecoder {
    buffer: Vec<u8>,
    limits: Limits,
    pending_error: Option<FrameError>,
    array_progress: Option<ArrayProgress>,
}

#[derive(Debug)]
struct ArrayProgress {
    cursor: usize,
    expected: usize,
    values: Vec<Frame>,
}

#[derive(Clone, Copy, Debug, Default)]
enum CommandState {
    #[default]
    Start,
    Inline {
        scanned_to: usize,
        nul_at: Option<usize>,
    },
    MultibulkCount {
        scanned_to: usize,
    },
    BulkLength {
        scanned_to: usize,
    },
    BulkData,
}

enum CommandParse {
    Incomplete,
    Complete(Command),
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
            command_base: 0,
            limits,
            command_state: CommandState::Start,
            multibulklen: 0,
            bulklen: None,
            command_args: Vec::new(),
            #[cfg(test)]
            work_bytes: 0,
        }
    }

    /// Number of unconsumed bytes currently retained by the decoder.
    pub fn buffered_len(&self) -> usize {
        self.buffer.len().saturating_sub(self.command_base)
    }

    /// Change the unauthenticated parser caps after AUTH succeeds or the
    /// connection is reset.
    pub fn set_authenticated(&mut self, authenticated: bool) {
        self.limits.unauthenticated = !authenticated;
    }

    /// Append bytes for the client-command parser. Call [`Decoder::next_command`]
    /// repeatedly; it returns one command at a time so limits may change after AUTH.
    /// Like Valkey's C-string inline path, a NUL before the newline keeps that line
    /// pending because line discovery stops at the NUL.
    pub fn push_commands(&mut self, input: &[u8]) -> Result<(), ProtocolError> {
        self.buffer.extend_from_slice(input);
        #[cfg(test)]
        {
            self.work_bytes += input.len();
        }
        if self.buffered_len() > self.query_limit() {
            return Err(ProtocolError::QueryBufferLimit);
        }
        Ok(())
    }

    /// Return the next complete client command, retaining partial parser state.
    /// Earlier commands are always returned before an error in later input.
    pub fn next_command(&mut self) -> Result<Option<Command>, ProtocolError> {
        match self.parse_next_command()? {
            CommandParse::Complete(command) => Ok(Some(command)),
            CommandParse::Incomplete => Ok(None),
        }
    }

    /// Look ahead, without consuming anything, over up to `max` complete multibulk commands
    /// of at most [`PEEK_MAX_ARGS`] arguments that sit between the current position and the
    /// end of the buffered bytes, and call `visit(name, first_argument)` for those that have a
    /// first argument. Used to prefetch the keys of a pipelined batch before executing it,
    /// as valkey-9.1.2 memory_prefetch.c does for the keys of the clients it is about to
    /// run. Stops at the first inline, partial or oversized command, and does nothing while a
    /// command is half parsed.
    pub fn peek_commands(&self, max: usize, mut visit: impl FnMut(&[u8], &[u8])) {
        if !matches!(self.command_state, CommandState::Start) {
            return;
        }
        let Some(buf) = self.buffer.get(self.command_base..) else {
            return;
        };
        let mut pos = 0;
        for _ in 0..max {
            let Some((argc, next)) = peek_header(buf, pos, b'*') else {
                return;
            };
            if argc == 0 || argc > PEEK_MAX_ARGS {
                return;
            }
            pos = next;
            let mut name: &[u8] = &[];
            let mut first: Option<&[u8]> = None;
            for index in 0..argc {
                let Some((len, start)) = peek_header(buf, pos, b'$') else {
                    return;
                };
                let Some(end) = start.checked_add(len) else {
                    return;
                };
                if end.saturating_add(2) > buf.len() || buf[end..end + 2] != *b"\r\n" {
                    return;
                }
                match index {
                    0 => name = &buf[start..end],
                    1 => first = Some(&buf[start..end]),
                    _ => {}
                }
                pos = end + 2;
            }
            if let Some(first) = first {
                visit(name, first);
            }
        }
    }

    /// Test-only work counter, including bytes scanned, copied, and compacted.
    #[cfg(test)]
    pub fn command_work_bytes(&self) -> usize {
        self.work_bytes
    }

    fn parse_next_command(&mut self) -> Result<CommandParse, ProtocolError> {
        let mut cursor = self.command_base;
        loop {
            match self.command_state {
                CommandState::Start => {
                    if cursor == self.buffer.len() {
                        self.compact_commands(cursor);
                        return Ok(CommandParse::Incomplete);
                    }
                    if self.buffer[cursor] == b'*' {
                        self.command_state = CommandState::MultibulkCount {
                            scanned_to: cursor + 1,
                        };
                    } else {
                        self.command_state = CommandState::Inline {
                            scanned_to: cursor,
                            nul_at: None,
                        };
                    }
                }
                CommandState::Inline { scanned_to, nul_at } => {
                    let (end, next_scan, found_nul) = self.scan_inline_line(scanned_to, nul_at);
                    let Some(end) = end else {
                        if self.buffer.len().saturating_sub(cursor) > INLINE_LIMIT {
                            self.compact_commands(cursor);
                            return Err(ProtocolError::TooBigInlineRequest);
                        }
                        self.command_state = CommandState::Inline {
                            scanned_to: next_scan,
                            nul_at: found_nul,
                        };
                        self.compact_commands(cursor);
                        if self.buffered_len() > self.query_limit() {
                            return Err(ProtocolError::QueryBufferLimit);
                        }
                        return Ok(CommandParse::Incomplete);
                    };
                    let line_end = if end > cursor && self.buffer[end - 1] == b'\r' {
                        end - 1
                    } else {
                        end
                    };
                    #[cfg(test)]
                    {
                        self.work_bytes += line_end.saturating_sub(cursor) * 2;
                    }
                    let args = split_inline_valkey(&self.buffer[cursor..line_end])?;
                    #[cfg(test)]
                    {
                        self.work_bytes += args.iter().map(Vec::len).sum::<usize>();
                    }
                    cursor = end + 1;
                    self.reset_command();
                    if args.is_empty() {
                        continue;
                    }
                    self.compact_commands(cursor);
                    return Ok(CommandParse::Complete(Command(args)));
                }
                CommandState::MultibulkCount { scanned_to } => {
                    let Some(cr) = self.scan_cr(scanned_to) else {
                        if self.buffer.len().saturating_sub(cursor) > INLINE_LIMIT {
                            self.compact_commands(cursor);
                            return Err(ProtocolError::TooBigMultibulkCountString);
                        }
                        self.command_state = CommandState::MultibulkCount {
                            scanned_to: self.buffer.len(),
                        };
                        self.compact_commands(cursor);
                        if self.buffered_len() > self.query_limit() {
                            return Err(ProtocolError::QueryBufferLimit);
                        }
                        return Ok(CommandParse::Incomplete);
                    };
                    if cr + 1 >= self.buffer.len() {
                        self.command_state = CommandState::MultibulkCount { scanned_to: cr };
                        self.compact_commands(cursor);
                        return Ok(CommandParse::Incomplete);
                    }
                    if self.buffer[cr + 1] != b'\n' {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::InvalidCrlf);
                    }
                    #[cfg(test)]
                    {
                        self.work_bytes += cr.saturating_sub(cursor + 1) + 1;
                    }
                    let count = string2ll(&self.buffer[cursor + 1..cr])
                        .ok_or(ProtocolError::InvalidMultibulkLength)?;
                    if count > i32::MAX as i64 {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::InvalidMultibulkLength);
                    }
                    if self.limits.unauthenticated && count > UNAUTHENTICATED_ARGC_LIMIT as i64 {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::UnauthenticatedMultibulkLength);
                    }
                    cursor = cr + 2;
                    if count <= 0 {
                        self.reset_command();
                        continue;
                    }
                    self.multibulklen = count as usize;
                    self.bulklen = None;
                    self.command_args.clear();
                    self.command_args.reserve((count as usize).min(1024));
                    self.command_state = CommandState::BulkLength { scanned_to: cursor };
                }
                CommandState::BulkLength { scanned_to } => {
                    let Some(cr) = self.scan_cr(scanned_to) else {
                        if self.buffer.len().saturating_sub(cursor) > INLINE_LIMIT {
                            self.compact_commands(cursor);
                            return Err(ProtocolError::TooBigBulkCountString);
                        }
                        self.command_state = CommandState::BulkLength {
                            scanned_to: self.buffer.len(),
                        };
                        self.compact_commands(cursor);
                        if self.buffered_len() > self.query_limit() {
                            return Err(ProtocolError::QueryBufferLimit);
                        }
                        return Ok(CommandParse::Incomplete);
                    };
                    if cr + 1 >= self.buffer.len() {
                        self.command_state = CommandState::BulkLength { scanned_to: cr };
                        self.compact_commands(cursor);
                        return Ok(CommandParse::Incomplete);
                    }
                    if self.buffer.get(cursor) != Some(&b'$') {
                        let byte = self.buffer[cursor];
                        self.compact_commands(cursor);
                        return Err(ProtocolError::UnexpectedBulkMarker(byte));
                    }
                    if self.buffer[cr + 1] != b'\n' {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::InvalidCrlf);
                    }
                    #[cfg(test)]
                    {
                        self.work_bytes += cr.saturating_sub(cursor + 1) + 2;
                    }
                    let length = string2ll(&self.buffer[cursor + 1..cr])
                        .ok_or(ProtocolError::InvalidBulkLength)?;
                    if length < 0 || length as u128 > self.limits.max_bulk_len as u128 {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::InvalidBulkLength);
                    }
                    if self.limits.unauthenticated && length as usize > UNAUTHENTICATED_BULK_LIMIT {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::UnauthenticatedBulkLength);
                    }
                    self.bulklen = Some(length as usize);
                    cursor = cr + 2;
                    self.command_state = CommandState::BulkData;
                }
                CommandState::BulkData => {
                    let length = self.bulklen.expect("bulk state always has a length");
                    let Some(end) = cursor.checked_add(length) else {
                        return Err(ProtocolError::InvalidBulkLength);
                    };
                    if end.saturating_add(2) > self.buffer.len() {
                        self.compact_commands(cursor);
                        if self.buffered_len() > self.query_limit() {
                            return Err(ProtocolError::QueryBufferLimit);
                        }
                        return Ok(CommandParse::Incomplete);
                    }
                    if self.buffer[end..end + 2] != *b"\r\n" {
                        self.compact_commands(cursor);
                        return Err(ProtocolError::InvalidCrlf);
                    }
                    #[cfg(test)]
                    {
                        self.work_bytes += 2;
                    }
                    let (argument, handed_off_buffer) =
                        self.take_bulk_argument(cursor, end, length);
                    self.command_args.push(argument);
                    cursor = if handed_off_buffer { 0 } else { end + 2 };
                    self.multibulklen -= 1;
                    self.bulklen = None;
                    if self.multibulklen == 0 {
                        let args = std::mem::take(&mut self.command_args);
                        self.reset_command();
                        self.compact_commands(cursor);
                        return Ok(CommandParse::Complete(Command(args)));
                    }
                    self.command_state = CommandState::BulkLength { scanned_to: cursor };
                }
            }
        }
    }

    fn scan_cr(&mut self, start: usize) -> Option<usize> {
        let from = start.min(self.buffer.len());
        let offset = self
            .buffer
            .get(from..)?
            .iter()
            .position(|byte| *byte == b'\r');
        #[cfg(test)]
        {
            self.work_bytes += offset.map_or(self.buffer.len() - from, |i| i + 1);
        }
        offset.map(|i| from + i)
    }

    fn scan_inline_line(
        &mut self,
        start: usize,
        nul_at: Option<usize>,
    ) -> (Option<usize>, usize, Option<usize>) {
        if let Some(nul) = nul_at {
            return (None, nul, Some(nul));
        }
        let from = start.min(self.buffer.len());
        let bytes = &self.buffer[from..];
        let line_len = bytes
            .iter()
            .position(|byte| *byte == b'\n')
            .unwrap_or(bytes.len());
        #[cfg(test)]
        {
            self.work_bytes += line_len + usize::from(line_len < bytes.len());
        }
        let line = &bytes[..line_len];
        if let Some(nul) = line.iter().position(|byte| *byte == 0) {
            #[cfg(test)]
            {
                self.work_bytes += nul + 1;
            }
            let at = from + nul;
            return (None, at, Some(at));
        }
        if line_len < bytes.len() {
            (Some(from + line_len), from + line_len + 1, None)
        } else {
            (None, from + line_len, None)
        }
    }

    fn query_limit(&self) -> usize {
        if self.limits.unauthenticated {
            self.limits
                .max_query_buffer_len
                .min(UNAUTHENTICATED_QUERY_LIMIT)
        } else {
            self.limits.max_query_buffer_len
        }
    }

    fn take_bulk_argument(&mut self, start: usize, end: usize, length: usize) -> (Vec<u8>, bool) {
        const BIG_ARG: usize = 32 * 1024;
        let tail_start = end + 2;
        let tail_len = self.buffer.len().saturating_sub(tail_start);
        if length >= BIG_ARG && tail_len <= length {
            let mut argument = std::mem::take(&mut self.buffer);
            #[cfg(test)]
            let prefix_shift = argument.len() - start;
            argument.drain(..start);
            let mut tail = argument.split_off(length);
            argument.truncate(length);
            tail.drain(..2);
            self.buffer = tail;
            self.command_base = 0;
            self.command_state = CommandState::Start;
            #[cfg(test)]
            {
                self.work_bytes += prefix_shift + tail_len * 2 + 2;
            }
            return (argument, true);
        }
        #[cfg(test)]
        {
            self.work_bytes += length;
        }
        (self.buffer[start..end].to_vec(), false)
    }

    fn compact_commands(&mut self, consumed: usize) {
        if consumed > 0 && consumed.saturating_mul(2) >= self.buffer.len() {
            #[cfg(test)]
            {
                self.work_bytes += self.buffer.len() - consumed;
            }
            self.buffer.drain(..consumed);
            self.command_base = 0;
            self.command_state = match self.command_state {
                CommandState::Inline { scanned_to, nul_at } => CommandState::Inline {
                    scanned_to: scanned_to.saturating_sub(consumed),
                    nul_at: nul_at.map(|at| at.saturating_sub(consumed)),
                },
                CommandState::MultibulkCount { scanned_to } => CommandState::MultibulkCount {
                    scanned_to: scanned_to.saturating_sub(consumed),
                },
                CommandState::BulkLength { scanned_to } => CommandState::BulkLength {
                    scanned_to: scanned_to.saturating_sub(consumed),
                },
                state => state,
            };
        } else {
            self.command_base = consumed;
        }
        if self.buffer.is_empty() && self.buffer.capacity() >= 64 * 1024 {
            self.buffer.shrink_to_fit();
        }
    }

    fn reset_command(&mut self) {
        self.command_state = CommandState::Start;
        self.multibulklen = 0;
        self.bulklen = None;
        self.command_args.clear();
    }
}

impl Default for FrameDecoder {
    fn default() -> Self {
        Self::new(Limits::default())
    }
}

impl FrameDecoder {
    /// Create a reply decoder with the given wire limits.
    pub fn new(limits: Limits) -> Self {
        Self {
            buffer: Vec::new(),
            limits,
            pending_error: None,
            array_progress: None,
        }
    }

    /// Add bytes and return every complete frame. If a later frame is malformed,
    /// completed frames are returned first and the error is reported on the next call.
    pub fn feed(&mut self, input: &[u8]) -> Result<Vec<Frame>, FrameError> {
        if let Some(error) = self.pending_error.take() {
            return Err(error);
        }
        if self.buffer.len().saturating_add(input.len()) > self.limits.max_query_buffer_len {
            return Err(FrameError::QueryBufferLimit);
        }
        self.buffer.extend_from_slice(input);
        let mut frames = Vec::new();
        let mut consumed = 0;
        loop {
            let parsed = if let Some(progress) = self.array_progress.as_mut() {
                while progress.values.len() < progress.expected {
                    match parse_frame(&self.buffer[progress.cursor..], self.limits, 1) {
                        Ok((frame, size)) => {
                            progress.values.push(frame);
                            progress.cursor += size;
                        }
                        Err(ParseFailure::Incomplete) => break,
                        Err(ParseFailure::Invalid(error)) => {
                            self.pending_error = Some(error);
                            break;
                        }
                    }
                }
                if progress.values.len() == progress.expected {
                    let progress = self.array_progress.take().expect("progress exists");
                    Some((
                        Frame::Array(Some(progress.values)),
                        progress.cursor - consumed,
                    ))
                } else {
                    None
                }
            } else if self.buffer.get(consumed) == Some(&b'*')
                && !self.buffer[consumed..].starts_with(b"*-1\r\n")
                && !self.buffer[consumed..].starts_with(b"*?\r\n")
            {
                match parse_array_header(&self.buffer[consumed..], self.limits) {
                    Ok(Some((expected, head))) => {
                        self.array_progress = Some(ArrayProgress {
                            cursor: consumed + head,
                            expected,
                            values: Vec::with_capacity(expected.min(1024)),
                        });
                        continue;
                    }
                    Ok(None) => break,
                    Err(error) => {
                        self.pending_error = Some(error);
                        None
                    }
                }
            } else {
                match parse_frame(&self.buffer[consumed..], self.limits, 0) {
                    Ok((frame, size)) => Some((frame, size)),
                    Err(ParseFailure::Incomplete) => break,
                    Err(ParseFailure::Invalid(error)) => {
                        self.pending_error = Some(error);
                        None
                    }
                }
            };
            match parsed {
                Some((frame, size)) => {
                    frames.push(frame);
                    consumed += size;
                }
                None => break,
            }
        }
        if consumed > 0 {
            self.buffer.drain(..consumed);
            if let Some(progress) = self.array_progress.as_mut() {
                progress.cursor -= consumed;
            }
        }
        if frames.is_empty()
            && let Some(error) = self.pending_error.take()
        {
            return Err(error);
        }
        Ok(frames)
    }
}

/// Most arguments of a command that [`Decoder::peek_commands`] looks through.
pub const PEEK_MAX_ARGS: usize = 8;

/// `<marker><digits>\r\n` at `pos`; the number and the position after the line.
fn peek_header(buf: &[u8], pos: usize, marker: u8) -> Option<(usize, usize)> {
    if *buf.get(pos)? != marker {
        return None;
    }
    let mut value = 0usize;
    let mut cursor = pos + 1;
    let digits_from = cursor;
    loop {
        let byte = *buf.get(cursor)?;
        if byte == b'\r' {
            break;
        }
        if !byte.is_ascii_digit() || cursor - digits_from >= 9 {
            return None;
        }
        value = value * 10 + usize::from(byte - b'0');
        cursor += 1;
    }
    if cursor == digits_from || *buf.get(cursor + 1)? != b'\n' {
        return None;
    }
    Some((value, cursor + 2))
}

fn parse_array_header(input: &[u8], limits: Limits) -> Result<Option<(usize, usize)>, FrameError> {
    let line = match read_line(&input[1..], "Protocol error: too big mbulk count string") {
        Ok(result) => result,
        Err(ParseFailure::Incomplete) => return Ok(None),
        Err(ParseFailure::Invalid(error)) => return Err(error),
    };
    let (line, head) = line;
    let count = parse_decimal(line).ok_or(FrameError::Protocol(
        "Protocol error: invalid multibulk length",
    ))?;
    if count < 0 || count > i32::MAX as i64 {
        return Err(FrameError::Protocol(
            "Protocol error: invalid multibulk length",
        ));
    }
    if limits.unauthenticated && count > UNAUTHENTICATED_ARGC_LIMIT as i64 {
        return Err(FrameError::Protocol(
            "Protocol error: unauthenticated multibulk length",
        ));
    }
    Ok(Some((count as usize, head + 1)))
}

/// Format a floating point value using Valkey's shortest round-trip RESP representation.
/// Use the returned bytes when constructing [`Frame::Double`].
pub fn format_double(value: f64) -> Vec<u8> {
    if value.is_nan() {
        return b"nan".to_vec();
    }
    if value == f64::INFINITY {
        return b"inf".to_vec();
    }
    if value == f64::NEG_INFINITY {
        return b"-inf".to_vec();
    }
    let mut decimal = value.to_string();
    let negative = decimal.starts_with('-');
    if negative {
        decimal.remove(0);
    }
    let point = decimal.find('.').unwrap_or(decimal.len());
    let mut digits: String = decimal.chars().filter(|byte| *byte != '.').collect();
    let leading_zeroes = digits.bytes().take_while(|byte| *byte == b'0').count();
    let mut exponent = point as isize - leading_zeroes as isize - 1;
    digits.drain(..leading_zeroes);
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }
    if !(-5..17).contains(&exponent) {
        let mut output = Vec::with_capacity(digits.len() + 10);
        if negative {
            output.push(b'-');
        }
        output.push(digits.as_bytes()[0]);
        if digits.len() > 1 {
            output.push(b'.');
            output.extend_from_slice(&digits.as_bytes()[1..]);
        }
        output.push(b'e');
        output.push(if exponent < 0 { b'-' } else { b'+' });
        exponent = exponent.abs();
        output.extend_from_slice(exponent.to_string().as_bytes());
        output
    } else {
        value.to_string().into_bytes()
    }
}

#[derive(Debug)]
enum ParseFailure {
    Incomplete,
    Invalid(FrameError),
}

fn split_inline_valkey(input: &[u8]) -> Result<Vec<Vec<u8>>, ProtocolError> {
    let mut args = Vec::new();
    let mut i = 0;
    while i < input.len() {
        while i < input.len() && (input[i].is_ascii_whitespace() || input[i] == 0x0b) {
            i += 1;
        }
        if i == input.len() {
            break;
        }
        let mut arg = Vec::new();
        let mut in_double = false;
        let mut in_single = false;
        while i < input.len() {
            let byte = input[i];
            if in_double {
                if byte == b'\\'
                    && i + 3 < input.len()
                    && input[i + 1] == b'x'
                    && hex(input[i + 2]).is_some()
                    && hex(input[i + 3]).is_some()
                {
                    arg.push((hex(input[i + 2]).unwrap() << 4) | hex(input[i + 3]).unwrap());
                    i += 4;
                } else if byte == b'\\' && i + 2 < input.len() {
                    i += 1;
                    arg.push(match input[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 8,
                        b'a' => 7,
                        other => other,
                    });
                    i += 1;
                } else if byte == b'"' {
                    in_double = false;
                    i += 1;
                } else {
                    arg.push(byte);
                    i += 1;
                }
            } else if in_single {
                if byte == b'\\' && i + 2 < input.len() && input.get(i + 1) == Some(&b'\'') {
                    arg.push(b'\'');
                    i += 2;
                } else if byte == b'\'' {
                    in_single = false;
                    i += 1;
                } else {
                    arg.push(byte);
                    i += 1;
                }
            } else {
                match byte {
                    b' ' | b'\r' | b'\t' | 0 => break,
                    b'"' => {
                        in_double = true;
                        i += 1;
                    }
                    b'\'' => {
                        in_single = true;
                        i += 1;
                    }
                    _ => {
                        arg.push(byte);
                        i += 1;
                    }
                }
            }
        }
        if in_double || in_single {
            return Err(ProtocolError::UnbalancedQuotes);
        }
        args.push(arg);
        while i < input.len() && matches!(input[i], b' ' | b'\r' | b'\t' | 0) {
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

fn string2ll(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() || bytes.len() >= 21 {
        return None;
    }
    if bytes.len() == 1 && bytes[0].is_ascii_digit() {
        return Some(i64::from(bytes[0] - b'0'));
    }
    let (negative, digits) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else {
        (false, bytes)
    };
    if digits.is_empty() || !(b'1'..=b'9').contains(&digits[0]) {
        return None;
    }
    let mut value: u64 = 0;
    for digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value
            .checked_mul(10)?
            .checked_add(u64::from(digit - b'0'))?;
    }
    if negative {
        if value > (i64::MAX as u64) + 1 {
            None
        } else if value == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else {
            Some(-(value as i64))
        }
    } else {
        i64::try_from(value).ok()
    }
}

fn parse_frame(input: &[u8], limits: Limits, depth: usize) -> Result<(Frame, usize), ParseFailure> {
    if depth > 128 {
        return Err(ParseFailure::Invalid(FrameError::Protocol(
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
        _ => Err(ParseFailure::Invalid(FrameError::Protocol(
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
        return Err(ParseFailure::Invalid(FrameError::Protocol(
            "Protocol error: invalid bulk length",
        )));
    }
    if limits.unauthenticated && len as usize > UNAUTHENTICATED_BULK_LIMIT {
        return Err(ParseFailure::Invalid(FrameError::Protocol(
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
            return Err(ParseFailure::Invalid(FrameError::Protocol(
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
            return Err(ParseFailure::Invalid(FrameError::QueryBufferLimit));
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
        return Err(ParseFailure::Invalid(FrameError::Protocol(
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
        return Err(ParseFailure::Invalid(FrameError::Protocol(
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
            return Err(ParseFailure::Invalid(FrameError::Protocol(too_big_error)));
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

fn parse_decimal(bytes: &[u8]) -> Option<i64> {
    string2ll(bytes)
}

fn invalid_number() -> ParseFailure {
    ParseFailure::Invalid(FrameError::Protocol(
        "Protocol error: invalid multibulk length",
    ))
}

fn invalid_crlf() -> ParseFailure {
    ParseFailure::Invalid(FrameError::Protocol(
        "Protocol error: invalid CRLF in request",
    ))
}

/// Encode a RESP2/RESP3 frame.
pub fn encode(frame: &Frame, protocol: Protocol) -> Vec<u8> {
    let mut output = Vec::new();
    encode_into(frame, protocol, &mut output);
    output
}

/// RESP2 `+bytes\r\n` in one exactly sized allocation (same bytes as [`encode`] of
/// `Frame::SimpleString`, without building the frame).
pub fn encode_simple(bytes: &[u8]) -> Vec<u8> {
    encode_line(b'+', bytes)
}

/// RESP2 `-bytes\r\n` (same bytes as [`encode`] of `Frame::SimpleError`).
pub fn encode_error(bytes: &[u8]) -> Vec<u8> {
    encode_line(b'-', bytes)
}

/// RESP2 bulk string (same bytes as [`encode`] of `Frame::BulkString(Some(..))`).
pub fn encode_bulk(bytes: &[u8]) -> Vec<u8> {
    let mut output = Vec::with_capacity(bytes.len() + 16);
    encode_blob(b'$', bytes, &mut output);
    output
}

fn encode_line(marker: u8, bytes: &[u8]) -> Vec<u8> {
    let mut output = Vec::with_capacity(bytes.len() + 3);
    output.push(marker);
    output.extend_from_slice(bytes);
    output.extend_from_slice(b"\r\n");
    output
}

/// Reply protocol used by [`encode`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

/// Append a RESP2/RESP3 frame to an existing output buffer.
pub fn encode_into(frame: &Frame, protocol: Protocol, output: &mut Vec<u8>) {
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
            integer(*value, output);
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
    let mut digits = [0u8; 20];
    let mut value = value;
    let mut cursor = digits.len();
    loop {
        cursor -= 1;
        digits[cursor] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    output.extend_from_slice(&digits[cursor..]);
    output.extend_from_slice(b"\r\n");
}

fn integer(value: i64, output: &mut Vec<u8>) {
    let negative = value < 0;
    let mut magnitude = value.unsigned_abs();
    let mut digits = [0u8; 20];
    let mut cursor = digits.len();
    loop {
        cursor -= 1;
        digits[cursor] = b'0' + (magnitude % 10) as u8;
        magnitude /= 10;
        if magnitude == 0 {
            break;
        }
    }
    if negative {
        output.push(b'-');
    }
    output.extend_from_slice(&digits[cursor..]);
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

    fn feed_commands(decoder: &mut Decoder, input: &[u8]) -> Result<Vec<Command>, ProtocolError> {
        decoder.push_commands(input)?;
        let mut commands = Vec::new();
        while let Some(command) = decoder.next_command()? {
            commands.push(command);
        }
        Ok(commands)
    }

    fn error_body(error: &ProtocolError) -> Option<Vec<u8>> {
        error.wire_message().map(|message| {
            let mut body = Vec::new();
            message.write_to(&mut body);
            body
        })
    }

    #[test]
    fn decodes_resp2_and_resp3_frames() {
        let mut decoder = FrameDecoder::default();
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
        let mut decoder = FrameDecoder::default();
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
    fn frame_decoder_preserves_complete_frames_before_an_error() {
        let mut decoder = FrameDecoder::default();
        assert_eq!(
            decoder.feed(b"+OK\r\n?\r\n").unwrap(),
            vec![Frame::SimpleString(b"OK".to_vec())]
        );
        assert!(matches!(
            decoder.feed(b""),
            Err(FrameError::Protocol("Protocol error: invalid type byte"))
        ));
    }

    #[test]
    fn frame_decoder_caches_completed_array_elements_across_feeds() {
        let count = 20_000;
        let mut wire = format!("*{count}\r\n").into_bytes();
        for _ in 0..count {
            wire.extend_from_slice(b"$1\r\nx\r\n");
        }
        let mut decoder = FrameDecoder::default();
        let mut frames = Vec::new();
        for piece in wire.chunks(16 * 1024) {
            frames.extend(decoder.feed(piece).unwrap());
        }
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0],
            Frame::Array(Some(vec![Frame::BulkString(Some(b"x".to_vec())); count]))
        );
    }

    #[test]
    fn peek_commands_is_read_only_and_stops_at_incomplete_or_inline_input() {
        let mut decoder = Decoder::default();
        decoder
            .push_commands(b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\nv\r\n*1\r\n$4\r\nPING\r\nPING\r\n")
            .unwrap();
        let mut seen = Vec::new();
        decoder.peek_commands(16, |name, key| seen.push((name.to_vec(), key.to_vec())));
        assert_eq!(
            seen,
            vec![
                (b"GET".to_vec(), b"a".to_vec()),
                (b"SET".to_vec(), b"b".to_vec())
            ]
        );
        let mut limited = 0;
        decoder.peek_commands(1, |_, _| limited += 1);
        assert_eq!(limited, 1);
        // Nothing was consumed.
        let commands = feed_commands(&mut decoder, b"").unwrap();
        assert_eq!(commands.len(), 4);
        // A partial trailing command and a half-parsed state are ignored.
        let mut partial = Decoder::default();
        partial
            .push_commands(b"*2\r\n$3\r\nGET\r\n$5\r\nab")
            .unwrap();
        partial.peek_commands(16, |_, _| panic!("incomplete command"));
        assert!(partial.next_command().unwrap().is_none());
        partial.peek_commands(16, |_, _| panic!("half parsed command"));
    }

    #[test]
    fn resumes_bulk_and_inline_commands() {
        let mut decoder = Decoder::default();
        assert!(
            feed_commands(&mut decoder, b"*2\r\n$3\r\nSET\r\n$5\r\nva")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            feed_commands(&mut decoder, b"lue\r\nPING\r\n").unwrap(),
            vec![
                Command(vec![b"SET".to_vec(), b"value".to_vec()]),
                Command(vec![b"PING".to_vec()])
            ]
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET \"a b\" \"c\\x21\"\r\n").unwrap(),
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
            feed_commands(&mut decoder, b"*1\r\n+X\r\n")
                .unwrap_err()
                .wire_message()
                .map(|m| {
                    let mut out = Vec::new();
                    m.write_to(&mut out);
                    out
                })
                .as_deref(),
            Some(&b"ERR Protocol error: expected '$', got '+'"[..])
        );
        let mut decoder = Decoder::default();
        assert_eq!(
            feed_commands(&mut decoder, b"*x\r\n")
                .unwrap_err()
                .wire_message()
                .map(|m| {
                    let mut out = Vec::new();
                    m.write_to(&mut out);
                    out
                })
                .as_deref(),
            Some(&b"ERR Protocol error: invalid multibulk length"[..])
        );
        let mut line = vec![b'-'];
        ProtocolError::InvalidMultibulkLength
            .wire_message()
            .unwrap()
            .write_to(&mut line);
        line.extend_from_slice(b"\r\n");
        assert_eq!(line, b"-ERR Protocol error: invalid multibulk length\r\n");
    }

    #[test]
    fn preserves_unexpected_marker_bytes_in_error_reply() {
        let mut decoder = Decoder::default();
        let error = feed_commands(&mut decoder, b"*1\r\n\xff\r\n").unwrap_err();
        assert_eq!(
            error_body(&error).as_deref(),
            Some(&b"ERR Protocol error: expected '$', got '\xff'"[..])
        );
    }

    #[test]
    fn returns_commands_before_a_later_protocol_error() {
        let mut decoder = Decoder::default();
        decoder.push_commands(b"SET pk 1\r\n*x\r\n").unwrap();
        assert_eq!(
            decoder.next_command().unwrap(),
            Some(Command(vec![
                b"SET".to_vec(),
                b"pk".to_vec(),
                b"1".to_vec()
            ]))
        );
        assert_eq!(
            decoder
                .next_command()
                .unwrap_err()
                .wire_message()
                .map(|m| {
                    let mut out = Vec::new();
                    m.write_to(&mut out);
                    out
                })
                .as_deref(),
            Some(&b"ERR Protocol error: invalid multibulk length"[..])
        );
    }

    #[test]
    fn skips_non_positive_multibulk_counts_before_next_command() {
        let mut decoder = Decoder::default();
        decoder
            .push_commands(b"*0\r\n*-1\r\n*-5\r\nPING\r\n")
            .unwrap();
        assert_eq!(
            decoder.next_command().unwrap(),
            Some(Command(vec![b"PING".to_vec()]))
        );
        assert_eq!(decoder.next_command().unwrap(), None);
    }

    #[test]
    fn counts_scanned_command_bytes_without_rescanning_finished_arguments() {
        let mut wire = b"*256\r\n".to_vec();
        for _ in 0..256 {
            wire.extend_from_slice(b"$1024\r\n");
            wire.extend(std::iter::repeat_n(b'x', 1024));
            wire.extend_from_slice(b"\r\n");
        }
        let mut decoder = Decoder::default();
        for piece in wire.chunks(16 * 1024) {
            decoder.push_commands(piece).unwrap();
            while decoder.next_command().unwrap().is_some() {}
        }
        assert!(decoder.command_work_bytes() >= wire.len());
        assert!(decoder.command_work_bytes() <= wire.len() * 4);
    }

    #[test]
    fn changes_authentication_limits_between_commands() {
        let mut decoder = Decoder::new(Limits::unauthenticated());
        decoder
            .push_commands(b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n")
            .unwrap();
        let mut request = b"*2\r\n$3\r\nGET\r\n$20000\r\n".to_vec();
        request.extend(std::iter::repeat_n(b'x', 20_000));
        request.extend_from_slice(b"\r\n");
        decoder.push_commands(&request).unwrap();
        assert_eq!(decoder.next_command().unwrap().unwrap().args()[0], b"AUTH");
        decoder.set_authenticated(true);
        assert_eq!(decoder.next_command().unwrap().unwrap().args()[0], b"GET");
    }

    #[test]
    fn enforces_unauthenticated_limits_and_their_order() {
        let mut decoder = Decoder::new(Limits::unauthenticated());
        decoder.push_commands(b"*-1\r\n*11\r\n").unwrap();
        assert_eq!(
            decoder.next_command().unwrap_err(),
            ProtocolError::UnauthenticatedMultibulkLength
        );

        let mut decoder = Decoder::new(Limits::unauthenticated());
        let mut wire = b"*1\r\n$16385\r\n".to_vec();
        wire.extend(std::iter::repeat_n(b'x', 16_385));
        wire.extend_from_slice(b"\r\n");
        decoder.push_commands(&wire).unwrap();
        assert_eq!(
            decoder.next_command().unwrap_err(),
            ProtocolError::UnauthenticatedBulkLength
        );

        let mut decoder = Decoder::new(Limits::unauthenticated());
        decoder.push_commands(b"*10\r\n").unwrap();
        assert_eq!(decoder.next_command().unwrap(), None);

        let mut decoder = Decoder::new(Limits::unauthenticated());
        let mut wire = b"*1\r\n$16384\r\n".to_vec();
        wire.extend(std::iter::repeat_n(b'x', 16_384));
        wire.extend_from_slice(b"\r\n");
        decoder.push_commands(&wire).unwrap();
        assert_eq!(
            decoder.next_command().unwrap(),
            Some(Command(vec![vec![b'x'; 16_384]]))
        );
    }

    #[test]
    fn accepts_bulk_length_limit_and_rejects_one_byte_above_it() {
        let mut decoder = Decoder::default();
        decoder.push_commands(b"*1\r\n$536870912\r\n").unwrap();
        assert_eq!(decoder.next_command().unwrap(), None);
        let mut decoder = Decoder::default();
        decoder.push_commands(b"*1\r\n$536870913\r\n").unwrap();
        assert_eq!(
            decoder.next_command().unwrap_err(),
            ProtocolError::InvalidBulkLength
        );
    }

    #[test]
    fn query_buffer_limit_counts_only_unconsumed_command_bytes() {
        let limits = Limits {
            max_query_buffer_len: 1024,
            ..Limits::default()
        };
        let mut decoder = Decoder::new(limits);
        let mut wire = b"*4\r\n".to_vec();
        for _ in 0..3 {
            wire.extend_from_slice(b"$400\r\n");
            wire.extend(std::iter::repeat_n(b'x', 400));
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"$400\r\n");
        for part in wire.chunks(256) {
            decoder.push_commands(part).unwrap();
            while decoder.next_command().unwrap().is_some() {}
        }
        assert!(decoder.buffered_len() < 1024);

        let mut decoder = Decoder::new(limits);
        assert_eq!(
            decoder.push_commands(&[b"PING ".as_slice(), &vec![b'x'; 1024]].concat()),
            Err(ProtocolError::QueryBufferLimit)
        );
        assert_eq!(ProtocolError::QueryBufferLimit.wire_message(), None);
    }

    #[test]
    fn supports_mixed_inline_resp_and_empty_lines() {
        let mut decoder = Decoder::default();
        assert_eq!(
            feed_commands(&mut decoder, b"\n   \r\nPING\r\n*1\r\n$4\r\nPONG\r\n").unwrap(),
            vec![
                Command(vec![b"PING".to_vec()]),
                Command(vec![b"PONG".to_vec()]),
            ]
        );
    }

    #[test]
    fn inline_parser_matches_valkey_quote_and_escape_rules() {
        let mut decoder = Decoder::default();
        assert_eq!(
            feed_commands(&mut decoder, b"SET k a\\nb\r\n").unwrap()[0].args()[2],
            b"a\\nb"
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET k 'a\\nb'\r\n").unwrap()[0].args()[2],
            b"a\\nb"
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET k '\\x41'\r\n").unwrap()[0].args()[2],
            b"\\x41"
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET k \"foo\"bar\r\n").unwrap()[0].args()[2],
            b"foobar"
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET k a\"b c\"d\r\n").unwrap()[0].args()[2],
            b"ab cd"
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET k a\"b\r\n").unwrap_err(),
            ProtocolError::UnbalancedQuotes
        );
        decoder = Decoder::default();
        assert_eq!(
            feed_commands(&mut decoder, b"SET k a\x0cb\r\n").unwrap()[0].args()[2],
            b"a\x0cb"
        );
    }

    #[test]
    fn inline_vt_is_whitespace_and_trailing_single_quote_backslash_is_literal() {
        let mut decoder = Decoder::default();
        assert_eq!(
            feed_commands(&mut decoder, b"SET k \x0bv\r\n").unwrap()[0].args()[2],
            b"v"
        );
        assert_eq!(
            feed_commands(&mut decoder, b"SET k 'abc\\'\r\n").unwrap()[0].args()[2],
            b"abc\\"
        );
    }

    #[test]
    fn inline_nul_stays_stalled_after_following_packet() {
        let mut decoder = Decoder::default();
        decoder.push_commands(b"PING\0\n").unwrap();
        assert_eq!(decoder.next_command().unwrap(), None);
        decoder.push_commands(b"PING\r\n").unwrap();
        assert_eq!(decoder.next_command().unwrap(), None);
    }

    #[test]
    fn large_final_bulk_hands_off_buffer_and_idle_decoder_releases_capacity() {
        let body = vec![b'x'; 64 * 1024];
        let mut wire = b"*1\r\n$65536\r\n".to_vec();
        wire.extend_from_slice(&body);
        wire.extend_from_slice(b"\r\n");
        let mut decoder = Decoder::default();
        decoder.push_commands(&wire).unwrap();
        let command = decoder.next_command().unwrap().unwrap();
        assert_eq!(command.args()[0], body);
        assert!(decoder.buffer.is_empty());
        assert!(decoder.buffer.capacity() < body.len());

        let mut wire = b"*1\r\n$65536\r\n".to_vec();
        wire.extend_from_slice(&body);
        wire.extend_from_slice(b"\r\nPING\r\n");
        decoder.push_commands(&wire).unwrap();
        assert!(decoder.next_command().unwrap().is_some());
        assert!(decoder.next_command().unwrap().is_some());
        assert!(decoder.buffer.capacity() < body.len());
    }

    #[test]
    fn inline_and_pipeline_work_scale_linearly_at_two_and_four_times_size() {
        let sizes = [64 * 1024, 128 * 1024, 256 * 1024];
        let mut inline_work = Vec::new();
        let mut pipeline_work = Vec::new();
        for size in sizes {
            let mut blank_lines = vec![b'\n'; size];
            blank_lines.extend_from_slice(b"PING\r\n");
            let mut inline = Decoder::new(Limits::unauthenticated());
            inline.push_commands(&blank_lines).unwrap();
            assert_eq!(inline.next_command().unwrap().unwrap().args()[0], b"PING");
            inline_work.push(inline.command_work_bytes());

            let wire = b"*1\r\n$4\r\nPING\r\n".repeat(size / 14);
            let mut pipeline = Decoder::default();
            pipeline.push_commands(&wire).unwrap();
            while pipeline.next_command().unwrap().is_some() {}
            pipeline_work.push(pipeline.command_work_bytes());
        }
        assert!(inline_work[1] <= inline_work[0] * 3);
        assert!(inline_work[2] <= inline_work[0] * 5);
        assert!(pipeline_work[1] <= pipeline_work[0] * 3);
        assert!(pipeline_work[2] <= pipeline_work[0] * 5);
    }

    #[test]
    fn inline_and_bulk_count_strings_use_valkey_limits() {
        let mut decoder = Decoder::default();
        decoder.push_commands(&vec![b'x'; INLINE_LIMIT]).unwrap();
        assert_eq!(decoder.next_command().unwrap(), None);
        let mut decoder = Decoder::default();
        decoder
            .push_commands(&vec![b'x'; INLINE_LIMIT + 1])
            .unwrap();
        assert_eq!(
            decoder.next_command().unwrap_err(),
            ProtocolError::TooBigInlineRequest
        );

        let mut decoder = Decoder::default();
        let mut exact = vec![b'*'];
        exact.extend(std::iter::repeat_n(b'1', INLINE_LIMIT - 1));
        decoder.push_commands(&exact).unwrap();
        assert_eq!(decoder.next_command().unwrap(), None);
        let mut decoder = Decoder::default();
        let mut over = vec![b'*'];
        over.extend(std::iter::repeat_n(b'1', INLINE_LIMIT));
        decoder.push_commands(&over).unwrap();
        assert_eq!(
            decoder.next_command().unwrap_err(),
            ProtocolError::TooBigMultibulkCountString
        );
    }

    #[test]
    fn double_formatting_matches_valkey_special_values_and_numeric_shape() {
        assert_eq!(format_double(f64::INFINITY), b"inf");
        assert_eq!(format_double(f64::NEG_INFINITY), b"-inf");
        assert_eq!(format_double(f64::NAN), b"nan");
        assert_eq!(format_double(1.0), b"1");
        assert_eq!(format_double(0.00001), b"0.00001");
        for (value, expected) in [
            (1e300, &b"1e+300"[..]),
            (1e21, b"1e+21"),
            (1.5e-7, b"1.5e-7"),
            (f64::INFINITY, b"inf"),
            (f64::NEG_INFINITY, b"-inf"),
            (0.1, b"0.1"),
            ("3.141".parse::<f64>().unwrap(), b"3.141"),
            (1e16, b"10000000000000000"),
            (1e-5, b"0.00001"),
            (2.5e-320, b"2.5e-320"),
        ] {
            assert_eq!(format_double(value), expected, "value {value:?}");
        }
        let directory = format!("{}/tests/fixtures", env!("CARGO_MANIFEST_DIR"));
        assert_eq!(
            encode(
                &Frame::Double(format_double("3.141".parse().unwrap())),
                Protocol::Resp2
            ),
            std::fs::read(format!("{directory}/debug-double-resp2.reply")).unwrap()
        );
        assert_eq!(
            encode(
                &Frame::Double(format_double("3.141".parse().unwrap())),
                Protocol::Resp3
            ),
            std::fs::read(format!("{directory}/debug-double-resp3.reply")).unwrap()
        );
    }

    #[test]
    fn frame_errors_have_no_client_wire_message() {
        let mut decoder = FrameDecoder::default();
        assert!(matches!(
            decoder.feed(b"?\r\n"),
            Err(FrameError::Protocol(_))
        ));
        assert!(!format!("{}", ProtocolError::InvalidMultibulkLength).is_empty());
    }

    #[test]
    fn captured_valkey_client_cases_match_replies_and_stored_values() {
        let directory = format!("{}/tests/fixtures", env!("CARGO_MANIFEST_DIR"));
        for entry in std::fs::read_dir(&directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.extension().is_none_or(|ext| ext != "request") {
                continue;
            }
            let name = path.file_stem().unwrap().to_string_lossy();
            let request = std::fs::read(&path).unwrap();
            let expected_reply = std::fs::read(path.with_extension("reply")).unwrap();
            let expected_get = std::fs::read(path.with_extension("get")).unwrap();
            let mut decoder = if name.starts_with("unauth_") {
                Decoder::new(Limits::unauthenticated())
            } else {
                Decoder::default()
            };
            decoder.push_commands(&request).unwrap();
            let mut output = Vec::new();
            let mut store = None;
            loop {
                match decoder.next_command() {
                    Ok(Some(command)) => match command.args().first().map(Vec::as_slice) {
                        Some(b"SET") if command.args().len() == 3 => {
                            store = Some(command.args()[2].clone());
                            output.extend_from_slice(b"+OK\r\n");
                        }
                        Some(b"GET") => output.extend_from_slice(&encode(
                            &Frame::BulkString(store.clone()),
                            Protocol::Resp2,
                        )),
                        Some(b"STRLEN") => output.extend_from_slice(&encode(
                            &Frame::Integer(store.as_ref().map_or(0, |value| value.len()) as i64),
                            Protocol::Resp2,
                        )),
                        Some(b"PING") => output.extend_from_slice(b"+PONG\r\n"),
                        Some(b"ECHO") if command.args().len() == 2 => {
                            output.extend_from_slice(&encode(
                                &Frame::BulkString(Some(command.args()[1].clone())),
                                Protocol::Resp2,
                            ))
                        }
                        _ => panic!("unsupported captured command in {name}"),
                    },
                    Ok(None) => break,
                    Err(ProtocolError::QueryBufferLimit) => break,
                    Err(error) => {
                        if let Some(body) = error.wire_message() {
                            output.push(b'-');
                            body.write_to(&mut output);
                            output.extend_from_slice(b"\r\n");
                        }
                        break;
                    }
                }
            }
            assert_eq!(output, expected_reply, "captured Valkey reply for {name}");
            let get = encode(&Frame::BulkString(store), Protocol::Resp2);
            assert_eq!(get, expected_get, "captured Valkey stored value for {name}");
        }
    }

    #[test]
    fn direct_reply_encoders_match_the_frame_encoder() {
        for bytes in [&b""[..], b"OK", b"a\r\nb", &[0u8; 300][..]] {
            assert_eq!(
                encode_simple(bytes),
                encode(&Frame::SimpleString(bytes.to_vec()), Protocol::Resp2)
            );
            assert_eq!(
                encode_error(bytes),
                encode(&Frame::SimpleError(bytes.to_vec()), Protocol::Resp2)
            );
            assert_eq!(
                encode_bulk(bytes),
                encode(&Frame::BulkString(Some(bytes.to_vec())), Protocol::Resp2)
            );
        }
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

    #[test]
    fn encoder_emits_goldens_for_each_frame_variant_and_protocol() {
        let values = vec![
            Frame::SimpleString(b"OK".to_vec()),
            Frame::SimpleError(b"ERR".to_vec()),
            Frame::Integer(-2),
            Frame::BulkString(Some(b"x".to_vec())),
            Frame::BulkString(None),
            Frame::Array(Some(vec![Frame::Integer(1)])),
            Frame::Array(None),
            Frame::Boolean(false),
            Frame::Double(b"inf".to_vec()),
            Frame::BigNumber(b"12345678901234567890".to_vec()),
            Frame::BlobError(b"bad".to_vec()),
            Frame::Verbatim {
                format: *b"txt",
                data: b"x".to_vec(),
            },
            Frame::Map(vec![(
                Frame::BulkString(Some(b"k".to_vec())),
                Frame::Integer(1),
            )]),
            Frame::Set(vec![Frame::Integer(1)]),
            Frame::Push(vec![Frame::BulkString(Some(b"x".to_vec()))]),
            Frame::Attribute {
                pairs: vec![(Frame::BulkString(Some(b"k".to_vec())), Frame::Integer(1))],
                data: Box::new(Frame::BulkString(Some(b"x".to_vec()))),
            },
            Frame::Null,
        ];
        let resp2 = [
            b"+OK\r\n".as_slice(),
            b"-ERR\r\n",
            b":-2\r\n",
            b"$1\r\nx\r\n",
            b"$-1\r\n",
            b"*1\r\n:1\r\n",
            b"*-1\r\n",
            b":0\r\n",
            b"$3\r\ninf\r\n",
            b"$20\r\n12345678901234567890\r\n",
            b"-bad\r\n",
            b"$1\r\nx\r\n",
            b"*2\r\n$1\r\nk\r\n:1\r\n",
            b"*1\r\n:1\r\n",
            b"*1\r\n$1\r\nx\r\n",
            b"$1\r\nx\r\n",
            b"$-1\r\n",
        ];
        let resp3 = [
            b"+OK\r\n".as_slice(),
            b"-ERR\r\n",
            b":-2\r\n",
            b"$1\r\nx\r\n",
            b"_\r\n",
            b"*1\r\n:1\r\n",
            b"_\r\n",
            b"#f\r\n",
            b",inf\r\n",
            b"(12345678901234567890\r\n",
            b"!3\r\nbad\r\n",
            b"=5\r\ntxt:x\r\n",
            b"%1\r\n$1\r\nk\r\n:1\r\n",
            b"~1\r\n:1\r\n",
            b">1\r\n$1\r\nx\r\n",
            b"|1\r\n$1\r\nk\r\n:1\r\n$1\r\nx\r\n",
            b"_\r\n",
        ];
        for ((value, expected2), expected3) in values.iter().zip(resp2).zip(resp3) {
            assert_eq!(encode(value, Protocol::Resp2), expected2);
            assert_eq!(encode(value, Protocol::Resp3), expected3);
        }
    }

    proptest! {
        #[test]
        fn every_single_split_resumes_to_same_pipeline(commands in prop::collection::vec(prop::collection::vec(prop::collection::vec(any::<u8>(), 0..48), 1..8), 1..5)) {
            let mut wire = Vec::new();
            let expected = commands.iter().map(|args| Command(args.clone())).collect::<Vec<_>>();
            for args in &commands {
                wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
                for arg in args {
                    wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
                    wire.extend_from_slice(arg);
                    wire.extend_from_slice(b"\r\n");
                }
            }
            for split in 0..=wire.len() {
                let mut decoder = Decoder::default();
                let first = feed_commands(&mut decoder, &wire[..split]).unwrap();
                let second = feed_commands(&mut decoder, &wire[split..]).unwrap();
                prop_assert_eq!(first.into_iter().chain(second).collect::<Vec<_>>(), expected.clone());
            }
        }

        #[test]
        fn valkey_sdscatrepr_quoted_inline_arguments_round_trip(value in prop::collection::vec(any::<u8>(), 0..256)) {
            let mut wire = b"ECHO ".to_vec();
            wire.extend_from_slice(&sdscatrepr(&value));
            wire.extend_from_slice(b"\r\n");
            let mut decoder = Decoder::default();
            let commands = feed_commands(&mut decoder, &wire).unwrap();
            prop_assert_eq!(commands, vec![Command(vec![b"ECHO".to_vec(), value])]);
        }
    }

    fn sdscatrepr(value: &[u8]) -> Vec<u8> {
        let mut output = vec![b'"'];
        for byte in value {
            match byte {
                b'\\' | b'"' => {
                    output.push(b'\\');
                    output.push(*byte);
                }
                b'\n' => output.extend_from_slice(b"\\n"),
                b'\r' => output.extend_from_slice(b"\\r"),
                b'\t' => output.extend_from_slice(b"\\t"),
                7 => output.extend_from_slice(b"\\a"),
                8 => output.extend_from_slice(b"\\b"),
                32..=126 => output.push(*byte),
                other => output.extend_from_slice(format!("\\x{other:02x}").as_bytes()),
            }
        }
        output.push(b'"');
        output
    }
}
