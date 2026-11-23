//! A small RESP2 client over `std::net`, usable on Linux and Windows.
//!
//! Only the reply types the load generator needs are implemented:
//! simple strings, errors, integers, bulk strings and arrays (including null
//! bulk/array). RESP3 is not used by the gate servers.

use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
}

impl Reply {
    pub fn is_error(&self) -> bool {
        matches!(self, Reply::Error(_))
    }

    pub fn error_text(&self) -> Option<String> {
        match self {
            Reply::Error(e) => Some(String::from_utf8_lossy(e).into_owned()),
            _ => None,
        }
    }
}

/// Encode one command as a RESP array of bulk strings.
pub fn encode_command<'a, I>(args: I) -> Vec<u8>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let args: Vec<&[u8]> = args.into_iter().collect();
    let mut out = Vec::with_capacity(16 + args.iter().map(|a| a.len() + 16).sum::<usize>());
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn read_line<R: BufRead>(r: &mut R) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let n = r.read_until(b'\n', &mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed while reading a RESP line",
        ));
    }
    if line.len() < 2 || !line.ends_with(b"\r\n") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RESP line does not end with CRLF",
        ));
    }
    line.truncate(line.len() - 2);
    Ok(line)
}

fn parse_int(line: &[u8]) -> io::Result<i64> {
    let text = std::str::from_utf8(line)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 RESP integer"))?;
    text.parse::<i64>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("bad RESP integer {text:?}"),
        )
    })
}

/// Parse one RESP2 reply from `r`.
pub fn parse_reply<R: BufRead>(r: &mut R) -> io::Result<Reply> {
    let line = read_line(r)?;
    let Some((&kind, rest)) = line.split_first() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty RESP line",
        ));
    };
    match kind {
        b'+' => Ok(Reply::Simple(rest.to_vec())),
        b'-' => Ok(Reply::Error(rest.to_vec())),
        b':' => Ok(Reply::Integer(parse_int(rest)?)),
        b'$' => {
            let n = parse_int(rest)?;
            if n < 0 {
                return Ok(Reply::Bulk(None));
            }
            let n = n as usize;
            let mut buf = vec![0u8; n + 2];
            r.read_exact(&mut buf)?;
            if !buf.ends_with(b"\r\n") {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "bulk string does not end with CRLF",
                ));
            }
            buf.truncate(n);
            Ok(Reply::Bulk(Some(buf)))
        }
        b'*' => {
            let n = parse_int(rest)?;
            if n < 0 {
                return Ok(Reply::Array(None));
            }
            let mut items = Vec::with_capacity(n as usize);
            for _ in 0..n {
                items.push(parse_reply(r)?);
            }
            Ok(Reply::Array(Some(items)))
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown RESP type byte {:?}", other as char),
        )),
    }
}

pub struct Conn {
    write: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Conn {
    pub fn connect(addr: &str) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Self {
            write: stream,
            reader,
        })
    }

    pub fn send_raw(&mut self, buf: &[u8]) -> io::Result<()> {
        self.write.write_all(buf)
    }

    pub fn send(&mut self, args: &[&[u8]]) -> io::Result<()> {
        let buf = encode_command(args.iter().copied());
        self.write.write_all(&buf)
    }

    pub fn read(&mut self) -> io::Result<Reply> {
        parse_reply(&mut self.reader)
    }

    pub fn round_trip(&mut self, args: &[&[u8]]) -> io::Result<Reply> {
        self.send(args)?;
        self.read()
    }

    pub fn set_read_timeout(&mut self, timeout: Option<std::time::Duration>) -> io::Result<()> {
        self.write.set_read_timeout(timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn parse(bytes: &[u8]) -> io::Result<Reply> {
        let mut c = Cursor::new(bytes.to_vec());
        parse_reply(&mut c)
    }

    #[test]
    fn encodes_a_command() {
        let got = encode_command([b"HGET".as_slice(), b"k".as_slice(), b"f".as_slice()]);
        assert_eq!(got, b"*3\r\n$4\r\nHGET\r\n$1\r\nk\r\n$1\r\nf\r\n");
    }

    #[test]
    fn parses_simple_error_integer() {
        assert_eq!(parse(b"+OK\r\n").unwrap(), Reply::Simple(b"OK".to_vec()));
        assert_eq!(
            parse(b"-ERR nope\r\n").unwrap(),
            Reply::Error(b"ERR nope".to_vec())
        );
        assert_eq!(parse(b":123\r\n").unwrap(), Reply::Integer(123));
    }

    #[test]
    fn parses_bulk_and_null() {
        assert_eq!(
            parse(b"$5\r\nhello\r\n").unwrap(),
            Reply::Bulk(Some(b"hello".to_vec()))
        );
        assert_eq!(parse(b"$0\r\n\r\n").unwrap(), Reply::Bulk(Some(Vec::new())));
        assert_eq!(parse(b"$-1\r\n").unwrap(), Reply::Bulk(None));
    }

    #[test]
    fn parses_arrays_and_pipelined_replies() {
        let bytes = b"*2\r\n$3\r\nfoo\r\n:7\r\n+OK\r\n";
        let mut c = Cursor::new(bytes.to_vec());
        let first = parse_reply(&mut c).unwrap();
        assert_eq!(
            first,
            Reply::Array(Some(vec![
                Reply::Bulk(Some(b"foo".to_vec())),
                Reply::Integer(7)
            ]))
        );
        assert_eq!(parse_reply(&mut c).unwrap(), Reply::Simple(b"OK".to_vec()));
        assert!(parse_reply(&mut c).is_err());
    }

    #[test]
    fn rejects_malformed_frames() {
        assert!(parse(b"$5\r\nhelloX\r\n").is_err());
        assert!(parse(b"?\r\n").is_err());
        assert!(parse(b"+OK\n").is_err());
    }
}
