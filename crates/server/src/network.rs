use super::propagation;
use super::{
    Client, Decoder, Duration, Events, Instant, Interest, Poll, Server, TcpListener, Token,
};
use std::io::{self, Read, Write};
use std::net::SocketAddr;

pub(super) const READ_BUFFER_SIZE: usize = 16 * 1024;
pub(super) const OUTPUT_BUFFER_LIMIT: usize = 1024 * 1024 * 1024;

pub(super) fn can_buffer_reply(queued: usize, incoming: usize, limit: usize) -> bool {
    queued
        .checked_add(incoming)
        .is_some_and(|total| total <= limit)
}

pub(super) fn read_once<R: Read>(reader: &mut R, buffer: &mut [u8]) -> io::Result<usize> {
    reader.read(buffer)
}

pub(super) fn run() -> io::Result<()> {
    let mut addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--bind" => {
                let host = it.next().unwrap_or_else(|| "127.0.0.1".into());
                addr = format!("{host}:{}", addr.port()).parse().unwrap_or(addr)
            }
            "--port" => {
                if let Some(p) = it.next().and_then(|x| x.parse().ok()) {
                    addr.set_port(p)
                }
            }
            _ => {}
        }
    }
    let mut listener = TcpListener::bind(addr)?;
    let mut poll = Poll::new()?;
    poll.registry()
        .register(&mut listener, Token(0), Interest::READABLE)?;
    let mut events = Events::with_capacity(1024);
    let mut server = Server::new();
    loop {
        poll.poll(&mut events, Some(Duration::from_millis(100)))?;
        server.durability();
        let ready: Vec<_> = events
            .iter()
            .map(|e| (e.token(), e.is_readable(), e.is_writable()))
            .collect();
        for (token, rd, wr) in ready {
            if token == Token(0) {
                loop {
                    match listener.accept() {
                        Ok((mut s, _)) => {
                            let id = server.next_token;
                            server.next_token += 1;
                            let t = Token(id);
                            let _ = s.set_nodelay(true);
                            poll.registry().register(&mut s, t, Interest::READABLE)?;
                            server.clients.insert(
                                id,
                                Client {
                                    socket: s,
                                    decoder: Decoder::default(),
                                    db: 0,
                                    output: Vec::new(),
                                    written: 0,
                                    held: Vec::new(),
                                    id: server.next_id,
                                    name: None,
                                    replica: false,
                                    close_after_reply: false,
                                },
                            );
                            server.next_id += 1
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) => return Err(e),
                    }
                }
                continue;
            }
            let Some(mut c) = server.clients.remove(&token.0) else {
                continue;
            };
            let mut close = false;
            if rd {
                let mut buf = [0; READ_BUFFER_SIZE];
                match read_once(&mut c.socket, &mut buf) {
                    Ok(0) => close = true,
                    Ok(n) => {
                        if c.decoder.push_commands(&buf[..n]).is_err() {
                            close = true;
                        } else {
                            loop {
                                match c.decoder.next_command() {
                                    Ok(Some(cmd)) => {
                                        let r = server.execute(&mut c, cmd);
                                        if !can_buffer_reply(
                                            c.output.len(),
                                            r.len(),
                                            OUTPUT_BUFFER_LIMIT,
                                        ) {
                                            close = true;
                                            break;
                                        }
                                        let end = c.output.len() + r.len();
                                        c.output.extend(r);
                                        c.held.push((end, server.current_offset));
                                        if c.close_after_reply {
                                            close = true;
                                            break;
                                        }
                                    }
                                    Ok(None) => break,
                                    Err(e) => {
                                        let mut r = vec![b'-'];
                                        if let Some(m) = e.wire_message() {
                                            m.write_to(&mut r)
                                        } else {
                                            r.extend(b"ERR Protocol error")
                                        }
                                        r.extend(b"\r\n");
                                        c.output.extend(r);
                                        close = true;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => close = true,
                }
            }
            if wr || !c.output.is_empty() {
                let release_end =
                    propagation::releasable_end(&c.held, server.fsynced_offset, c.written);
                while c.written < release_end {
                    match c.socket.write(&c.output[c.written..release_end]) {
                        Ok(0) => {
                            close = true;
                            break;
                        }
                        Ok(n) => c.written += n,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => {
                            close = true;
                            break;
                        }
                    }
                }
            }
            c.held
                .retain(|(end, off)| *off > server.fsynced_offset || *end > c.written);
            if c.written == c.output.len() {
                c.output.clear();
                c.written = 0;
                c.held.clear()
            }
            if close {
                continue;
            }
            let interest = if c.output.is_empty() {
                Interest::READABLE
            } else {
                Interest::READABLE | Interest::WRITABLE
            };
            poll.registry().reregister(&mut c.socket, token, interest)?;
            server.clients.insert(token.0, c);
            if server.shutdown {
                return Ok(());
            }
        }
        for (id, client) in &mut server.clients {
            if client.written < client.output.len() {
                poll.registry().reregister(
                    &mut client.socket,
                    Token(*id),
                    Interest::READABLE | Interest::WRITABLE,
                )?;
            }
        }
        server.expire_cycle(false);
        if server.last_slow_expire.elapsed() >= Duration::from_millis(100) {
            server.expire_cycle(true);
            server.last_slow_expire = Instant::now()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn read_once_never_reads_past_the_event_buffer() {
        let mut input = Cursor::new(b"one event".to_vec());
        let mut buffer = [0; 4];
        assert_eq!(read_once(&mut input, &mut buffer).unwrap(), 4);
        assert_eq!(&buffer, b"one ");
    }

    #[test]
    fn output_buffer_limit_rejects_growth_beyond_configured_cap() {
        assert!(can_buffer_reply(4, 4, 8));
        assert!(!can_buffer_reply(4, 5, 8));
        assert!(!can_buffer_reply(usize::MAX, 1, usize::MAX));
    }
}
