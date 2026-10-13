#![forbid(unsafe_code)]

use keyspace::Encoding;
use keyspace::KvStore;
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use resp::{Command, Decoder, Frame, Protocol, encode};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DB_COUNT: usize = 16;
struct Client {
    socket: TcpStream,
    decoder: Decoder,
    db: u32,
    output: Vec<u8>,
    written: usize,
    held: Vec<(usize, u64)>,
    id: u64,
    name: Option<Vec<u8>>,
    replica: bool,
}
#[derive(Default)]
struct CommandStats {
    calls: u64,
    usec: u64,
}
struct Server {
    store: KvStore,
    clients: HashMap<usize, Client>,
    next_token: usize,
    next_id: u64,
    total_commands: u64,
    hits: u64,
    misses: u64,
    expired_keys: u64,
    stats: HashMap<String, CommandStats>,
    propagated: Vec<Vec<Vec<u8>>>,
    fsynced_offset: u64,
    current_offset: u64,
    shutdown: bool,
    random_counter: u64,
    last_slow_expire: Instant,
    expire_cursors: [usize; DB_COUNT],
}
impl Server {
    fn new() -> Self {
        Self {
            store: KvStore::new(),
            clients: HashMap::new(),
            next_token: 1,
            next_id: 1,
            total_commands: 0,
            hits: 0,
            misses: 0,
            expired_keys: 0,
            stats: HashMap::new(),
            propagated: Vec::new(),
            fsynced_offset: 0,
            current_offset: 0,
            shutdown: false,
            random_counter: 0,
            last_slow_expire: Instant::now(),
            expire_cursors: [0; DB_COUNT],
        }
    }
    // Single phase-3 propagation seam.
    fn propagate(&mut self, command: Vec<Vec<u8>>) {
        let wire = array(&command);
        self.propagated.push(command);
        for client in self.clients.values_mut().filter(|client| client.replica) {
            client.output.extend_from_slice(&wire);
            client.held.push((client.output.len(), self.current_offset));
        }
    }
    // Phase 2 durability placeholder: released offsets advance at the barrier.
    fn durability(&mut self) {
        self.fsynced_offset = self.current_offset;
    }
    fn expire_cycle(&mut self, slow: bool) {
        let now = unix_ms();
        for i in 0..DB_COUNT {
            let db = self.store.db(i as u32).expect("database index");
            let rounds = if slow { 100 } else { 1 };
            let mut expired = Vec::new();
            for _ in 0..rounds {
                self.expire_cursors[i] = db.scan_keys(self.expire_cursors[i], |db, k| {
                    if db.expire(k).is_some_and(|t| t <= now) {
                        expired.push(k.to_vec());
                    }
                });
            }
            self.expired_keys += expired.len() as u64;
            for k in expired {
                db.delete(&k);
            }
        }
    }
    fn execute(&mut self, client: &mut Client, command: Command) -> Vec<u8> {
        let Some(cmd) = command.0.first() else {
            return err(b"ERR empty command");
        };
        let name = String::from_utf8_lossy(cmd).to_ascii_lowercase();
        let args = &command.0;
        self.total_commands += 1;
        self.current_offset += 1;
        let began = Instant::now();
        let out = match name.as_str() {
            "ping" => {
                if args.len() == 1 {
                    simple(b"PONG")
                } else if args.len() == 2 {
                    bulk(&args[1])
                } else {
                    arity("ping")
                }
            }
            "echo" => {
                if args.len() == 2 {
                    bulk(&args[1])
                } else {
                    arity("echo")
                }
            }
            "quit" => simple(b"OK"),
            "shutdown" => {
                self.shutdown = true;
                simple(b"OK")
            }
            "sync" | "psync" => {
                client.replica = true;
                let mut reply = b"$0\r\n".to_vec();
                reply.extend(array(&[
                    b"SELECT".to_vec(),
                    client.db.to_string().into_bytes(),
                ]));
                reply
            }
            "select" => match args.get(1).and_then(|v| u64v(v)) {
                Some(n) if n < 16 => {
                    client.db = n as u32;
                    simple(b"OK")
                }
                Some(_) => err(b"ERR DB index is out of range"),
                None if args.len() == 2 => err(b"ERR invalid DB index"),
                _ => arity("select"),
            },
            "set" => self.set(client.db, args),
            "setbit" => self.setbit(client.db, args),
            "getbit" => self.getbit(client.db, args),
            "get" => self.get(client.db, args),
            "getset" => self.getset(client.db, args),
            "mget" => self.mget(client.db, args),
            "mset" => self.mset(client.db, args),
            "msetnx" => self.msetnx(client.db, args),
            "msetex" => self.msetex(client.db, args),
            "setnx" => self.setnx(client.db, args),
            "setex" | "psetex" => self.setex(client.db, args, name == "psetex"),
            "append" => self.append(client.db, args),
            "strlen" => self.strlen(client.db, args),
            "getrange" => self.getrange(client.db, args),
            "substr" => self.getrange(client.db, args),
            "setrange" => self.setrange(client.db, args),
            "incr" | "decr" | "incrby" | "decrby" => self.incr(client.db, args, &name),
            "incrbyfloat" => self.incrfloat(client.db, args),
            "getdel" => self.getdel(client.db, args),
            "getex" => self.getex(client.db, args),
            "delifeq" => self.delifeq(client.db, args),
            "lcs" => self.lcs(client.db, args),
            "del" | "unlink" => self.del(client.db, args),
            "exists" => self.exists(client.db, args),
            "type" => self.typ(client.db, args),
            "dbsize" => self.dbsize(client.db, args),
            "flushdb" | "flushall" => self.flush(client.db, &name, args),
            "rename" | "renamenx" => self.rename(client.db, args, name == "renamenx"),
            "copy" => self.copy(client.db, args),
            "move" => self.move_db(client.db, args),
            "swapdb" => self.swapdb(args),
            "expire" | "pexpire" | "expireat" | "pexpireat" => self.expire(client.db, args, &name),
            "expiretime" | "pexpiretime" => self.expiretime(client.db, args, name == "pexpiretime"),
            "ttl" | "pttl" => self.ttl(client.db, args, name == "pttl"),
            "persist" => self.persist(client.db, args),
            "keys" => self.keys(client.db, args),
            "randomkey" => self.randomkey(client.db, args),
            "scan" => self.scan(client.db, args),
            "object" => self.object(client.db, args),
            "memory" => self.memory(client.db, args),
            "dump" => self.dump(client.db, args),
            "restore" => self.restore(client.db, args),
            "time" => self.time(args),
            "client" => self.client(client, args),
            "config" => self.config(args),
            "info" => self.info(args),
            "command" => self.command_info(args),
            "function" if args.get(1).is_some_and(|v| eq(v, b"flush")) => simple(b"OK"),
            "sadd" | "lpush" | "rpush" | "rpop" | "lrange" | "hset" => {
                self.opaque(client.db, args, &name)
            }
            _ => unknown_command(args),
        };
        let stat = self.stats.entry(name).or_default();
        stat.calls += 1;
        stat.usec += began.elapsed().as_micros() as u64;
        out
    }
    fn set(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("set");
        }
        let mut ttl = None;
        let mut pxat_option = None;
        let (mut nx, mut xx, mut get) = (false, false, false);
        let mut ifeq = None;
        let mut i = 3;
        while i < a.len() {
            if eq(&a[i], b"nx") {
                nx = true;
                i += 1
            } else if eq(&a[i], b"xx") {
                xx = true;
                i += 1
            } else if eq(&a[i], b"get") {
                get = true;
                i += 1
            } else if eq(&a[i], b"ifeq") {
                if i + 1 >= a.len() || ifeq.is_some() {
                    return syntax();
                }
                ifeq = Some(a[i + 1].clone());
                i += 2
            } else if eq(&a[i], b"keepttl") {
                ttl = self.store.db(db).and_then(|d| d.expire(&a[1]));
                i += 1
            } else if [b"ex".as_slice(), b"px", b"exat", b"pxat"]
                .iter()
                .any(|x| eq(&a[i], x))
            {
                if i + 1 >= a.len() {
                    return syntax();
                }
                let Some(n) = i64v(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                let absolute = eq(&a[i], b"exat") || eq(&a[i], b"pxat");
                let scale = if eq(&a[i], b"ex") || eq(&a[i], b"exat") {
                    1000
                } else {
                    1
                };
                let Some(t) = n.checked_mul(scale) else {
                    return err(b"ERR invalid expire time in 'set' command");
                };
                let deadline = if absolute {
                    t
                } else if let Some(deadline) = unix_ms().checked_add(t) {
                    deadline
                } else {
                    return err(b"ERR invalid expire time in 'set' command");
                };
                if deadline <= unix_ms() {
                    return err(b"ERR invalid expire time in 'set' command");
                }
                ttl = Some(deadline);
                if eq(&a[i], b"pxat") {
                    pxat_option = Some(a[i].clone());
                }
                i += 2
            } else {
                return syntax();
            }
        }
        if ifeq.is_some() && (nx || xx) {
            return syntax();
        }
        let current = self.value(db, &a[1]);
        if (get || ifeq.is_some()) && current.is_err() {
            return wrong();
        }
        let old = current.ok().flatten();
        if ifeq
            .as_ref()
            .is_some_and(|expected| old.as_deref() != Some(expected.as_slice()))
        {
            return if get {
                old.map_or_else(null, |v| bulk(&v))
            } else {
                null()
            };
        }
        if (nx && old.is_some()) || (xx && old.is_none()) {
            return if get {
                old.map_or_else(null, |v| bulk(&v))
            } else {
                null()
            };
        }
        self.store.db(db).unwrap().set(&a[1], &a[2], ttl);
        let mut p = vec![b"SET".to_vec(), a[1].clone(), a[2].clone()];
        if let Some(t) = ttl {
            p.extend([
                pxat_option.unwrap_or_else(|| b"PXAT".to_vec()),
                t.to_string().into_bytes(),
            ])
        }
        self.propagate(p);
        if get {
            old.map_or_else(null, |v| bulk(&v))
        } else {
            simple(b"OK")
        }
    }
    fn get(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("get");
        }
        match self.value(db, &a[1]) {
            Ok(Some(v)) => bulk(&v),
            Ok(None) => null(),
            Err(()) => wrong(),
        }
    }
    fn value(&mut self, db: u32, k: &[u8]) -> Result<Option<Vec<u8>>, ()> {
        let d = self.store.db(db).unwrap();
        if d.expire(k).is_some_and(|t| t <= unix_ms()) {
            d.delete(k);
            self.expired_keys += 1;
        }
        let v = d.get(k);
        if v.is_some() {
            self.hits += 1
        } else {
            self.misses += 1
        }
        match v {
            Some(v) if v.starts_with(b"\0FKTYPE:") => Err(()),
            x => Ok(x),
        }
    }
    fn getset(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("getset");
        }
        let old = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(x) => x,
        };
        self.store.db(db).unwrap().set(&a[1], &a[2], None);
        self.propagate(vec![b"SET".to_vec(), a[1].clone(), a[2].clone()]);
        old.map_or_else(null, |v| bulk(&v))
    }
    fn mget(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("mget");
        }
        let vals = a[1..]
            .iter()
            .map(|k| match self.value(db, k) {
                Ok(Some(v)) => Some(v),
                _ => None,
            })
            .collect::<Vec<_>>();
        array_nullable(&vals)
    }
    fn mset(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 || a.len().is_multiple_of(2) {
            return arity("mset");
        }
        for p in a[1..].as_chunks::<2>().0 {
            self.store.db(db).unwrap().set(&p[0], &p[1], None);
            self.propagate(vec![b"SET".to_vec(), p[0].clone(), p[1].clone()])
        }
        simple(b"OK")
    }
    fn msetnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 || a.len().is_multiple_of(2) {
            return arity("msetnx");
        }
        if a[1..]
            .as_chunks::<2>()
            .0
            .iter()
            .any(|p| self.value(db, &p[0]).ok().flatten().is_some())
        {
            return integer(0);
        }
        for p in a[1..].as_chunks::<2>().0 {
            self.store.db(db).unwrap().set(&p[0], &p[1], None)
        }
        integer(1)
    }
    fn msetex(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 4 {
            return arity("msetex");
        }
        let Some(count) = i64v(&a[1]) else {
            return err(b"ERR invalid numkeys value or out of range");
        };
        if count < 1 || count > i32::MAX as i64 {
            return err(b"ERR invalid numkeys value or out of range");
        }
        let pairs_end = 2usize.saturating_add((count as usize).saturating_mul(2));
        if pairs_end > a.len() {
            return syntax();
        }
        let tail = &a[pairs_end..];
        let (mut nx, mut xx, mut keep, mut expiry) = (false, false, false, None);
        let mut i = 0;
        while i < tail.len() {
            if eq(&tail[i], b"nx") && !nx && !xx {
                nx = true;
                i += 1;
            } else if eq(&tail[i], b"xx") && !nx && !xx {
                xx = true;
                i += 1;
            } else if eq(&tail[i], b"keepttl") && !keep && expiry.is_none() {
                keep = true;
                i += 1;
            } else if !keep
                && [b"ex".as_slice(), b"px", b"exat", b"pxat"]
                    .iter()
                    .any(|x| eq(&tail[i], x))
                && expiry.is_none()
                && i + 1 < tail.len()
            {
                let option = tail[i].to_ascii_lowercase();
                let Some(t) = i64v(&tail[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                let seconds = eq(&option, b"ex") || eq(&option, b"exat");
                if t <= 0 {
                    return err(b"ERR invalid expire time in 'msetex' command");
                }
                let raw = t.saturating_mul(if seconds { 1000 } else { 1 });
                let deadline = if eq(&option, b"exat") || eq(&option, b"pxat") {
                    raw
                } else {
                    unix_ms().saturating_add(raw)
                };
                expiry = Some((deadline, option));
                i += 2;
            } else {
                return syntax();
            }
        }
        let pairs = &a[2..pairs_end];
        if nx
            && pairs
                .as_chunks::<2>()
                .0
                .iter()
                .any(|p| self.value(db, &p[0]).ok().flatten().is_some())
        {
            return integer(0);
        }
        if xx
            && pairs
                .as_chunks::<2>()
                .0
                .iter()
                .any(|p| self.value(db, &p[0]).ok().flatten().is_none())
        {
            return integer(0);
        }
        let mut propagated = vec![b"MSETEX".to_vec(), a[1].clone()];
        for p in pairs.as_chunks::<2>().0 {
            let ttl = if let Some((deadline, _)) = expiry {
                Some(deadline)
            } else if keep {
                self.store.db(db).unwrap().expire(&p[0])
            } else {
                None
            };
            self.store.db(db).unwrap().set(&p[0], &p[1], ttl);
            propagated.extend([p[0].clone(), p[1].clone()]);
        }
        if let Some((deadline, option)) = expiry {
            if !eq(&option, b"pxat") {
                propagated.extend([b"PXAT".to_vec(), deadline.to_string().into_bytes()]);
            } else {
                propagated.extend([option, deadline.to_string().into_bytes()]);
            }
        } else if keep {
            propagated.push(b"KEEPTTL".to_vec());
        }
        if nx {
            propagated.push(b"NX".to_vec());
        } else if xx {
            propagated.push(b"XX".to_vec());
        }
        self.propagate(propagated);
        integer(1)
    }
    fn setnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("setnx");
        }
        if self.value(db, &a[1]).ok().flatten().is_some() {
            integer(0)
        } else {
            self.store.db(db).unwrap().set(&a[1], &a[2], None);
            integer(1)
        }
    }
    fn setex(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        let n = if ms { "psetex" } else { "setex" };
        if a.len() != 4 {
            return arity(n);
        }
        let Some(t) = i64v(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        if t <= 0 {
            return err(b"ERR invalid expire time in 'setex' command");
        }
        let deadline = unix_ms().saturating_add(t.saturating_mul(if ms { 1 } else { 1000 }));
        self.store.db(db).unwrap().set(&a[1], &a[3], Some(deadline));
        self.propagate(vec![
            b"SET".to_vec(),
            a[1].clone(),
            a[3].clone(),
            b"PXAT".to_vec(),
            deadline.to_string().into_bytes(),
        ]);
        simple(b"OK")
    }
    fn append(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("append");
        }
        let mut v = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(x) => x.unwrap_or_default(),
        };
        v.extend(&a[2]);
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(db).unwrap().set_raw(&a[1], &v, ttl);
        integer(v.len() as i64)
    }
    fn strlen(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("strlen");
        }
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(v) => integer(v.map_or(0, |x| x.len()) as i64),
        }
    }
    fn getrange(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 4 {
            return arity("getrange");
        }
        let (Some(s), Some(e)) = (i64v(&a[2]), i64v(&a[3])) else {
            return err(b"ERR value is not an integer or out of range");
        };
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(None) => bulk(b""),
            Ok(Some(v)) => {
                let n = v.len() as i64;
                let s = if s < 0 { (n + s).max(0) } else { s.min(n) } as usize;
                let e = if e < 0 {
                    (n + e).min(n - 1)
                } else {
                    e.min(n - 1)
                };
                bulk(if e < s as i64 {
                    b""
                } else {
                    &v[s..=e as usize]
                })
            }
        }
    }
    fn setrange(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 4 {
            return arity("setrange");
        }
        let Some(p) = u64v(&a[2]) else {
            return err(b"ERR offset is out of range");
        };
        if p.saturating_add(a[3].len() as u64) > 536870912 {
            return err(b"ERR string exceeds maximum allowed size (512MB)");
        }
        if a[3].is_empty() {
            return integer(self.store.db(db).unwrap().get(&a[1]).map_or(0, |v| v.len()) as i64);
        }
        let mut v = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v.unwrap_or_default(),
        };
        if v.len() < p as usize + a[3].len() {
            v.resize(p as usize + a[3].len(), 0)
        }
        v[p as usize..p as usize + a[3].len()].copy_from_slice(&a[3]);
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(db).unwrap().set_raw(&a[1], &v, ttl);
        integer(v.len() as i64)
    }
    fn setbit(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 4 {
            return arity("setbit");
        }
        let Some(offset) = i64v(&a[2]) else {
            return err(b"ERR bit offset is not an integer or out of range");
        };
        if offset < 0 || offset as u64 >= 4_294_967_296 {
            return err(b"ERR bit offset is not an integer or out of range");
        }
        let Some(on) = i64v(&a[3]) else {
            return err(b"ERR bit is not an integer or out of range");
        };
        if on != 0 && on != 1 {
            return err(b"ERR bit is not an integer or out of range");
        }
        let mut value = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v.unwrap_or_default(),
        };
        let byte = (offset / 8) as usize;
        let mask = 1u8 << (7 - (offset % 8) as u8);
        let old = if value.get(byte).is_some_and(|v| v & mask != 0) {
            1
        } else {
            0
        };
        if value.len() <= byte {
            value.resize(byte + 1, 0)
        }
        if on == 1 {
            value[byte] |= mask
        } else {
            value[byte] &= !mask
        }
        self.store.db(db).unwrap().set_raw(&a[1], &value, None);
        integer(old)
    }
    fn getbit(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("getbit");
        }
        let Some(offset) = i64v(&a[2]) else {
            return err(b"ERR bit offset is not an integer or out of range");
        };
        if offset < 0 || offset as u64 >= 4_294_967_296 {
            return err(b"ERR bit offset is not an integer or out of range");
        }
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(v)) => {
                let b = (offset / 8) as usize;
                integer(i64::from(
                    v.get(b)
                        .is_some_and(|x| x & (1u8 << (7 - (offset % 8) as u8)) != 0),
                ))
            }
        }
    }
    fn delifeq(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("delifeq");
        }
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(v)) if v == a[2] => {
                self.store.db(db).unwrap().delete(&a[1]);
                self.propagate(vec![b"DEL".to_vec(), a[1].clone()]);
                integer(1)
            }
            Ok(Some(_)) => integer(0),
        }
    }
    fn lcs(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("lcs");
        }
        let (x, y) = match (self.value(db, &a[1]), self.value(db, &a[2])) {
            (Err(_), _) | (_, Err(_)) => return wrong(),
            (Ok(Some(x)), Ok(Some(y))) => (x, y),
            _ => return err(b"ERR The specified keys do not exist."),
        };
        let (mut idx, mut with_len, mut minlen) = (false, false, 1usize);
        let mut i = 3;
        while i < a.len() {
            if eq(&a[i], b"len") {
                i += 1
            } else if eq(&a[i], b"idx") {
                idx = true;
                i += 1
            } else if eq(&a[i], b"withmatchlen") {
                with_len = true;
                i += 1
            } else if eq(&a[i], b"minmatchlen") && i + 1 < a.len() {
                minlen = u64v(&a[i + 1]).unwrap_or(1) as usize;
                i += 2
            } else {
                return syntax();
            }
        }
        let columns = y.len() + 1;
        let mut table = vec![0usize; (x.len() + 1) * columns];
        for xi in 1..=x.len() {
            for yi in 1..=y.len() {
                let here = xi * columns + yi;
                table[here] = if x[xi - 1] == y[yi - 1] {
                    table[(xi - 1) * columns + yi - 1] + 1
                } else {
                    table[(xi - 1) * columns + yi].max(table[xi * columns + yi - 1])
                };
            }
        }
        let best = table[x.len() * columns + y.len()];
        if !idx {
            return if a[3..].iter().any(|v| eq(v, b"len")) {
                integer(best as i64)
            } else {
                let mut sequence = Vec::with_capacity(best);
                let (mut xi, mut yi) = (x.len(), y.len());
                while xi > 0 && yi > 0 {
                    if x[xi - 1] == y[yi - 1] {
                        sequence.push(x[xi - 1]);
                        xi -= 1;
                        yi -= 1;
                    } else if table[(xi - 1) * columns + yi] > table[xi * columns + yi - 1] {
                        xi -= 1;
                    } else {
                        yi -= 1;
                    }
                }
                sequence.reverse();
                bulk(&sequence)
            };
        }
        let mut resp_matches = Vec::new();
        let (mut xi, mut yi) = (x.len(), y.len());
        let mut range: Option<(usize, usize, usize, usize)> = None;
        let flush_range = |range: &mut Option<(usize, usize, usize, usize)>,
                           out: &mut Vec<Vec<Vec<u8>>>| {
            if let Some((sx, ex, sy, ey)) = range.take() {
                let length = ex - sx + 1;
                if length >= minlen {
                    let mut item = vec![
                        array(&[sx.to_string().into_bytes(), ex.to_string().into_bytes()]),
                        array(&[sy.to_string().into_bytes(), ey.to_string().into_bytes()]),
                    ];
                    if with_len {
                        item.push(integer(length as i64));
                    }
                    out.push(item);
                }
            }
        };
        while xi > 0 && yi > 0 {
            if x[xi - 1] == y[yi - 1] {
                if let Some((sx, ex, sy, ey)) = range {
                    if sx == xi && sy == yi {
                        range = Some((sx - 1, ex, sy - 1, ey));
                    } else {
                        flush_range(&mut range, &mut resp_matches);
                        range = Some((xi - 1, xi - 1, yi - 1, yi - 1));
                    }
                } else {
                    range = Some((xi - 1, xi - 1, yi - 1, yi - 1));
                }
                xi -= 1;
                yi -= 1;
                if xi == 0 || yi == 0 {
                    flush_range(&mut range, &mut resp_matches);
                }
            } else {
                if table[(xi - 1) * columns + yi] > table[xi * columns + yi - 1] {
                    xi -= 1;
                } else {
                    yi -= 1;
                }
                flush_range(&mut range, &mut resp_matches);
            }
        }
        flush_range(&mut range, &mut resp_matches);
        let match_values = resp_matches
            .into_iter()
            .map(|m| {
                let mut v = Vec::new();
                v.push(b'*');
                v.extend_from_slice(m.len().to_string().as_bytes());
                v.extend_from_slice(b"\r\n");
                for item in m {
                    v.extend(item)
                }
                v
            })
            .collect::<Vec<_>>();
        let mut out = b"*4\r\n$7\r\nmatches\r\n".to_vec();
        out.push(b'*');
        out.extend_from_slice(match_values.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        for m in match_values {
            out.extend(m)
        }
        out.extend(b"$3\r\nlen\r\n");
        out.extend(integer(best as i64));
        out
    }
    fn incr(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        let three = n == "incrby" || n == "decrby";
        if a.len() != if three { 3 } else { 2 } {
            return arity(n);
        }
        let cur = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(None) => 0,
            Ok(Some(v)) => match i64v(&v) {
                Some(x) => x,
                None => return err(b"ERR value is not an integer or out of range"),
            },
        };
        let mut delta = if three {
            match i64v(&a[2]) {
                Some(x) => x,
                None => return err(b"ERR value is not an integer or out of range"),
            }
        } else {
            1
        };
        if n == "decrby" && delta == i64::MIN {
            return err(b"ERR increment or decrement would overflow");
        }
        if n.starts_with("decr") {
            delta = delta.saturating_neg()
        }
        let Some(x) = cur.checked_add(delta) else {
            return err(b"ERR increment or decrement would overflow");
        };
        let v = x.to_string().into_bytes();
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(db).unwrap().set(&a[1], &v, ttl);
        self.propagate(vec![b"SET".to_vec(), a[1].clone(), v]);
        integer(x)
    }
    fn incrfloat(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("incrbyfloat");
        }
        let old = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v.unwrap_or_else(|| b"0".to_vec()),
        };
        let (Ok(x), Ok(y)) = (
            std::str::from_utf8(&old).unwrap_or("").parse::<f64>(),
            std::str::from_utf8(&a[2]).unwrap_or("").parse::<f64>(),
        ) else {
            return err(b"ERR value is not a valid float");
        };
        let z = x + y;
        if !z.is_finite() {
            return err(b"ERR increment would produce NaN or Infinity");
        }
        let s = canonical(z);
        self.store.db(db).unwrap().set(&a[1], s.as_bytes(), None);
        bulk(s.as_bytes())
    }
    fn getdel(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("getdel");
        }
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(v) => {
                self.store.db(db).unwrap().delete(&a[1]);
                self.propagate(vec![b"DEL".to_vec(), a[1].clone()]);
                v.map_or_else(null, |x| bulk(&x))
            }
        }
    }
    fn getex(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("getex");
        }
        let mut change = None;
        if a.len() == 3 && eq(&a[2], b"persist") {
            change = Some(None);
        } else if a.len() == 4 {
            if ![b"ex".as_slice(), b"px", b"exat", b"pxat"]
                .iter()
                .any(|x| eq(&a[2], x))
            {
                return syntax();
            }
            let Some(t) = i64v(&a[3]) else {
                return err(b"ERR value is not an integer or out of range");
            };
            let scale = if eq(&a[2], b"ex") || eq(&a[2], b"exat") {
                1000
            } else {
                1
            };
            let Some(raw) = t.checked_mul(scale) else {
                return err(b"ERR invalid expire time in 'getex' command");
            };
            let deadline = if eq(&a[2], b"exat") || eq(&a[2], b"pxat") {
                raw
            } else if let Some(x) = unix_ms().checked_add(raw) {
                x
            } else {
                return err(b"ERR invalid expire time in 'getex' command");
            };
            if deadline <= unix_ms() && !eq(&a[2], b"exat") && !eq(&a[2], b"pxat") {
                return err(b"ERR invalid expire time in 'getex' command");
            }
            change = Some(Some(deadline));
        } else if a.len() != 2 {
            return syntax();
        }
        let v = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v,
        };
        if v.is_some()
            && let Some(change) = change
        {
            match change {
                None => {
                    if self.store.db(db).unwrap().expire(&a[1]).is_some() {
                        self.store.db(db).unwrap().set_expire(&a[1], None);
                        self.propagate(vec![b"PERSIST".to_vec(), a[1].clone()]);
                    }
                }
                Some(deadline) if deadline <= unix_ms() => {
                    self.store.db(db).unwrap().delete(&a[1]);
                    self.expired_keys += 1;
                    self.propagate(vec![b"UNLINK".to_vec(), a[1].clone()]);
                }
                Some(deadline) => {
                    self.store.db(db).unwrap().set_expire(&a[1], Some(deadline));
                    self.propagate(vec![
                        b"PEXPIREAT".to_vec(),
                        a[1].clone(),
                        deadline.to_string().into_bytes(),
                    ]);
                }
            }
        }
        v.map_or_else(null, |x| bulk(&x))
    }
    fn del(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("del");
        }
        let mut n = 0;
        for k in &a[1..] {
            n += i64::from(self.store.db(db).unwrap().delete(k))
        }
        self.propagate(a.to_vec());
        integer(n)
    }
    fn exists(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("exists");
        }
        integer(
            a[1..]
                .iter()
                .filter(|k| self.value(db, k).ok().flatten().is_some())
                .count() as i64,
        )
    }
    fn typ(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("type");
        }
        let v = self.store.db(db).unwrap().get(&a[1]);
        let t = match v {
            None => b"none".as_slice(),
            Some(v) if v.starts_with(b"\0FKTYPE:list") => b"list",
            Some(v) if v.starts_with(b"\0FKTYPE:set") => b"set",
            Some(v) if v.starts_with(b"\0FKTYPE:hash") => b"hash",
            Some(_) => b"string",
        };
        simple(t)
    }
    fn dbsize(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("dbsize");
        }
        integer(self.store.db(db).unwrap().len() as i64)
    }
    fn flush(&mut self, db: u32, n: &str, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() > 2 {
            return arity(n);
        }
        let (start, end) = if n == "flushall" {
            (0, 16)
        } else {
            (db as usize, db as usize + 1)
        };
        for i in start..end {
            self.store.db(i as u32).unwrap().flush()
        }
        simple(b"OK")
    }
    fn rename(&mut self, db: u32, a: &[Vec<u8>], nx: bool) -> Vec<u8> {
        let n = if nx { "renamenx" } else { "rename" };
        if a.len() != 3 {
            return arity(n);
        }
        let Some(v) = self.store.db(db).unwrap().get(&a[1]) else {
            return err(b"ERR no such key");
        };
        if nx && self.store.db(db).unwrap().get(&a[2]).is_some() {
            return integer(0);
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(db).unwrap().set(&a[2], &v, ttl);
        self.store.db(db).unwrap().delete(&a[1]);
        if nx { integer(1) } else { simple(b"OK") }
    }
    fn copy(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("copy");
        }
        let Some(v) = self.store.db(db).unwrap().get(&a[1]) else {
            return integer(0);
        };
        let mut dest = db;
        let mut replace = false;
        let mut i = 3;
        while i < a.len() {
            if eq(&a[i], b"db") && i + 1 < a.len() {
                let Some(db_index) = u64v(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                dest = db_index.min(u32::MAX as u64) as u32;
                i += 2
            } else if eq(&a[i], b"replace") {
                replace = true;
                i += 1
            } else {
                return syntax();
            }
        }
        if dest >= 16 {
            return err(b"ERR DB index is out of range");
        }
        if !replace && self.store.db(dest).unwrap().get(&a[2]).is_some() {
            return integer(0);
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(dest).unwrap().set(&a[2], &v, ttl);
        integer(1)
    }
    fn move_db(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("move");
        }
        let Some(to) = u64v(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        if to >= 16 {
            return err(b"ERR DB index is out of range");
        }
        if to == db as u64 {
            return integer(0);
        }
        let Some(v) = self.store.db(db).unwrap().get(&a[1]) else {
            return integer(0);
        };
        if self.store.db(to as u32).unwrap().get(&a[1]).is_some() {
            return integer(0);
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(to as u32).unwrap().set(&a[1], &v, ttl);
        self.store.db(db).unwrap().delete(&a[1]);
        integer(1)
    }
    fn swapdb(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("swapdb");
        }
        let Some(x) = u64v(&a[1]) else {
            return err(b"ERR invalid first DB index");
        };
        let Some(y) = u64v(&a[2]) else {
            return err(b"ERR invalid second DB index");
        };
        if x >= 16 {
            return err(b"ERR DB index is out of range");
        }
        if y >= 16 {
            return err(b"ERR invalid second DB index (out of range)");
        }
        self.store.swap_dbs(x as u32, y as u32);
        simple(b"OK")
    }
    fn expire(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        let Some(t) = i64v(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        let scale = if n.starts_with('p') { 1 } else { 1000 };
        let absolute = n.ends_with("at");
        let Some(raw) = t.checked_mul(scale) else {
            return err(format!("ERR invalid expire time in '{n}' command").as_bytes());
        };
        let deadline = if absolute {
            raw
        } else if let Some(x) = unix_ms().checked_add(raw) {
            x
        } else {
            return err(format!("ERR invalid expire time in '{n}' command").as_bytes());
        };
        let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
        let mut i = 3;
        while i < a.len() {
            let flag = &a[i];
            if eq(flag, b"nx") && !nx {
                nx = true
            } else if eq(flag, b"xx") && !xx {
                xx = true
            } else if eq(flag, b"gt") && !gt {
                gt = true
            } else if eq(flag, b"lt") && !lt {
                lt = true
            } else if [b"nx".as_slice(), b"xx", b"gt", b"lt"]
                .iter()
                .any(|x| eq(flag, x))
            {
                return syntax();
            } else {
                return err(
                    format!("ERR Unsupported option {}", String::from_utf8_lossy(flag)).as_bytes(),
                );
            }
            i += 1
        }
        if gt && lt {
            return err(b"ERR GT and LT options at the same time are not compatible");
        }
        if nx && (xx || gt || lt) {
            return err(b"ERR NX and XX, GT or LT options at the same time are not compatible");
        }
        let dbref = self.store.db(db).unwrap();
        if dbref
            .expire(&a[1])
            .is_some_and(|deadline| deadline <= unix_ms())
        {
            dbref.delete(&a[1]);
            self.expired_keys += 1;
        }
        let Some(_) = self.store.db(db).unwrap().get(&a[1]) else {
            return integer(0);
        };
        let current_ttl = self.store.db(db).unwrap().expire(&a[1]);
        if (nx && current_ttl.is_some())
            || (xx && current_ttl.is_none())
            || (gt && current_ttl.is_none())
            || (gt && current_ttl.is_some_and(|current| deadline <= current))
            || (lt && current_ttl.is_some_and(|current| deadline >= current))
        {
            return integer(0);
        }
        if deadline <= unix_ms() {
            self.store.db(db).unwrap().delete(&a[1]);
            self.expired_keys += 1;
            self.propagate(vec![b"UNLINK".to_vec(), a[1].clone()]);
        } else {
            self.store.db(db).unwrap().set_expire(&a[1], Some(deadline));
            self.propagate(vec![
                b"PEXPIREAT".to_vec(),
                a[1].clone(),
                deadline.to_string().into_bytes(),
            ]);
        }
        integer(1)
    }
    fn expiretime(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        if a.len() != 2 {
            return arity(if ms { "pexpiretime" } else { "expiretime" });
        }
        let exists = self.value(db, &a[1]).ok().flatten().is_some();
        let t = self.store.db(db).unwrap().expire(&a[1]);
        integer(match (t, exists) {
            (Some(x), _) => {
                if ms {
                    x
                } else {
                    x / 1000
                }
            }
            (None, true) => -1,
            (None, false) => -2,
        })
    }
    fn ttl(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        if a.len() != 2 {
            return arity(if ms { "pttl" } else { "ttl" });
        }
        let exists = self.value(db, &a[1]).ok().flatten().is_some();
        let exp = self.store.db(db).unwrap().expire(&a[1]);
        let ttl = match exp {
            Some(t) => {
                let remaining = (t - unix_ms()).max(0);
                if ms {
                    remaining
                } else {
                    remaining.saturating_add(999) / 1000
                }
            }
            None => {
                if exists {
                    -1
                } else {
                    -2
                }
            }
        };
        integer(ttl)
    }
    fn persist(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("persist");
        }
        let had_expire = self.store.db(db).unwrap().expire(&a[1]).is_some();
        let exists = self.store.db(db).unwrap().get(&a[1]).is_some();
        if had_expire {
            self.store.db(db).unwrap().set_expire(&a[1], None);
        }
        integer(i64::from(had_expire && exists))
    }
    fn keys(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("keys");
        }
        let mut v = Vec::new();
        let database = self.store.db(db).unwrap();
        let mut cursor = 0;
        loop {
            cursor = database.scan_keys(cursor, |_, k| {
                if glob(&a[1], k) {
                    v.push(k.to_vec())
                }
            });
            if cursor == 0 {
                break;
            }
        }
        array(&v)
    }
    fn randomkey(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("randomkey");
        }
        let mut keys = Vec::new();
        let database = self.store.db(db).unwrap();
        let mut cursor = 0;
        loop {
            cursor = database.scan_keys(cursor, |db, v| {
                if db.expire(v).is_none_or(|deadline| deadline > unix_ms()) {
                    keys.push(v.to_vec())
                }
            });
            if cursor == 0 {
                break;
            }
        }
        self.random_counter = self
            .random_counter
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1);
        let k = (!keys.is_empty()).then(|| keys[self.random_counter as usize % keys.len()].clone());
        k.map_or_else(null, |x| bulk(&x))
    }
    fn scan(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("scan");
        }
        let mut pattern = b"*".to_vec();
        let mut i = 2;
        while i < a.len() {
            if eq(&a[i], b"match") && i + 1 < a.len() {
                pattern = a[i + 1].clone();
                i += 2
            } else if eq(&a[i], b"count") && i + 1 < a.len() {
                i += 2
            } else {
                i += 1
            }
        }
        let mut all = Vec::new();
        let database = self.store.db(db).unwrap();
        let mut cursor = 0;
        loop {
            cursor = database.scan_keys(cursor, |_, k| {
                if glob(&pattern, k) {
                    all.push(k.to_vec())
                }
            });
            if cursor == 0 {
                break;
            }
        }
        let mut out = bulk(b"0");
        out.extend(array(&all));
        out[0] = b'*';
        out
    }
    fn object(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("object");
        }
        if eq(&a[1], b"idletime") {
            if self.store.db(db).unwrap().get(&a[2]).is_some() {
                integer(0)
            } else {
                null()
            }
        } else if eq(&a[1], b"encoding") {
            match self.store.db(db).unwrap().encoding(&a[2]) {
                None => null(),
                Some(Encoding::Int) => bulk(b"int"),
                Some(Encoding::Embstr) => bulk(b"embstr"),
                Some(Encoding::Raw) => bulk(b"raw"),
            }
        } else {
            err(b"ERR syntax error")
        }
    }
    fn memory(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() >= 3 && eq(&a[1], b"usage") {
            self.store
                .db(db)
                .unwrap()
                .get(&a[2])
                .map_or_else(null, |v| integer((v.len() + a[2].len() + 64) as i64))
        } else {
            err(b"ERR syntax error")
        }
    }
    fn dump(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("dump");
        }
        self.store
            .db(db)
            .unwrap()
            .get(&a[1])
            .map_or_else(null, |v| bulk(&v))
    }
    fn restore(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 4 {
            return arity("restore");
        }
        if self.store.db(db).unwrap().get(&a[1]).is_some() && !a.iter().any(|v| eq(v, b"replace")) {
            return err(b"BUSYKEY Target key name already exists.");
        }
        let Some(ttl) = i64v(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        let absttl = a[4..].iter().any(|option| eq(option, b"absttl"));
        let ttl = if absttl {
            ttl
        } else {
            unix_ms().saturating_add(ttl)
        };
        self.store
            .db(db)
            .unwrap()
            .set(&a[1], &a[3], if ttl > 0 { Some(ttl) } else { None });
        let mut propagated = vec![
            b"RESTORE".to_vec(),
            a[1].clone(),
            ttl.to_string().into_bytes(),
            a[3].clone(),
        ];
        if ttl > 0 {
            if let Some(option) = a[4..].iter().find(|option| eq(option, b"absttl")) {
                propagated.push(option.clone());
            } else {
                propagated.push(b"ABSTTL".to_vec());
            }
        }
        if a[4..].iter().any(|option| eq(option, b"replace")) {
            propagated.push(b"REPLACE".to_vec());
        }
        self.propagate(propagated);
        simple(b"OK")
    }
    fn time(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("time");
        }
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        array(&[
            n.as_secs().to_string().into_bytes(),
            n.subsec_micros().to_string().into_bytes(),
        ])
    }
    fn client(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("client");
        }
        if eq(&a[1], b"id") {
            integer(c.id as i64)
        } else if eq(&a[1], b"reset") {
            c.db = 0;
            c.name = None;
            simple(b"RESET 0")
        } else if eq(&a[1], b"setname") && a.len() == 3 {
            c.name = Some(a[2].clone());
            simple(b"OK")
        } else if eq(&a[1], b"getname") {
            c.name.as_ref().map_or_else(null, |x| bulk(x))
        } else if eq(&a[1], b"list") {
            bulk(b"")
        } else {
            err(b"ERR unknown subcommand")
        }
    }
    fn config(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("config");
        }
        if eq(&a[1], b"resetstat") {
            self.total_commands = 0;
            self.hits = 0;
            self.misses = 0;
            self.expired_keys = 0;
            self.stats.clear();
            simple(b"OK")
        } else if eq(&a[1], b"get") && a.len() == 3 {
            array(&[a[2].clone(), b"".to_vec()])
        } else if eq(&a[1], b"set") {
            simple(b"OK")
        } else {
            err(b"ERR unknown subcommand")
        }
    }
    fn info(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() > 2 {
            return arity("info");
        }
        let section = a.get(1).map_or(b"default".as_slice(), Vec::as_slice);
        let s = if eq(section, b"keyspace") {
            let mut s = String::from("# Keyspace\r\n");
            for i in 0..16 {
                let db = self.store.db(i).unwrap();
                let n = db.len();
                let now = unix_ms();
                let (mut expires, mut total_ttl) = (0usize, 0i64);
                let mut cursor = 0;
                loop {
                    cursor = db.scan_keys(cursor, |db, key| {
                        if let Some(deadline) = db.expire(key)
                            && deadline > now
                        {
                            expires += 1;
                            total_ttl += deadline - now
                        }
                    });
                    if cursor == 0 {
                        break;
                    }
                }
                if n > 0 {
                    s.push_str(&format!(
                        "db{i}:keys={n},expires={expires},avg_ttl={}\r\n",
                        if expires == 0 {
                            0
                        } else {
                            total_ttl / expires as i64
                        }
                    ))
                }
            }
            s
        } else if eq(section, b"commandstats") {
            let mut s = String::from("# Commandstats\r\n");
            for (k, v) in &self.stats {
                s.push_str(&format!(
                    "cmdstat_{k}:calls={},usec={},usec_per_call={:.2}\r\n",
                    v.calls,
                    v.usec,
                    v.usec as f64 / v.calls.max(1) as f64
                ))
            }
            s
        } else {
            format!(
                "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\ninstantaneous_ops_per_sec:0\r\ntotal_net_input_bytes:0\r\ntotal_net_output_bytes:0\r\ntotal_net_repl_input_bytes:0\r\ntotal_net_repl_output_bytes:0\r\ntotal_net_cluster_slot_import_bytes:0\r\ntotal_net_cluster_slot_export_bytes:0\r\ninstantaneous_input_kbps:0.00\r\ninstantaneous_output_kbps:0.00\r\ninstantaneous_input_repl_kbps:0.00\r\ninstantaneous_output_repl_kbps:0.00\r\nrejected_connections:0\r\nsync_full:0\r\nsync_partial_ok:0\r\nsync_partial_err:0\r\nexpired_keys:{}\r\nexpired_fields:0\r\nexpired_stale_perc:0.00\r\nexpired_keys_with_volatile_items_stale_perc:0.00\r\nexpired_time_cap_reached_count:0\r\nexpire_cycle_cpu_milliseconds:0\r\nevicted_keys:0\r\nevicted_clients:0\r\nevicted_scripts:0\r\ntotal_eviction_exceeded_time:0\r\ncurrent_eviction_exceeded_time:0\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\npubsub_channels:0\r\npubsub_patterns:0\r\npubsubshard_channels:0\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\nmigrate_cached_sockets:0\r\nslave_expires_tracked_keys:0\r\nactive_defrag_hits:0\r\nactive_defrag_misses:0\r\nactive_defrag_key_hits:0\r\nactive_defrag_key_misses:0\r\ntotal_active_defrag_time:0\r\ncurrent_active_defrag_time:0\r\ntracking_total_keys:0\r\ntracking_total_items:0\r\ntracking_total_prefixes:0\r\nunexpected_error_replies:0\r\ntotal_error_replies:0\r\ndump_payload_sanitizations:0\r\ntotal_reads_processed:0\r\ntotal_writes_processed:0\r\nio_threaded_reads_processed:0\r\nio_threaded_writes_processed:0\r\nio_threaded_freed_objects:0\r\nio_threaded_accept_processed:0\r\nio_threaded_poll_processed:0\r\nio_threaded_total_prefetch_batches:0\r\nio_threaded_total_prefetch_entries:0\r\nclient_query_buffer_limit_disconnections:0\r\nclient_output_buffer_limit_disconnections:0\r\nreply_buffer_shrinks:0\r\nreply_buffer_expands:0\r\neventloop_cycles:1\r\neventloop_duration_sum:1\r\neventloop_duration_cmd_sum:1\r\ninstantaneous_eventloop_cycles_per_sec:1\r\ninstantaneous_eventloop_duration_usec:1\r\nacl_access_denied_auth:0\r\nacl_access_denied_cmd:0\r\nacl_access_denied_key:0\r\nacl_access_denied_channel:0\r\nacl_access_denied_tls_cert:0\r\nacl_access_denied_db:0\r",
                self.clients.len(),
                self.total_commands,
                self.expired_keys,
                self.hits,
                self.misses
            )
        };
        bulk(s.as_bytes())
    }
    fn command_info(&self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() > 1 && eq(&a[1], b"count") {
            integer(0)
        } else {
            array(&[])
        }
    }
    fn opaque(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2 {
            return arity(n);
        }
        let old = self.store.db(db).unwrap().get(&a[1]);
        if old.as_ref().is_some_and(|v| !v.starts_with(b"\0FKTYPE:")) {
            return wrong();
        }
        if n == "rpop" || n == "lrange" {
            let Some(value) = old else {
                return if n == "rpop" {
                    null()
                } else if a.len() == 4 {
                    array(&[])
                } else {
                    arity("lrange")
                };
            };
            if !value.starts_with(b"\0FKTYPE:list") {
                return wrong();
            }
            let mut items = decode_list(&value);
            if n == "rpop" {
                return items.pop().map_or_else(null, |v| bulk(&v));
            }
            if a.len() != 4 {
                return arity("lrange");
            }
            let (Some(start), Some(stop)) = (i64v(&a[2]), i64v(&a[3])) else {
                return err(b"ERR value is not an integer or out of range");
            };
            let len = items.len() as i64;
            let from = if start < 0 {
                (len + start).max(0)
            } else {
                start.min(len)
            } as usize;
            let to = if stop < 0 { len + stop } else { stop };
            if to < 0 || from >= items.len() {
                return array(&[]);
            }
            let end = (to.min(len - 1) as usize).saturating_add(1);
            items.truncate(end);
            array(&items[from..])
        } else if ["sadd", "hset", "lpush", "rpush"].contains(&n) {
            if a.len() < 3 {
                return arity(n);
            }
            let expected = if n == "sadd" {
                b"\0FKTYPE:set".as_slice()
            } else if n == "hset" {
                b"\0FKTYPE:hash"
            } else {
                b"\0FKTYPE:list"
            };
            if old.as_ref().is_some_and(|v| !v.starts_with(expected)) {
                return wrong();
            }
            if n == "lpush" || n == "rpush" {
                let mut items = old.as_ref().map_or_else(Vec::new, |v| decode_list(v));
                for item in &a[2..] {
                    if n == "lpush" {
                        items.insert(0, item.clone())
                    } else {
                        items.push(item.clone())
                    }
                }
                self.store
                    .db(db)
                    .unwrap()
                    .set_raw(&a[1], &encode_list(&items), None);
                integer(items.len() as i64)
            } else {
                let tag = match n {
                    "sadd" => b"\0FKTYPE:set".as_slice(),
                    "hset" => b"\0FKTYPE:hash",
                    _ => b"\0FKTYPE:hash",
                };
                let mut v = old.unwrap_or_else(|| tag.to_vec());
                v.extend(a[2..].concat());
                self.store.db(db).unwrap().set_raw(&a[1], &v, None);
                integer((a.len() - 2) as i64)
            }
        } else {
            err(b"ERR unknown command")
        }
    }
}

fn main() -> io::Result<()> {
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
                let mut buf = [0; 8192];
                loop {
                    match c.socket.read(&mut buf) {
                        Ok(0) => {
                            close = true;
                            break;
                        }
                        Ok(n) => {
                            if c.decoder.push_commands(&buf[..n]).is_err() {
                                close = true;
                                break;
                            }
                            loop {
                                match c.decoder.next_command() {
                                    Ok(Some(cmd)) => {
                                        let r = server.execute(&mut c, cmd);
                                        let end = c.output.len() + r.len();
                                        c.output.extend(r);
                                        c.held.push((end, server.current_offset))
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
                            if close {
                                break;
                            }
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => {
                            close = true;
                            break;
                        }
                    }
                }
            }
            server.durability();
            if wr || !c.output.is_empty() {
                while c.written < c.output.len() {
                    match c.socket.write(&c.output[c.written..]) {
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
        if server.last_slow_expire.elapsed() >= Duration::from_secs(1) {
            server.expire_cycle(true);
            server.last_slow_expire = Instant::now()
        }
    }
}
fn simple(x: &[u8]) -> Vec<u8> {
    encode(&Frame::SimpleString(x.to_vec()), Protocol::Resp2)
}
fn err(x: &[u8]) -> Vec<u8> {
    encode(&Frame::SimpleError(x.to_vec()), Protocol::Resp2)
}
fn integer(x: i64) -> Vec<u8> {
    encode(&Frame::Integer(x), Protocol::Resp2)
}
fn bulk(x: &[u8]) -> Vec<u8> {
    encode(&Frame::BulkString(Some(x.to_vec())), Protocol::Resp2)
}
fn null() -> Vec<u8> {
    encode(&Frame::BulkString(None), Protocol::Resp2)
}
fn arity(x: &str) -> Vec<u8> {
    err(format!("ERR wrong number of arguments for '{x}' command").as_bytes())
}
fn syntax() -> Vec<u8> {
    err(b"ERR syntax error")
}
fn wrong() -> Vec<u8> {
    err(b"WRONGTYPE Operation against a key holding the wrong kind of value")
}
fn unknown_command(args: &[Vec<u8>]) -> Vec<u8> {
    let command = String::from_utf8_lossy(&args[0]);
    let mut prefix = format!(
        "ERR unknown command '{:.128}', with args beginning with: ",
        command
    );
    let mut arg_bytes = Vec::new();
    for arg in args.iter().skip(1) {
        if arg_bytes.len() >= 128 {
            break;
        }
        let text = String::from_utf8_lossy(arg).replace(['\r', '\n'], " ");
        let part = format!("'{:.128}' ", text);
        arg_bytes.extend_from_slice(part.as_bytes());
        arg_bytes.truncate(128);
    }
    prefix.push_str(&String::from_utf8_lossy(&arg_bytes));
    err(prefix.as_bytes())
}
fn array(xs: &[Vec<u8>]) -> Vec<u8> {
    let mut o = Vec::new();
    o.extend(format!("*{}\r\n", xs.len()).as_bytes());
    for x in xs {
        o.extend(bulk(x))
    }
    o
}
fn array_nullable(xs: &[Option<Vec<u8>>]) -> Vec<u8> {
    let mut o = Vec::new();
    o.extend(format!("*{}\r\n", xs.len()).as_bytes());
    for x in xs {
        o.extend(x.as_ref().map_or_else(null, |x| bulk(x)))
    }
    o
}
fn eq(a: &[u8], b: &[u8]) -> bool {
    a.eq_ignore_ascii_case(b)
}
fn i64v(x: &[u8]) -> Option<i64> {
    std::str::from_utf8(x).ok()?.parse().ok()
}
fn u64v(x: &[u8]) -> Option<u64> {
    std::str::from_utf8(x).ok()?.parse().ok()
}
fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
fn canonical(x: f64) -> String {
    if x == 0.0 {
        "0".into()
    } else {
        let mut s = x.to_string();
        if s.ends_with(".0") {
            s.truncate(s.len() - 2)
        }
        s
    }
}
fn glob(p: &[u8], v: &[u8]) -> bool {
    fn class_matches(pattern: &[u8], value: u8) -> Option<(usize, bool)> {
        let close = pattern.iter().position(|byte| *byte == b']')?;
        let mut index = usize::from(pattern.first().is_some_and(|byte| *byte == b'['));
        let mut negate = false;
        if index < close && (pattern[index] == b'^' || pattern[index] == b'!') {
            negate = true;
            index += 1;
        }
        let mut matched = false;
        while index < close {
            if index + 2 < close && pattern[index + 1] == b'-' {
                matched |= value >= pattern[index] && value <= pattern[index + 2];
                index += 3;
            } else {
                matched |= value == pattern[index];
                index += 1;
            }
        }
        Some((close + 1, matched != negate))
    }

    let (mut pi, mut vi, mut nesting) = (0, 0, 0usize);
    let (mut star_pattern, mut star_value) = (None, 0);
    while vi < v.len() {
        if pi < p.len() && p[pi] == b'*' {
            nesting += 1;
            if nesting > 1000 {
                return false;
            }
            while pi < p.len() && p[pi] == b'*' {
                pi += 1;
            }
            if pi == p.len() {
                return true;
            }
            star_pattern = Some(pi);
            star_value = vi;
            continue;
        }

        let (matched, next_pi) = if pi == p.len() {
            (false, pi)
        } else {
            match p[pi] {
                b'?' => (true, pi + 1),
                b'\\' if pi + 1 < p.len() => (p[pi + 1] == v[vi], pi + 2),
                b'\\' => (v[vi] == b'\\', pi + 1),
                b'[' => class_matches(&p[pi..], v[vi])
                    .map_or((v[vi] == b'[', pi + 1), |(next, yes)| (yes, pi + next)),
                byte => (byte == v[vi], pi + 1),
            }
        };
        if matched {
            pi = next_pi;
            vi += 1;
        } else if let Some(pattern_after_star) = star_pattern {
            star_value += 1;
            if star_value > v.len() {
                return false;
            }
            vi = star_value;
            pi = pattern_after_star;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|byte| *byte == b'*')
}
fn encode_list(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = b"\0FKTYPE:list\0".to_vec();
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            out.push(0)
        }
        out.extend_from_slice(item)
    }
    out
}
fn decode_list(value: &[u8]) -> Vec<Vec<u8>> {
    let Some(payload) = value.strip_prefix(b"\0FKTYPE:list\0") else {
        return Vec::new();
    };
    if payload.is_empty() {
        Vec::new()
    } else {
        payload.split(|b| *b == 0).map(<[u8]>::to_vec).collect()
    }
}
