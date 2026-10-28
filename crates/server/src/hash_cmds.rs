// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! The non-expiry hash commands of `t_hash.c` over the keyspace's real hash type
//! (`keyspace::hash`): replies, error messages, keyspace events and dirty counts.
//!
//! Read commands go through [`Server::hash_read`], which only hands out a [`HashRef`].
//! Write commands go through [`Server::hash_write`], which applies the snapshot rule
//! before the closure runs. There is no field expiry in this step (HSETEX/HGETEX and
//! the HEXPIRE family stay unimplemented, like any other unknown command).
use super::config::NOTIFY_HASH;
use super::notify::Event;
use super::*;
use keyspace::hash::{
    ExpireFlag, HashLookup, HashRef, HashValue, HashWrite, HashWriteLookup, PersistResult,
    SetExpireResult, with_hash_now,
};
use rustc_apfloat::{Float, Round};

const HSET: Event = (NOTIFY_HASH, "hset");
const HDEL: Event = (NOTIFY_HASH, "hdel");
const HINCRBY: Event = (NOTIFY_HASH, "hincrby");
const HINCRBYFLOAT: Event = (NOTIFY_HASH, "hincrbyfloat");
const NEW: Event = (config::NOTIFY_NEW, "new");

fn bulk_into(out: &mut Vec<u8>, s: &[u8]) {
    out.push(b'$');
    int_into(out, s.len() as i64);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(s);
    out.extend_from_slice(b"\r\n");
}

fn int_into(out: &mut Vec<u8>, n: i64) {
    let mut buf = [0u8; 20];
    let mut at = buf.len();
    let mut v = n.unsigned_abs();
    loop {
        at -= 1;
        buf[at] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    if n < 0 {
        at -= 1;
        buf[at] = b'-';
    }
    out.extend_from_slice(&buf[at..]);
}

fn array_header(out: &mut Vec<u8>, n: usize) {
    out.push(b'*');
    int_into(out, n as i64);
    out.extend_from_slice(b"\r\n");
}

fn value_into(out: &mut Vec<u8>, v: HashValue<'_>) {
    match v {
        HashValue::Str(s) => bulk_into(out, s),
        HashValue::Int(n) => bulk_into(out, n.to_string().as_bytes()),
    }
}

// port of valkey-9.1.2 object.c:getLongFromObjectOrReply
fn long(arg: &[u8]) -> Result<i64, Vec<u8>> {
    match string2ll(arg) {
        Some(n) => Ok(n),
        None => Err(err(b"ERR value is not an integer or out of range")),
    }
}

impl Server {
    // port of valkey-9.1.2 db.c:lookupKeyRead (hits and misses, expiry)
    /// `lookupKeyRead` + `checkType` for a hash command. `Err(())` is a wrong type,
    /// `Ok(None)` a missing key, and `Ok(Some(r))` is `f` applied to the hash.
    pub(super) fn hash_read<R>(
        &mut self,
        db: u32,
        key: &[u8],
        touch: bool,
        stats: bool,
        f: impl FnOnce(&HashRef<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        let mut result = None;
        // port of valkey-9.1.2 t_hash.c (validateEntry reads `commandTimeSnapshot`):
        // field-expiry checks see this command's time.
        let state = with_hash_now(now, || match database
            .lookup_hash_unless_due(key, touch, |t| !loading && expiry::is_due(t, now))
        {
            HashLookup::Hash(hash) => {
                result = Some(f(&hash));
                1
            }
            HashLookup::Missing => 0,
            HashLookup::WrongType => 2,
            HashLookup::Due => 3,
        });
        match state {
            1 => {
                self.hits += u64::from(stats);
                Ok(result)
            }
            2 => {
                self.hits += u64::from(stats);
                Err(())
            }
            3 => {
                self.expire_if_needed(db, key);
                self.misses += u64::from(stats);
                self.forget_fixture(db, key);
                Ok(None)
            }
            _ => {
                self.misses += u64::from(stats);
                self.forget_fixture(db, key);
                Ok(None)
            }
        }
    }

    // port of valkey-9.1.2 db.c:lookupKeyWrite
    /// `lookupKeyWrite` + `checkType` for a hash command that writes (no hit or miss
    /// statistics). `Ok(None)` is a missing key; with `create` a missing key is created as an
    /// empty hash first (`createHashObject` + `dbAdd`, which fires `new`).
    /// The closure sees the hash with the snapshot rule applied.
    pub(super) fn hash_write<R>(
        &mut self,
        db: u32,
        key: &[u8],
        create: bool,
        f: impl FnOnce(&mut HashWrite<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        let mut result = None;
        let mut f = Some(f);
        let state = with_hash_now(now, || match database
            .lookup_hash_write_unless_due(key, |t| !loading && expiry::is_due(t, now))
        {
            HashWriteLookup::Hash(mut hash) => {
                result = Some((f.take().expect("called once"))(&mut hash));
                1
            }
            HashWriteLookup::Missing => 0,
            HashWriteLookup::WrongType => 2,
            HashWriteLookup::Due => 3,
        });
        match state {
            1 => Ok(result),
            2 => Err(()),
            _ => {
                if state == 3 {
                    self.expire_if_needed(db, key);
                }
                self.forget_fixture(db, key);
                if !create {
                    return Ok(None);
                }
                let mut hash = self.store.db(db).unwrap().hash_create(key);
                let out = with_hash_now(now, || (f.take().expect("called once"))(&mut hash));
                drop(hash);
                self.signal_key_as_ready(db, key);
                self.notify_keyspace_event(NEW, key, db);
                Ok(Some(out))
            }
        }
    }

    /// The reporting every hash write ends with: the key is signalled, the events fire in
    /// order, `dirty` moves by the changed field count, and the command is propagated when
    /// something changed (`call()` propagates a command whose dirty count moved).
    fn hash_changed(
        &mut self,
        db: u32,
        key: &[u8],
        events: &[Event],
        dirty: u64,
        build: impl FnOnce() -> Vec<Vec<u8>>,
    ) {
        self.signal_modified_key(db, key);
        for &event in events {
            self.notify_keyspace_event(event, key, db);
        }
        self.rdb_changes_since_last_save += dirty;
        if dirty > 0 {
            self.propagate_uncounted(build);
        }
    }

} // end of the read/write-handle Server block

// port of valkey-9.1.2 t_hash.c (the sync-path `hexpired`, NOTIFY_EXPIRED)
const HEXPIRED: Event = (config::NOTIFY_EXPIRED, "hexpired");

impl Server {
    /// The tail every hash write shares (E3/E5): the DB volatile index follows
    /// the hash's current tracking state (port of valkey-9.1.2
    /// `dbUpdateObjectWithVolatileItemsTracking`), and overwritten expired
    /// fields emit `hexpired` and count `stat_expiredfields` (NOTIFY_HASH in
    /// the sync path, like t_hash.c:951-958).
    fn hash_write_tail(&mut self, db: u32, key: &[u8], has_volatile: bool, expired: u64) {
        self.store
            .db(db)
            .unwrap()
            .update_volatile_tracking(key, has_volatile);
        if expired > 0 {
            self.expired_fields += expired;
            self.notify_keyspace_event(HEXPIRED, key, db);
        }
    }

    // port of valkey-9.1.2 t_hash.c:hsetCommand (and the HMSET alias)
    pub(super) fn hash_set(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() % 2 == 1 {
            return arity(n);
        }
        let fields: Vec<&[u8]> = a[2..].iter().step_by(2).map(Vec::as_slice).collect();
        let values: Vec<&[u8]> = a[3..].iter().step_by(2).map(Vec::as_slice).collect();
        let created = self.hash_write(db, &a[1], true, |w| {
            // port of valkey-9.1.2 t_hash.c:hashTypeTryConversion
            w.try_convert(&fields, &values);
            let mut created = 0;
            let mut expired = 0u64;
            for (f, v) in fields.iter().zip(values.iter()) {
                let out = w.set(f, v, keyspace::hash::EXPIRY_NONE, false);
                created += usize::from(out.created);
                expired += u64::from(out.expired_overwritten);
            }
            (created, expired, w.has_volatile())
        });
        match created {
            Err(()) => wrong(),
            Ok(Some((created, expired, has_volatile))) => {
                self.hash_write_tail(db, &a[1], has_volatile, expired);
                self.hash_changed(db, &a[1], &[HSET], (a.len() - 2) as u64 / 2, || a.to_vec());
                // port of valkey-9.1.2 t_hash.c:hsetCommand (HMSET replies +OK)
                if n == "hmset" {
                    simple(b"OK")
                } else {
                    integer(created as i64)
                }
            }
            // Unreachable: `create` is true.
            Ok(None) => wrong(),
        }
    }

    // port of valkey-9.1.2 t_hash.c:hsetnxCommand
    pub(super) fn hash_setnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let now = self.now_ms;
        let created = self.hash_write(db, &a[1], true, |w| {
            // HSETNX on an expired field overwrites it: the lookup hides
            // expiry (E1), so an expired field counts as absent, like C's
            // `hashTypeExists` missing on an expired field.
            if with_hash_now(now, || w.exists(&a[2])) {
                return (false, 0u64, w.has_volatile());
            }
            // port of valkey-9.1.2 t_hash.c:hashTypeTryConversion (only new fields)
            w.try_convert(&[&a[2]], &[&a[3]]);
            let out = w.set(&a[2], &a[3], keyspace::hash::EXPIRY_NONE, false);
            (
                out.created,
                u64::from(out.expired_overwritten),
                w.has_volatile(),
            )
        });
        match created {
            Err(()) => wrong(),
            Ok(Some((false, _, _))) => integer(0),
            // Unreachable: `create` is true, and a missing key takes the set path.
            Ok(None) => integer(0),
            Ok(Some((true, expired, has_volatile))) => {
                self.hash_write_tail(db, &a[1], has_volatile, expired);
                self.hash_changed(db, &a[1], &[HSET], 1, || a.to_vec());
                integer(1)
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hgetCommand
    pub(super) fn hash_get(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        match self.hash_read(db, &a[1], true, true, |h| {
            h.get(&a[2]).map(|v| {
                let mut out = Vec::new();
                value_into(&mut out, v);
                out
            })
        }) {
            Err(()) => wrong(),
            Ok(None) => null(),
            Ok(Some(None)) => null(),
            Ok(Some(Some(reply))) => reply,
        }
    }

    // port of valkey-9.1.2 t_hash.c:hmgetCommand
    pub(super) fn hash_mget(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        // Non-existing keys are empty hashes: a series of null bulks.
        // port of valkey-9.1.2 db.c:lookupKeyRead: the lookup counts a
        // keyspace hit or miss like every other read.
        let reply = self.hash_read(db, &a[1], true, true, |h| {
            let mut out = Vec::new();
            array_header(&mut out, a.len() - 2);
            for f in &a[2..] {
                match h.get(f) {
                    Some(v) => value_into(&mut out, v),
                    None => out.extend_from_slice(b"$-1\r\n"),
                }
            }
            out
        });
        match reply {
            Err(()) => wrong(),
            Ok(None) => {
                let mut out = Vec::new();
                array_header(&mut out, a.len() - 2);
                for _ in &a[2..] {
                    out.extend_from_slice(b"$-1\r\n");
                }
                out
            }
            Ok(Some(reply)) => reply,
        }
    }

    // port of valkey-9.1.2 t_hash.c:hdelCommand (E5: expired deletes report
    // the lazy expiry; volatile tracking follows the hash)
    pub(super) fn hash_del(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let deleted = self.hash_write(db, &a[1], false, |w| {
            // Auto-shrink stays paused across the loop (intermediate sizes
            // never shrink the table); resumed below unless the key is gone.
            w.pause_auto_shrink();
            let mut deleted = 0u64;
            let mut expired = 0u64;
            for f in &a[2..] {
                let out = w.delete(f);
                if out.deleted {
                    deleted += 1;
                    expired += u64::from(out.expired_overwritten);
                    if w.is_empty() {
                        break;
                    }
                }
            }
            let emptied = w.is_empty();
            if !emptied {
                w.resume_auto_shrink();
            }
            (deleted, expired, emptied, w.has_volatile())
        });
        match deleted {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some((deleted, expired, emptied, has_volatile))) => {
                // port of valkey-9.1.2 t_hash.c:hdelCommand: signal, notify `hdel`
                // and move dirty first; the `del` for an emptied key comes after,
                // like C's `dbDelete` + `notifyKeyspaceEvent(del)` after `hdelCommand`
                // emits `hdel`.
                self.hash_write_tail(db, &a[1], has_volatile && !emptied, expired);
                if deleted > 0 {
                    self.hash_changed(db, &a[1], &[HDEL], deleted, || a.to_vec());
                }
                if deleted > 0 && emptied {
                    // An emptied key is a `dbDelete` (`server.lazyfree_lazy_server_del`).
                    let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
                    self.db_delete(db, &a[1], allow_async);
                    self.notify_keyspace_event(notify::DEL, &a[1], db);
                }
                integer(deleted as i64)
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hgetdelCommand (9.1; E5: expiry-aware)
    pub(super) fn hash_getdel(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 4 || !eq(&a[2], b"fields") {
            return syntax();
        }
        let num_fields = match long(&a[3]) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        // numfields must be > 0 and match the provided number of fields.
        if num_fields <= 0 || num_fields as usize != a.len() - 4 {
            return err(
                b"ERR numfields should be greater than 0 and match the provided number of fields",
            );
        }
        // Non-existing keys are empty hashes: a series of null bulks.
        let got = self.hash_write(db, &a[1], false, |w| {
            w.pause_auto_shrink();
            let mut out = Vec::new();
            array_header(&mut out, num_fields as usize);
            let mut deleted = 0u64;
            let mut expired = 0u64;
            // C looks each field up before deleting it; fields after the key
            // emptied reply null.
            let mut alive = true;
            for f in a[4..].iter() {
                if alive {
                    match w.as_ref().get(f) {
                        Some(v) => value_into(&mut out, v),
                        None => out.extend_from_slice(b"$-1\r\n"),
                    }
                    let d = w.delete(f);
                    if d.deleted {
                        deleted += 1;
                        expired += u64::from(d.expired_overwritten);
                        alive = !w.is_empty();
                    }
                } else {
                    out.extend_from_slice(b"$-1\r\n");
                }
            }
            if alive {
                w.resume_auto_shrink();
            }
            (out, deleted, expired, !alive, w.has_volatile())
        });
        match got {
            Err(()) => wrong(),
            Ok(None) => {
                let mut out = Vec::new();
                array_header(&mut out, num_fields as usize);
                for _ in 0..num_fields {
                    out.extend_from_slice(b"$-1\r\n");
                }
                out
            }
            Ok(Some((out, deleted, expired, emptied, has_volatile))) => {
                // As in `hash_del`: `hdel` before the `del` of an emptied key.
                self.hash_write_tail(db, &a[1], has_volatile && !emptied, expired);
                if deleted > 0 {
                    self.hash_changed(db, &a[1], &[HDEL], deleted, || a.to_vec());
                }
                if deleted > 0 && emptied {
                    let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
                    self.db_delete(db, &a[1], allow_async);
                    self.notify_keyspace_event(notify::DEL, &a[1], db);
                }
                out
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hlenCommand
    pub(super) fn hash_len(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        match self.hash_read(db, &a[1], true, true, |h| h.len()) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(n)) => integer(n as i64),
        }
    }

    // port of valkey-9.1.2 t_hash.c:hstrlenCommand
    pub(super) fn hash_strlen(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        match self.hash_read(db, &a[1], true, true, |h| h.value_len(&a[2])) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(n)) => integer(n as i64),
        }
    }

    // port of valkey-9.1.2 t_hash.c:hexistsCommand
    pub(super) fn hash_exists(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        match self.hash_read(db, &a[1], true, true, |h| h.exists(&a[2])) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(true)) => integer(1),
            Ok(Some(false)) => integer(0),
        }
    }

    // port of valkey-9.1.2 t_hash.c:genericHgetallCommand
    fn hash_getall(&mut self, db: u32, a: &[Vec<u8>], fields: bool, values: bool) -> Vec<u8> {
        // HGETALL/HKEYS/HVALS on a missing key are all an empty array in RESP2.
        let empty: Vec<u8> = b"*0\r\n".to_vec();
        let reply = self.hash_read(db, &a[1], true, true, |h| {
            let mut out = Vec::new();
            let n = h.len();
            array_header(&mut out, n * (fields as usize + values as usize));
            h.for_each(|f, v| {
                if fields {
                    bulk_into(&mut out, f);
                }
                if values {
                    value_into(&mut out, v);
                }
            });
            out
        });
        match reply {
            Err(()) => wrong(),
            Ok(None) => empty,
            Ok(Some(reply)) => reply,
        }
    }

    // port of valkey-9.1.2 t_hash.c:hkeysCommand
    pub(super) fn hash_keys(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_getall(db, a, true, false)
    }

    // port of valkey-9.1.2 t_hash.c:hvalsCommand
    pub(super) fn hash_vals(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_getall(db, a, false, true)
    }

    // port of valkey-9.1.2 t_hash.c:hgetallCommand
    pub(super) fn hash_getall_cmd(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_getall(db, a, true, true)
    }
}

impl Server {
    // port of valkey-9.1.2 t_hash.c:hincrbyCommand (E5: overwriting an expired
    // field clears its expiry and reports the lazy expiry; propagation stays
    // the original HINCRBY when the field had no expiry, and the HSET rewrite
    // otherwise — here the HINCRBY form is kept and the field expiry is gone,
    // like C's inline `hexpire` path at t_hash.c:1044)
    pub(super) fn hash_incrby(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let incr = match long(&a[3]) {
            Ok(n) => n,
            Err(_) => return err(b"ERR value is not an integer or out of range"),
        };
        let updated = self.hash_write(db, &a[1], true, |w| {
            let mut old = 0i64;
            if let Some(v) = w.as_ref().get(&a[2]) {
                match v {
                    HashValue::Int(n) => old = n,
                    HashValue::Str(s) => match string2ll(s) {
                        Some(n) => old = n,
                        None => return Err(()),
                    },
                }
            }
            if (incr < 0 && old < 0 && incr < (i64::MIN - old))
                || (incr > 0 && old > 0 && incr > (i64::MAX - old))
            {
                return Ok(None);
            }
            let new = old + incr;
            let out = w.set(
                &a[2],
                new.to_string().as_bytes(),
                keyspace::hash::EXPIRY_NONE,
                false,
            );
            Ok(Some((new, out.expired_overwritten, w.has_volatile())))
        });
        match updated {
            Err(()) => wrong(),
            // Unreachable: `create` is true.
            Ok(None) => wrong(),
            Ok(Some(Err(()))) => err(b"ERR hash value is not an integer"),
            Ok(Some(Ok(None))) => err(b"ERR increment or decrement would overflow"),
            Ok(Some(Ok(Some((new, expired, has_volatile))))) => {
                self.hash_write_tail(db, &a[1], has_volatile, u64::from(expired));
                self.hash_changed(db, &a[1], &[HINCRBY], 1, || a.to_vec());
                integer(new)
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hincrbyfloatCommand (E5: as above; the
    // propagation rewrite to HSET with the final value is unconditional)
    pub(super) fn hash_incrbyfloat(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let incr = match parse_valkey_long_double(&a[3]) {
            Some(x) => x,
            None => return err(b"ERR value is not a valid float"),
        };
        if matches!(
            incr.category(),
            rustc_apfloat::Category::NaN | rustc_apfloat::Category::Infinity
        ) {
            return err(b"ERR value is NaN or Infinity");
        }
        let updated = self.hash_write(db, &a[1], true, |w| {
            let mut old = rustc_apfloat::ieee::X87DoubleExtended::from_i128(0).value;
            if let Some(v) = w.as_ref().get(&a[2]) {
                match v {
                    HashValue::Int(n) => {
                        old = rustc_apfloat::ieee::X87DoubleExtended::from_i128(n as i128).value
                    }
                    HashValue::Str(s) => match parse_valkey_long_double(s) {
                        Some(x) => old = x,
                        None => return Err(()),
                    },
                }
            }
            let new = old.add_r(incr, Round::NearestTiesToEven).value;
            if matches!(
                new.category(),
                rustc_apfloat::Category::NaN | rustc_apfloat::Category::Infinity
            ) {
                return Ok(None);
            }
            let text = format_long_double(new);
            let out = w.set(&a[2], text.as_bytes(), keyspace::hash::EXPIRY_NONE, false);
            Ok(Some((text, out.expired_overwritten, w.has_volatile())))
        });
        match updated {
            Err(()) => wrong(),
            // Unreachable: `create` is true.
            Ok(None) => wrong(),
            Ok(Some(Err(()))) => err(b"ERR hash value is not a float"),
            Ok(Some(Ok(None))) => err(b"ERR increment would produce NaN or Infinity"),
            Ok(Some(Ok(Some((text, expired, has_volatile))))) => {
                self.hash_write_tail(db, &a[1], has_volatile, u64::from(expired));
                // port of valkey-9.1.2 t_hash.c:hincrbyfloatCommand: always
                // replicate as HSET with the final value, so float formatting
                // never diverges on replicas or after an AOF restart.
                self.hash_changed(db, &a[1], &[HINCRBYFLOAT], 1, || {
                    vec![
                        b"HSET".to_vec(),
                        a[1].clone(),
                        a[2].clone(),
                        text.as_bytes().to_vec(),
                    ]
                });
                bulk(text.as_bytes())
            }
        }
    }

    // port of valkey-9.1.2 t_hash.c:hscanCommand (no expiry)
    pub(super) fn hash_scan(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("hscan");
        }
        let Some(cursor) = string2ull(&a[2]) else {
            return err(b"ERR invalid cursor");
        };
        // port of valkey-9.1.2 t_hash.c:hscanCommand: the cursor is parsed, then
        // the key is looked up (`lookupKeyReadOrReply` + `checkType`), and only
        // then are the options parsed (`scanGenericCommandWithOptions`). So a
        // missing key answers an empty scan even with a trailing COUNT/MATCH, and
        // a wrong type beats a bad option. The options therefore parse inside the
        // lookup closure, which runs only for a live hash.
        // port of valkey-9.1.2 db.c:lookupKeyRead: the lookup counts a keyspace
        // hit or miss like every other read.
        let reply = self.hash_read(db, &a[1], true, true, |h| {
            let pattern: Vec<u8> = b"*".to_vec();
            let mut pattern = pattern;
            let mut count = 10usize;
            let mut novalues = false;
            let mut i = 3;
            while i < a.len() {
                let more = a.len() - i >= 2;
                if eq(&a[i], b"count") && more {
                    let Some(n) = std::str::from_utf8(&a[i + 1])
                        .ok()
                        .and_then(|text| text.parse::<i64>().ok())
                        .filter(|n| n.to_string().as_bytes() == a[i + 1].as_slice())
                    else {
                        return err(b"ERR value is not an integer or out of range");
                    };
                    if n < 1 {
                        return syntax();
                    }
                    count = n.min(usize::MAX as i64) as usize;
                    i += 2;
                } else if eq(&a[i], b"match") && more {
                    pattern = a[i + 1].clone();
                    i += 2;
                } else if eq(&a[i], b"novalues") {
                    novalues = true;
                    i += 1;
                } else {
                    return syntax();
                }
            }
            let use_pattern = !(pattern.len() == 1 && pattern[0] == b'*');
            // port of valkey-9.1.2 db.c:scanGenericCommandWithOptions (OBJ_HASH)
            let mut items: Vec<u8> = Vec::new();
            let mut n = 0usize;
            let mut next = 0u64;
            match h.encoding() {
                keyspace::Encoding::Listpack => {
                    // Small hashes reply with everything in a single call.
                    h.for_each(|f, v| {
                        if use_pattern && !glob(&pattern, f) {
                            return;
                        }
                        bulk_into(&mut items, f);
                        if !novalues {
                            value_into(&mut items, v);
                        }
                        n += 1;
                    });
                }
                keyspace::Encoding::Hashtable => {
                    // port of valkey-9.1.2 db.c:scanGenericCommandWithOptions
                    // (OBJ_HASH): up to `count` sampled entries per call, over at
                    // most `count * 10 + 1` pages (`do { scan } while (cursor &&
                    // maxiterations-- && sampled < count)` with post-decrement).
                    let mut maxiterations = count.saturating_mul(10);
                    let mut sampled = 0;
                    let mut cur = cursor as usize;
                    while let Some((next_cursor, page)) = h.scan_page(cur) {
                        cur = next_cursor as usize;
                        for (f, v) in &page {
                            sampled += 1;
                            if use_pattern && !glob(&pattern, f) {
                                continue;
                            }
                            bulk_into(&mut items, f);
                            if !novalues {
                                bulk_into(&mut items, v);
                            }
                            n += 1;
                        }
                        if cur == 0 {
                            break;
                        }
                        if maxiterations == 0 {
                            break;
                        }
                        maxiterations -= 1;
                        if sampled >= count {
                            break;
                        }
                    }
                    next = cur as u64;
                }
                _ => {}
            }
            let mut out = b"*2\r\n".to_vec();
            // port of valkey-9.1.2 db.c:scanGenericCommandWithOptions: the
            // cursor is a bulk string (like SCAN), not an integer.
            bulk_into(&mut out, next.to_string().as_bytes());
            out.extend_from_slice(format!("*{}\r\n", n * if novalues { 1 } else { 2 }).as_bytes());
            out.extend_from_slice(&items);
            out
        });
        match reply {
            Err(()) => wrong(),
            // port of valkey-9.1.2 t_hash.c:hscanCommand (missing key: empty scan)
            Ok(None) => b"*2\r\n$1\r\n0\r\n*0\r\n".to_vec(),
            Ok(Some(reply)) => reply,
        }
    }
}

// port of valkey-9.1.2 db.c:hashtableScanCallback (OBJ_HASH) +
// db.c:scanGenericCommandWithOptions (the hashtable loop)
//
// (The scan loop lives in `keyspace::hash::HashRef::scan_page`, which only
// reads; MATCH filtering stays here with the server's glob.)

impl Server {
    // port of valkey-9.1.2 t_hash.c:hrandfieldCommand (no expiry: the retry
    // loop never skips; E1 reads never reclaim)
    pub(super) fn hash_randfield(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() >= 3 {
            let l = match long(&a[2]) {
                Ok(l) => l,
                Err(_) => {
                    return err(b"ERR value is not an integer or out of range");
                }
            };
            // port of valkey-9.1.2 t_hash.c:hrandfieldCommand
            // (`getRangeLongFromObjectOrReply` with `-LONG_MAX..LONG_MAX`):
            // LONG_MIN parses but is out of range (the only i64 outside it).
            if l == i64::MIN {
                return err(format!(
                    "ERR value is out of range, value must between {} and {}",
                    -i64::MAX,
                    i64::MAX
                )
                .as_bytes());
            }
            if a.len() > 4 || (a.len() == 4 && !eq(&a[3], b"withvalues")) {
                return syntax();
            }
            let withvalues = a.len() == 4;
            if withvalues && !(-i64::MAX / 2..=i64::MAX / 2).contains(&l) {
                return err(b"ERR value is out of range");
            }
            return self.hash_randfield_count(db, &a[1], l, withvalues);
        }
        // No count: one random field, or null on a missing/empty hash.
        match self.hash_read(db, &a[1], true, true, |h| h.random_pair()) {
            Err(()) => wrong(),
            Ok(None) => null(),
            Ok(Some(None)) => null(),
            Ok(Some(Some((f, _)))) => bulk(&f),
        }
    }

    // port of valkey-9.1.2 t_hash.c:hrandfieldWithCountCommand (RESP2: flat
    // pairs; RESP3 nesting does not exist here, the server speaks RESP2)
    fn hash_randfield_count(&mut self, db: u32, key: &[u8], l: i64, withvalues: bool) -> Vec<u8> {
        let reply = self.hash_read(db, key, true, true, |h| {
            let size = h.len();
            let mut out = Vec::new();
            if l >= 0 {
                // Unique sampling of `count` elements.
                let count = l as usize;
                if count == 0 {
                    array_header(&mut out, 0);
                    return out;
                }
                if count >= size {
                    // CASE 2: the whole hash, in iterator order.
                    array_header(&mut out, size * if withvalues { 2 } else { 1 });
                    h.for_each(|f, v| {
                        bulk_into(&mut out, f);
                        if withvalues {
                            value_into(&mut out, v);
                        }
                    });
                    return out;
                }
                if h.encoding() == keyspace::Encoding::Listpack {
                    // CASE 2.5: unique listpack sampling (small hashes).
                    let pairs = h.random_pairs_unique(count).expect("listpack encoding");
                    hash_randfield_reply(&pairs, withvalues, &mut out);
                    return out;
                }
                if count * HRANDFIELD_SUB_STRATEGY_MUL > size {
                    // CASE 3: collect all pairs, remove random ones down to count.
                    hash_randfield_subtract(h, count, withvalues, &mut out);
                    return out;
                }
                // CASE 4: sample until `count` unique fields (at most count*10 tries).
                let mut seen = std::collections::HashSet::new();
                let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                let mut maxtries = count.saturating_mul(10).max(1);
                while pairs.len() < count && maxtries > 0 {
                    maxtries -= 1;
                    let Some((f, v)) = h.random_pair() else {
                        break;
                    };
                    if seen.insert(f.clone()) {
                        pairs.push((f, v));
                    }
                }
                array_header(&mut out, pairs.len() * if withvalues { 2 } else { 1 });
                for (f, v) in &pairs {
                    bulk_into(&mut out, f);
                    if withvalues {
                        bulk_into(&mut out, v);
                    }
                }
                out
            } else {
                // CASE 1 (negative count): sampling with replacement, in order.
                let mut count = (-l) as usize;
                if count == 0 {
                    array_header(&mut out, 0);
                    return out;
                }
                if h.encoding() == keyspace::Encoding::Listpack {
                    // CASE 1 (listpack): chunked draws with replacement.
                    let mut pairs = Vec::new();
                    while count > 0 {
                        let chunk = count.min(HRANDFIELD_RANDOM_SAMPLE_LIMIT);
                        count -= chunk;
                        pairs.extend(h.random_pairs_repeat(chunk).expect("listpack encoding"));
                    }
                    hash_randfield_reply(&pairs, withvalues, &mut out);
                    return out;
                }
                array_header(&mut out, count * if withvalues { 2 } else { 1 });
                while count > 0 {
                    count -= 1;
                    let Some((f, v)) = h.random_pair() else {
                        break;
                    };
                    bulk_into(&mut out, &f);
                    if withvalues {
                        bulk_into(&mut out, &v);
                    }
                }
                out
            }
        });
        match reply {
            Err(()) => wrong(),
            // Missing key with a count is an empty array.
            Ok(None) => b"*0\r\n".to_vec(),
            Ok(Some(reply)) => reply,
        }
    }
}

const HRANDFIELD_SUB_STRATEGY_MUL: usize = 3;
const HRANDFIELD_RANDOM_SAMPLE_LIMIT: usize = 1000;

// Flat RESP2 reply for a set of pairs (WITHVALUES adds each value).
fn hash_randfield_reply(pairs: &[(Vec<u8>, Vec<u8>)], withvalues: bool, out: &mut Vec<u8>) {
    array_header(out, pairs.len() * if withvalues { 2 } else { 1 });
    for (f, v) in pairs {
        bulk_into(out, f);
        if withvalues {
            bulk_into(out, v);
        }
    }
}

// port of valkey-9.1.2 t_hash.c:hrandfieldWithCountCommand (CASE 3)
fn hash_randfield_subtract(h: &HashRef<'_>, count: usize, withvalues: bool, out: &mut Vec<u8>) {
    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    h.for_each(|f, v| pairs.push((f.to_vec(), v.to_vec())));
    while pairs.len() > count {
        let idx = encodings::hashtable::hashtable_random_u32() as usize % pairs.len();
        pairs.swap_remove(idx);
    }
    hash_randfield_reply(&pairs, withvalues, out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::tests::{client, run};

    fn exec(server: &mut Server, c: &mut Client, line: &str) -> String {
        let parts: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
        String::from_utf8_lossy(&run(server, c, &parts)).into_owned()
    }

    #[test]
    fn hset_hget_hmget_hdel_roundtrip() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "HSET h f1 v1 f2 v2"), ":2\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSET h f1 v1"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET h f1"), "$2\r\nv1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET h nope"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET missing f"), "$-1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HMGET h f1 nope f2"),
            "*3\r\n$2\r\nv1\r\n$-1\r\n$2\r\nv2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HLEN h"), ":2\r\n");
        assert_eq!(exec(&mut s, &mut c, "HLEN missing"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h f1"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h nope"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSTRLEN h f1"), ":2\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSETNX h f1 x"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSETNX h f3 x"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HDEL h f1 f1"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "TYPE h"), "+hash\r\n");
        assert_eq!(exec(&mut s, &mut c, "HDEL h f2 f3"), ":2\r\n");
        assert_eq!(exec(&mut s, &mut c, "TYPE h"), "+none\r\n");
        assert_eq!(exec(&mut s, &mut c, "HDEL missing f"), ":0\r\n");
    }

    #[test]
    fn hash_wrongtype_and_arity() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "SET s v"), "+OK\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HGET s f"),
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSET h f"),
            "-ERR wrong number of arguments for 'hset' command\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSET h"),
            "-ERR wrong number of arguments for 'hset' command\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN s 0 FOO"),
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        );
    }

    #[test]
    fn hash_randfield_count_and_range() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            exec(
                &mut s,
                &mut c,
                "HSET h a 1 b 2 c 3 d 4 e 5 f 6 g 7 h 8 i 9 j 10"
            ),
            ":10\r\n"
        );
        // port of valkey-9.1.2 tests/unit/type/hash.tcl ("HRANDFIELD with
        // <count> - listpack"): unique sampling of 8 of 10 returns 8 fields.
        for _ in 0..20 {
            let reply = exec(&mut s, &mut c, "HRANDFIELD h 8");
            let fields: Vec<&str> = reply
                .split("\r\n")
                .skip(2)
                .step_by(2)
                .filter(|part| !part.is_empty() && !part.starts_with(['$', '*', ':']))
                .collect();
            assert_eq!(fields.len(), 8);
        }
        // port of valkey-9.1.2 t_hash.c:hrandfieldCommand (LONG_MIN parses but
        // is out of the -LONG_MAX..LONG_MAX range).
        assert_eq!(
            exec(&mut s, &mut c, "HRANDFIELD h -9223372036854775808"),
            "-ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807\r\n"
        );
        assert_eq!(
            exec(
                &mut s,
                &mut c,
                "HRANDFIELD h -9223372036854775808 withvalues"
            ),
            "-ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HRANDFIELD h x"),
            "-ERR value is not an integer or out of range\r\n"
        );
    }

    #[test]
    fn hash_getall_hkeys_hvals_hscan() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1 b 2"), ":2\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HGETALL h"),
            "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HKEYS h"),
            "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HVALS h"),
            "*2\r\n$1\r\n1\r\n$1\r\n2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HGETALL missing"), "*0\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN h 0"),
            "*2\r\n$1\r\n0\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN h 0 MATCH a*"),
            "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN h 0 NOVALUES"),
            "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN missing 0"),
            "*2\r\n$1\r\n0\r\n*0\r\n"
        );
        // port of valkey-9.1.2 t_hash.c:hscanCommand: the lookup precedes the
        // option parse, so a missing key answers an empty scan even with a
        // trailing COUNT, and a wrong type beats a bad option.
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN missing 0 COUNT"),
            "*2\r\n$1\r\n0\r\n*0\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN missing 0 MATCH x*"),
            "*2\r\n$1\r\n0\r\n*0\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HSCAN h xx"),
            "-ERR invalid cursor\r\n"
        );
    }

    #[test]
    fn hash_incrby() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "HINCRBY h f 5"), ":5\r\n");
        assert_eq!(exec(&mut s, &mut c, "HINCRBY h f -2"), ":3\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HINCRBY h f x"),
            "-ERR value is not an integer or out of range\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HSET h2 s str"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HINCRBY h2 s 1"),
            "-ERR hash value is not an integer\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HINCRBYFLOAT h g 1.5"),
            "$3\r\n1.5\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HINCRBYFLOAT h g x"),
            "-ERR value is not a valid float\r\n"
        );
    }

    #[test]
    fn hash_getdel() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1 b 2"), ":2\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HGETDEL h FIELDS 2 a c"),
            "*2\r\n$1\r\n1\r\n$-1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HGETALL h"),
            "*2\r\n$1\r\nb\r\n$1\r\n2\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HGETDEL h FIELDS 1 b"),
            "*1\r\n$1\r\n2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "TYPE h"), "+none\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HGETDEL missing FIELDS 1 a"),
            "*1\r\n$-1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HGETDEL h FIELDS 2 a"),
            "-ERR numfields should be greater than 0 and match the provided number of fields\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HGETDEL h X 1 a"),
            "-ERR syntax error\r\n"
        );
    }
}
