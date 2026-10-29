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
    SetExpireResult, with_hash_context, with_hash_now,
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
        // field-expiry checks see this command's time, and `checkAlreadyExpired`
        // sees the loading flag (expire.c `!server.loading`).
        let state = with_hash_context(now, loading, || {
            match database
                .lookup_hash_unless_due(key, touch, |t| !loading && expiry::is_due(t, now))
            {
                HashLookup::Hash(hash) => {
                    result = Some(f(&hash));
                    1
                }
                HashLookup::Missing => 0,
                HashLookup::WrongType => 2,
                HashLookup::Due => 3,
            }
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
        let state = with_hash_context(now, loading, || {
            match database.lookup_hash_write_unless_due(key, |t| !loading && expiry::is_due(t, now))
            {
                HashWriteLookup::Hash(mut hash) => {
                    result = Some((f.take().expect("called once"))(&mut hash));
                    1
                }
                HashWriteLookup::Missing => 0,
                HashWriteLookup::WrongType => 2,
                HashWriteLookup::Due => 3,
            }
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
                let out =
                    with_hash_context(now, loading, || (f.take().expect("called once"))(&mut hash));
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

// port of valkey-9.1.2 t_hash.c (the sync-path `hexpired`, NOTIFY_HASH)
const HEXPIRED_HASH: Event = (config::NOTIFY_HASH, "hexpired");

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
            self.notify_keyspace_event(HEXPIRED_HASH, key, db);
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
            // Port of t_hash.c:hsetnxCommand: the HSET-vs-HSETNX propagation
            // decision reads `hashTypeHasVolatileFields` from *before* the
            // set (a replica cannot trust HSETNX when the source had volatile
            // fields, even if the set itself cleared the last one); the
            // write tail below syncs the index with the state after it.
            let volatile_before = w.has_volatile();
            // HSETNX on an expired field overwrites it: the lookup hides
            // expiry (E1), so an expired field counts as absent, like C's
            // `hashTypeExists` missing on an expired field.
            if with_hash_now(now, || w.exists(&a[2])) {
                return (false, 0u64, volatile_before, volatile_before);
            }
            // port of valkey-9.1.2 t_hash.c:hashTypeTryConversion (only new fields)
            w.try_convert(&[&a[2]], &[&a[3]]);
            let out = w.set(&a[2], &a[3], keyspace::hash::EXPIRY_NONE, false);
            (
                out.created,
                u64::from(out.expired_overwritten),
                volatile_before,
                w.has_volatile(),
            )
        });
        match created {
            Err(()) => wrong(),
            Ok(Some((false, _, _, _))) => integer(0),
            // Unreachable: `create` is true, and a missing key takes the set path.
            Ok(None) => integer(0),
            Ok(Some((true, expired, volatile_before, volatile_after))) => {
                self.hash_write_tail(db, &a[1], volatile_after, expired);
                // port of valkey-9.1.2 t_hash.c:hsetnxCommand (replication):
                // with volatile fields the command propagates as HSET with
                // the final value, since the replica cannot know the field's
                // expiry state (an HSETNX there could wrongly no-op).
                if volatile_before {
                    let value = a[3].clone();
                    self.hash_changed(db, &a[1], &[HSET], 1, || {
                        vec![b"HSET".to_vec(), a[1].clone(), a[2].clone(), value]
                    });
                } else {
                    self.hash_changed(db, &a[1], &[HSET], 1, || a.to_vec());
                }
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
            // port of valkey-9.1.2 t_hash.c:genericHgetallCommand: the reply
            // length is deferred (expired-but-unreclaimed fields are hidden
            // by the validated walk, so `len()` over-counts them).
            let mut body = Vec::new();
            let mut n = 0usize;
            h.for_each(|f, v| {
                n += 1;
                if fields {
                    bulk_into(&mut body, f);
                }
                if values {
                    value_into(&mut body, v);
                }
            });
            let mut out = Vec::new();
            array_header(&mut out, n * (fields as usize + values as usize));
            out.extend_from_slice(&body);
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
            // port of valkey-9.1.2 t_hash.c:hincrbyCommand: the read hides a
            // lazy-expired field (value starts from 0, TTL cleared), while a
            // live field keeps its expiry through the set below.
            let volatile_before = w.has_volatile();
            let expiry = w
                .as_ref()
                .field_expiry(&a[2])
                .unwrap_or(keyspace::hash::EXPIRY_NONE);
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
            let out = w.set(&a[2], new.to_string().as_bytes(), expiry, false);
            Ok(Some((
                new,
                out.expired_overwritten,
                w.has_volatile(),
                volatile_before,
                expiry,
            )))
        });
        match updated {
            Err(()) => wrong(),
            // Unreachable: `create` is true.
            Ok(None) => wrong(),
            Ok(Some(Err(()))) => err(b"ERR hash value is not an integer"),
            Ok(Some(Ok(None))) => err(b"ERR increment or decrement would overflow"),
            Ok(Some(Ok(Some((new, expired, has_volatile, volatile_before, expiry))))) => {
                self.hash_write_tail(db, &a[1], has_volatile, u64::from(expired));
                // port of valkey-9.1.2 t_hash.c:hincrbyCommand (replication):
                // with volatile fields the command propagates as HSET or
                // HSETEX PXAT with the final value, since the replica cannot
                // know the field's expiry state.
                if volatile_before && expiry != keyspace::hash::EXPIRY_NONE {
                    let value = new.to_string().into_bytes();
                    self.hash_changed(db, &a[1], &[HINCRBY], 1, || {
                        vec![
                            b"HSETEX".to_vec(),
                            a[1].clone(),
                            b"PXAT".to_vec(),
                            expiry.to_string().into_bytes(),
                            b"FIELDS".to_vec(),
                            b"1".to_vec(),
                            a[2].clone(),
                            value,
                        ]
                    });
                } else if volatile_before {
                    let value = new.to_string().into_bytes();
                    self.hash_changed(db, &a[1], &[HINCRBY], 1, || {
                        vec![b"HSET".to_vec(), a[1].clone(), a[2].clone(), value]
                    });
                } else {
                    self.hash_changed(db, &a[1], &[HINCRBY], 1, || a.to_vec());
                }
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
            // As in `hash_incrby`: a live field keeps its expiry.
            let expiry = w
                .as_ref()
                .field_expiry(&a[2])
                .unwrap_or(keyspace::hash::EXPIRY_NONE);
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
            let out = w.set(&a[2], text.as_bytes(), expiry, false);
            Ok(Some((
                text,
                out.expired_overwritten,
                w.has_volatile(),
                expiry,
            )))
        });
        match updated {
            Err(()) => wrong(),
            // Unreachable: `create` is true.
            Ok(None) => wrong(),
            Ok(Some(Err(()))) => err(b"ERR hash value is not a float"),
            Ok(Some(Ok(None))) => err(b"ERR increment would produce NaN or Infinity"),
            Ok(Some(Ok(Some((text, expired, has_volatile, expiry))))) => {
                self.hash_write_tail(db, &a[1], has_volatile, u64::from(expired));
                // port of valkey-9.1.2 t_hash.c:hincrbyfloatCommand: always
                // replicate as HSET or HSETEX PXAT with the final value, so
                // float formatting never diverges on replicas or after an
                // AOF restart, and the replica keeps the field's expiry.
                if expiry != keyspace::hash::EXPIRY_NONE {
                    self.hash_changed(db, &a[1], &[HINCRBYFLOAT], 1, || {
                        vec![
                            b"HSETEX".to_vec(),
                            a[1].clone(),
                            b"PXAT".to_vec(),
                            expiry.to_string().into_bytes(),
                            b"FIELDS".to_vec(),
                            b"1".to_vec(),
                            a[2].clone(),
                            text.as_bytes().to_vec(),
                        ]
                    });
                } else {
                    self.hash_changed(db, &a[1], &[HINCRBYFLOAT], 1, || {
                        vec![
                            b"HSET".to_vec(),
                            a[1].clone(),
                            a[2].clone(),
                            text.as_bytes().to_vec(),
                        ]
                    });
                }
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
    // port of valkey-9.1.2 t_hash.c:hrandfieldCommand (E5: the 100-try retry
    // skips expired fields without deleting them, in `HashRef::random_pair`)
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
                    // CASE 2: the whole hash, in iterator order. The length
                    // is deferred: expired-but-unreclaimed fields are hidden
                    // by the walk, so `size` over-counts them (C's
                    // `set_deferred_response`).
                    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                    h.for_each(|f, v| pairs.push((f.to_vec(), v.to_vec())));
                    hash_randfield_reply(&pairs, withvalues, &mut out);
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
                // Deferred length: `random_pair` gives up (None) once the
                // 100-try budget finds only expired fields, so fewer than
                // `count` pairs may come back (C's `set_deferred_response`).
                let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                while count > 0 {
                    count -= 1;
                    let Some((f, v)) = h.random_pair() else {
                        break;
                    };
                    pairs.push((f, v));
                }
                hash_randfield_reply(&pairs, withvalues, &mut out);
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

// ---------------------------------------------------------------------------------------
// Field expiry commands (port of valkey-9.1.2 t_hash.c:hexpireGeneric etc.)
// ---------------------------------------------------------------------------------------

const HDEL_CMD: &[u8] = b"HDEL";
const HPEXPIREAT_CMD: &[u8] = b"HPEXPIREAT";
const HPERSIST_CMD: &[u8] = b"HPERSIST";
const HEXPIRE_EVENT: Event = (config::NOTIFY_HASH, "hexpire");
const HPERSIST_EVENT: Event = (config::NOTIFY_HASH, "hpersist");

/// `EXPIRE_BULK_LIMIT` of db.c: the HDEL propagation batch cap.
const EXPIRE_BULK_LIMIT: usize = 1024;

/// One integer element of an array reply (`:n\r\n`).
fn int_elem(out: &mut Vec<u8>, n: i64) {
    out.push(b':');
    int_into(out, n);
    out.extend_from_slice(b"\r\n");
}

fn numfields_error() -> Vec<u8> {
    err(b"ERR numfields should be greater than 0 and match the provided number of fields")
}

// port of valkey-9.1.2 expire.c:convertExpireArgumentToUnixTime
fn convert_expire_arg(
    param: &[u8],
    basetime: i64,
    seconds: bool,
    cmd: &str,
) -> Result<i64, Vec<u8>> {
    let Some(mut when) = string2ll(param) else {
        return Err(err(b"ERR value is not an integer or out of range"));
    };
    if when < 0 {
        return Err(err(
            format!("ERR invalid expire time in '{cmd}' command").as_bytes()
        ));
    }
    if seconds {
        if when > i64::MAX / 1000 {
            return Err(err(
                format!("ERR invalid expire time in '{cmd}' command").as_bytes()
            ));
        }
        when *= 1000;
    }
    if when > i64::MAX - basetime {
        return Err(err(
            format!("ERR invalid expire time in '{cmd}' command").as_bytes()
        ));
    }
    Ok(when + basetime)
}

// port of valkey-9.1.2 expire.c:parseExtendedExpireArgumentsOrReply
fn parse_hexpire_flags(args: &[Vec<u8>]) -> Result<Option<ExpireFlag>, Vec<u8>> {
    let mut flag: Option<ExpireFlag> = None;
    let mut nx = false;
    let mut xx = false;
    let mut gt = false;
    let mut lt = false;
    for arg in args {
        if eq(arg, b"nx") {
            flag = Some(ExpireFlag::Nx);
            nx = true;
        } else if eq(arg, b"xx") {
            flag = Some(ExpireFlag::Xx);
            xx = true;
        } else if eq(arg, b"gt") {
            flag = Some(ExpireFlag::Gt);
            gt = true;
        } else if eq(arg, b"lt") {
            flag = Some(ExpireFlag::Lt);
            lt = true;
        } else {
            return Err(err(format!(
                "ERR Unsupported option {}",
                String::from_utf8_lossy(arg)
            )
            .as_bytes()));
        }
        let _ = flag;
    }
    if (nx && xx) || (nx && gt) || (nx && lt) {
        return Err(err(
            b"ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if gt && lt {
        return Err(err(
            b"ERR GT and LT options at the same time are not compatible",
        ));
    }
    Ok(flag)
}

/// The extended string/hash options (`parseExtendedCommandArgumentsOrReply`
/// for `COMMAND_HSET` / `COMMAND_HGET`): NX/XX/FNX/FXX, KEEPTTL/PERSIST and
/// one of EX/PX/EXAT/PXAT with its raw argument.
struct SetExOpts {
    nx: bool,
    xx: bool,
    fnx: bool,
    fxx: bool,
    keepttl: bool,
    persist: bool,
    expire: Option<(Vec<u8>, bool, bool)>,
}

impl SetExOpts {
    /// Parses `args` (the options between the key and FIELDS), `hget` selects
    /// the HGET option set (PERSIST instead of NX/XX/FNX/FXX/KEEPTTL).
    // port of valkey-9.1.2 server.c:parseExtendedCommandArgumentsOrReply
    fn parse(args: &[Vec<u8>], hget: bool) -> Result<Self, Vec<u8>> {
        let mut opts = SetExOpts {
            nx: false,
            xx: false,
            fnx: false,
            fxx: false,
            keepttl: false,
            persist: false,
            expire: None,
        };
        let mut i = 0;
        while i < args.len() {
            let arg = &args[i];
            let next = args.get(i + 1);
            if !hget && eq(arg, b"nx") && !opts.xx {
                opts.nx = true;
            } else if !hget && eq(arg, b"xx") && !opts.nx {
                opts.xx = true;
            } else if !hget && eq(arg, b"fnx") && !opts.fxx {
                opts.fnx = true;
            } else if !hget && eq(arg, b"fxx") && !opts.fnx {
                opts.fxx = true;
            } else if !hget && eq(arg, b"keepttl") && !opts.persist && opts.expire.is_none() {
                opts.keepttl = true;
            } else if hget && eq(arg, b"persist") && opts.expire.is_none() && !opts.keepttl {
                opts.persist = true;
            } else if eq(arg, b"ex") && !opts.keepttl && !opts.persist && opts.expire.is_none() {
                let Some(next) = next else {
                    return Err(syntax());
                };
                opts.expire = Some((next.clone(), false, false));
                i += 1;
            } else if eq(arg, b"px") && !opts.keepttl && !opts.persist && opts.expire.is_none() {
                let Some(next) = next else {
                    return Err(syntax());
                };
                opts.expire = Some((next.clone(), true, false));
                i += 1;
            } else if eq(arg, b"exat") && !opts.keepttl && !opts.persist && opts.expire.is_none() {
                let Some(next) = next else {
                    return Err(syntax());
                };
                opts.expire = Some((next.clone(), false, true));
                i += 1;
            } else if eq(arg, b"pxat") && !opts.keepttl && !opts.persist && opts.expire.is_none() {
                let Some(next) = next else {
                    return Err(syntax());
                };
                opts.expire = Some((next.clone(), true, true));
                i += 1;
            } else {
                return Err(syntax());
            }
            i += 1;
        }
        Ok(opts)
    }
}

impl Server {
    // port of valkey-9.1.2 db.c:propagateFieldsDeletion
    /// Propagates one batched `HDEL key fields...` per 1024 fields (AOF and
    /// replicas alike), like `propagateFieldsDeletion`.
    pub(super) fn propagate_fields_deletion(&mut self, key: &[u8], fields: &[Vec<u8>]) {
        for chunk in fields.chunks(EXPIRE_BULK_LIMIT) {
            let mut argv = Vec::with_capacity(chunk.len() + 2);
            argv.push(HDEL_CMD.to_vec());
            argv.push(key.to_vec());
            argv.extend(chunk.iter().cloned());
            self.propagate_uncounted(|| argv);
        }
    }

    /// Deletes the hash when a field-expiry command emptied it (like the
    /// `dbDelete` + `del` tail of every expiry command).
    fn hash_delete_if_empty(&mut self, db: u32, key: &[u8], emptied: bool) {
        if emptied {
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            self.db_delete(db, key, allow_async);
            self.notify_keyspace_event(notify::DEL, key, db);
        }
    }

    // port of valkey-9.1.2 t_hash.c:hexpireGenericCommand
    fn hash_expire_generic(
        &mut self,
        db: u32,
        a: &[Vec<u8>],
        relative: bool,
        seconds: bool,
        cmd: &str,
    ) -> Vec<u8> {
        // port of valkey-9.1.2 t_hash.c:hexpireGenericCommand (FIELDS scan):
        // the options live between argv[3] and FIELDS.
        let mut fields_index = None;
        for (i, arg) in a.iter().enumerate().skip(3) {
            if i >= a.len() - 1 {
                break;
            }
            if eq(arg, b"fields") {
                fields_index = Some(i);
                break;
            }
        }
        let Some(fi) = fields_index else {
            return numfields_error();
        };
        let flag = match parse_hexpire_flags(&a[3..fi]) {
            Ok(flag) => flag,
            Err(reply) => return reply,
        };
        let num_fields = match long(&a[fi + 1]) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        if num_fields <= 0 || num_fields as usize != a.len() - (fi + 2) {
            return numfields_error();
        }
        // port of valkey-9.1.2 expire.c:convertExpireArgumentToUnixTime
        let basetime = if relative { self.now_ms } else { 0 };
        let when = match convert_expire_arg(&a[2], basetime, seconds, cmd) {
            Ok(when) => when,
            Err(reply) => return reply,
        };
        let flag = flag.unwrap_or(ExpireFlag::Always);
        // A missing key replies -2 per field, like C's NULL-object loop.
        let outcome = self.hash_write(db, &a[1], false, |w| {
            let mut results = Vec::with_capacity(num_fields as usize);
            let mut updated = 0u64;
            let mut expired_names: Vec<Vec<u8>> = Vec::new();
            for f in &a[fi + 2..] {
                let (code, is_updated, expired_name) = match w.set_expire(f, when, flag) {
                    SetExpireResult::Successful => (1, true, None),
                    SetExpireResult::FailedCondition => (0, false, None),
                    SetExpireResult::NotExist => (-2, false, None),
                    SetExpireResult::ExpiredAsap => (2, false, Some(f.clone())),
                    SetExpireResult::NoExpiry => (0, false, None),
                };
                results.push(code);
                updated += u64::from(is_updated);
                if let Some(name) = expired_name {
                    expired_names.push(name);
                }
            }
            let emptied = w.is_empty();
            (results, updated, expired_names, emptied, w.has_volatile())
        });
        let (results, updated, expired_names, emptied, has_volatile) = match outcome {
            Err(()) => return wrong(),
            Ok(None) => {
                let mut out = Vec::new();
                array_header(&mut out, num_fields as usize);
                for _ in 0..num_fields {
                    int_elem(&mut out, -2);
                }
                return out;
            }
            Ok(Some(tuple)) => tuple,
        };
        let expired = expired_names.len() as u64;
        // port of valkey-9.1.2 t_hash.c:hexpireGenericCommand (tail): the
        // volatile tracking follows; exactly one of `hexpired` (with an HDEL
        // propagation) or `hexpire` (with an HPEXPIREAT propagation) fires,
        // like C; then dirty moves and the key is signalled.
        self.store
            .db(db)
            .unwrap()
            .update_volatile_tracking(&a[1], has_volatile && !emptied);
        if expired > 0 {
            // port of valkey-9.1.2 t_hash.c:hexpireGenericCommand (expired):
            // the command propagates as HDEL, with one `hexpired` event.
            // Each ASAP field counts `stat_expiredfields` (t_hash.c:1952).
            self.expired_fields += expired;
            self.propagate_fields_deletion(&a[1], &expired_names);
            self.notify_keyspace_event(HEXPIRED_HASH, &a[1], db);
        } else if updated > 0 {
            // port of valkey-9.1.2 t_hash.c:hexpireGenericCommand (updated):
            // propagate as HPEXPIREAT with the absolute timestamp, unless the
            // command already is HPEXPIREAT with milliseconds.
            let keep_arg = !relative && !seconds;
            let mut argv = Vec::with_capacity(a.len());
            argv.push(HPEXPIREAT_CMD.to_vec());
            argv.push(a[1].clone());
            if keep_arg {
                argv.push(a[2].clone());
            } else {
                argv.push(when.to_string().into_bytes());
            }
            argv.extend(a[3..].iter().cloned());
            self.propagate_uncounted(|| argv);
            self.notify_keyspace_event(HEXPIRE_EVENT, &a[1], db);
        }
        // port of valkey-9.1.2 t_hash.c:hexpireGenericCommand: dirty moves
        // and the key is signalled only when something changed.
        if expired > 0 || updated > 0 {
            self.rdb_changes_since_last_save += expired + updated;
            self.signal_modified_key(db, &a[1]);
        }
        self.hash_delete_if_empty(db, &a[1], expired > 0 && emptied);
        let mut out = Vec::new();
        array_header(&mut out, results.len());
        for code in results {
            int_elem(&mut out, code);
        }
        out
    }

    // port of valkey-9.1.2 t_hash.c:hexpireCommand
    pub(super) fn hash_hexpire(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_expire_generic(db, a, true, true, "hexpire")
    }

    // port of valkey-9.1.2 t_hash.c:hpexpireCommand
    pub(super) fn hash_hpexpire(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_expire_generic(db, a, true, false, "hpexpire")
    }

    // port of valkey-9.1.2 t_hash.c:hexpireatCommand
    pub(super) fn hash_hexpireat(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_expire_generic(db, a, false, true, "hexpireat")
    }

    // port of valkey-9.1.2 t_hash.c:hpexpireatCommand
    pub(super) fn hash_hpexpireat(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_expire_generic(db, a, false, false, "hpexpireat")
    }

    // port of valkey-9.1.2 t_hash.c:hpersistCommand
    pub(super) fn hash_hpersist(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 5 || !eq(&a[2], b"fields") {
            return syntax();
        }
        let num_fields = match long(&a[3]) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        if num_fields <= 0 || num_fields as usize != a.len() - 4 {
            return numfields_error();
        }
        let outcome = self.hash_write(db, &a[1], false, |w| {
            let mut results = Vec::with_capacity(num_fields as usize);
            let mut changes = 0u64;
            for f in &a[4..] {
                let code = match w.persist(f) {
                    PersistResult::Successful => {
                        changes += 1;
                        1
                    }
                    PersistResult::NoExpiry => -1,
                    PersistResult::NotExist => -2,
                };
                results.push(code);
            }
            let emptied = w.is_empty();
            (results, changes, emptied, w.has_volatile())
        });
        let (results, changes, emptied, has_volatile) = match outcome {
            Err(()) => return wrong(),
            Ok(None) => {
                let mut out = Vec::new();
                array_header(&mut out, num_fields as usize);
                for _ in 0..num_fields {
                    int_elem(&mut out, -2);
                }
                return out;
            }
            Ok(Some(tuple)) => tuple,
        };
        self.hash_write_tail(db, &a[1], has_volatile && !emptied, 0);
        if changes > 0 {
            // port of valkey-9.1.2 t_hash.c:hpersistCommand: the command
            // propagates as-is, with one `hpersist` event before the signal.
            self.notify_keyspace_event(HPERSIST_EVENT, &a[1], db);
            self.signal_modified_key(db, &a[1]);
            self.rdb_changes_since_last_save += changes;
            self.propagate_uncounted(|| a.to_vec());
        }
        let mut out = Vec::new();
        array_header(&mut out, results.len());
        for code in results {
            int_elem(&mut out, code);
        }
        out
    }

    // port of valkey-9.1.2 t_hash.c:httlGenericCommand
    fn hash_httl_generic(
        &mut self,
        db: u32,
        a: &[Vec<u8>],
        relative: bool,
        millis: bool,
    ) -> Vec<u8> {
        if a.len() < 5 || !eq(&a[2], b"fields") {
            return syntax();
        }
        let num_fields = match long(&a[3]) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        // port of valkey-9.1.2 t_hash.c:httlGenericCommand: the count mismatch
        // is a syntax error here (unlike the numfields error elsewhere).
        if num_fields <= 0 || num_fields as usize != a.len() - 4 {
            return syntax();
        }
        let basetime = if relative { self.now_ms } else { 0 };
        let reply = self.hash_read(db, &a[1], true, true, |h| {
            let mut out = Vec::new();
            array_header(&mut out, num_fields as usize);
            for f in &a[4..] {
                let code = match h.field_expiry(f) {
                    None => -2,
                    Some(exp) if exp == keyspace::hash::EXPIRY_NONE => -1,
                    Some(exp) => {
                        // port of valkey-9.1.2 t_hash.c:httlGenericCommand:
                        // relative TTLs clamp at 0; absolute `*EXPIRETIME`
                        // variants return the timestamp (seconds for
                        // HEXPIRETIME, milliseconds for HPEXPIRETIME), with
                        // the same (t + 500) / 1000 rounding as C.
                        if relative {
                            let mut ttl = exp - basetime;
                            if ttl < 0 {
                                ttl = 0;
                            }
                            if millis { ttl } else { (ttl + 500) / 1000 }
                        } else if millis {
                            exp
                        } else {
                            (exp + 500) / 1000
                        }
                    }
                };
                int_elem(&mut out, code);
            }
            out
        });
        match reply {
            Err(()) => wrong(),
            Ok(None) => {
                let mut out = Vec::new();
                array_header(&mut out, num_fields as usize);
                for _ in 0..num_fields {
                    int_elem(&mut out, -2);
                }
                out
            }
            Ok(Some(out)) => out,
        }
    }

    // port of valkey-9.1.2 t_hash.c:httlCommand
    pub(super) fn hash_httl(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_httl_generic(db, a, true, false)
    }

    // port of valkey-9.1.2 t_hash.c:hpttlCommand
    pub(super) fn hash_hpttl(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_httl_generic(db, a, true, true)
    }

    // port of valkey-9.1.2 t_hash.c:hexpiretimeCommand
    pub(super) fn hash_hexpiretime(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_httl_generic(db, a, false, false)
    }

    // port of valkey-9.1.2 t_hash.c:hpexpiretimeCommand
    pub(super) fn hash_hpexpiretime(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.hash_httl_generic(db, a, false, true)
    }

    // port of valkey-9.1.2 t_hash.c:hsetexCommand
    pub(super) fn hash_setex(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        // The FIELDS scan starts at argv[0] in C (replicated, quirks and all):
        // the first "fields" at or before the last argument wins.
        let mut fi = None;
        for (i, arg) in a.iter().enumerate() {
            if i >= a.len() - 1 {
                break;
            }
            if eq(arg, b"fields") {
                fi = Some(i);
                break;
            }
        }
        let Some(fi) = fi else {
            return numfields_error();
        };
        if fi < 2 {
            return numfields_error();
        }
        let opts = match SetExOpts::parse(&a[2..fi], false) {
            Ok(opts) => opts,
            Err(reply) => return reply,
        };
        let num_fields = match long(&a[fi + 1]) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        if num_fields <= 0
            || num_fields > i64::MAX / 2
            || num_fields * 2 != (a.len() - (fi + 2)) as i64
        {
            return numfields_error();
        }
        let now = self.now_ms;
        let loading = self.loading;
        // The expiry the new fields carry (KEEPTTL keeps the old one instead).
        let mut when = keyspace::hash::EXPIRY_NONE;
        let mut set_expired = false;
        if !opts.keepttl
            && let Some((raw, is_ms, is_abs)) = &opts.expire
        {
            let basetime = if *is_abs { 0 } else { now };
            match convert_expire_arg(raw, basetime, !is_ms, "hsetex") {
                Ok(w) => {
                    // port of valkey-9.1.2 t_hash.c:checkAlreadyExpired
                    // (`when <= now && !loading`): while loading a past
                    // deadline is kept (hidden), never executed as a delete.
                    if w <= now && !loading {
                        set_expired = true;
                    } else {
                        when = w;
                    }
                }
                Err(reply) => return reply,
            }
        }
        // port of valkey-9.1.2 t_hash.c:hsetexCommand (lookupKeyWrite): a key
        // whose TTL has passed is expired first (deleted, propagated and
        // notified, like any write lookup), so the wrong-type check and the
        // NX/XX/FNX/FXX gates see the post-expiry state.
        self.expire_if_needed(db, &a[1]);
        // port of valkey-9.1.2 t_hash.c:hsetexCommand (wrong type first, then
        // the NX/XX key gates, before any creation).
        if matches!(
            self.store.db(db).unwrap().key_type(&a[1]),
            Some(t) if t != keyspace::ObjType::Hash
        ) {
            return wrong();
        }
        let exists = self.store.db(db).unwrap().key_type(&a[1]).is_some();
        if (opts.nx && exists) || (opts.xx && !exists) {
            return integer(0);
        }
        // The FNX/FXX field gates (expired fields count as missing, like
        // `hashTypeExists`).
        if opts.fnx || opts.fxx {
            let fail = self.hash_read(db, &a[1], false, false, |h| {
                let mut fail = false;
                for pair in a[fi + 2..].chunks(2) {
                    let present = h.exists(&pair[0]);
                    if (opts.fnx && present) || (opts.fxx && !present) {
                        fail = true;
                        break;
                    }
                }
                fail
            });
            match fail {
                Err(()) => return wrong(),
                Ok(Some(true)) => return integer(0),
                Ok(_) => {}
            }
            if !exists && opts.fxx {
                return integer(0);
            }
        }
        let outcome = self.hash_write(db, &a[1], true, |w| {
            let mut changes = 0u64;
            let mut expired: u64 = 0;
            let mut deleted_names: Vec<Vec<u8>> = Vec::new();
            let mut keepttl_names: Vec<Vec<u8>> = Vec::new();
            if set_expired {
                // port of valkey-9.1.2 t_hash.c:hsetexCommand (set_expired):
                // every field is deleted at once under IgnoreTTL (even a
                // lazy-expired one); each counts `stat_expiredfields`, like
                // active expiry.
                for pair in a[fi + 2..].chunks(2) {
                    expired += 1;
                    if w.delete_ignoring_ttl(&pair[0]) {
                        changes += 1;
                        deleted_names.push(pair[0].clone());
                    }
                }
            } else {
                for pair in a[fi + 2..].chunks(2) {
                    let out = w.set(&pair[0], &pair[1], when, opts.keepttl);
                    changes += 1;
                    if out.expired_overwritten {
                        expired += 1;
                        if opts.keepttl {
                            keepttl_names.push(pair[0].clone());
                        }
                    }
                }
            }
            let emptied = w.is_empty();
            (
                changes,
                expired,
                deleted_names,
                keepttl_names,
                emptied,
                w.has_volatile(),
            )
        });
        let (changes, expired, deleted_names, keepttl_names, emptied, has_volatile) = match outcome
        {
            Err(()) => return wrong(),
            // Unreachable: `create` is true.
            Ok(None) => return wrong(),
            Ok(Some(tuple)) => tuple,
        };
        // port of valkey-9.1.2 t_hash.c:hsetexCommand: the DB volatile index
        // follows; an overwritten expired field counts `stat_expiredfields`
        // and emits one `hexpired` (NOTIFY_HASH), before any propagation.
        // The past-expiry path reports its own `hexpired` at the end instead.
        self.store
            .db(db)
            .unwrap()
            .update_volatile_tracking(&a[1], has_volatile && !emptied);
        self.expired_fields += expired;
        if !set_expired && expired > 0 {
            self.notify_keyspace_event(HEXPIRED_HASH, &a[1], db);
        }
        if changes > 0 {
            // port of valkey-9.1.2 t_hash.c:hsetexCommand (keepttl HDEL path):
            // replicas cannot tell an overwritten-expired field from a live
            // one, so its deletion propagates explicitly.
            if !keepttl_names.is_empty() {
                self.propagate_fields_deletion(&a[1], &keepttl_names);
            }
            let rewrite =
                set_expired || opts.nx || opts.xx || opts.fnx || opts.fxx || opts.expire.is_some();
            if set_expired {
                // port of valkey-9.1.2 t_hash.c:hsetexCommand: propagate HDEL.
                let mut argv = Vec::with_capacity(deleted_names.len() + 2);
                argv.push(HDEL_CMD.to_vec());
                argv.push(a[1].clone());
                argv.extend(deleted_names.iter().cloned());
                self.signal_modified_key(db, &a[1]);
                self.rdb_changes_since_last_save += changes;
                self.propagate_uncounted(|| argv);
            } else if rewrite {
                // The rewritten HSETEX: no NX/XX/FNX/FXX, and EX/PX/EXAT
                // become an absolute PXAT.
                let mut argv: Vec<Vec<u8>> = Vec::with_capacity(a.len());
                argv.push(a[0].clone());
                argv.push(a[1].clone());
                let mut i = 2;
                while i < fi {
                    if eq(&a[i], b"nx")
                        || eq(&a[i], b"xx")
                        || eq(&a[i], b"fnx")
                        || eq(&a[i], b"fxx")
                    {
                        i += 1;
                        continue;
                    }
                    if opts.expire.is_some()
                        && (eq(&a[i], b"ex") || eq(&a[i], b"px") || eq(&a[i], b"exat"))
                        && a.get(i + 1).is_some_and(|next| {
                            opts.expire.as_ref().is_some_and(|(raw, _, _)| raw == next)
                        })
                    {
                        argv.push(b"PXAT".to_vec());
                        argv.push(when.to_string().into_bytes());
                        i += 2;
                        continue;
                    }
                    argv.push(a[i].clone());
                    i += 1;
                }
                argv.extend(a[fi..].iter().cloned());
                self.signal_modified_key(db, &a[1]);
                self.rdb_changes_since_last_save += changes;
                self.propagate_uncounted(|| argv);
            } else {
                // port of valkey-9.1.2 t_hash.c:hsetexCommand (as-is
                // propagation): the `hset` event fires once below with the
                // other notifications.
                self.signal_modified_key(db, &a[1]);
                self.rdb_changes_since_last_save += changes;
                self.propagate_uncounted(|| a.to_vec());
            }
        }
        // port of valkey-9.1.2 t_hash.c:hsetexCommand (notifications): hset
        // always fires; hexpire when an expire option was given; one
        // `hexpired` for past expiries (the overwritten-expired one fired
        // above, before the propagation).
        self.notify_keyspace_event(HSET, &a[1], db);
        if opts.expire.is_some() {
            self.notify_keyspace_event(HEXPIRE_EVENT, &a[1], db);
        }
        if set_expired {
            self.notify_keyspace_event(HEXPIRED_HASH, &a[1], db);
        }
        self.hash_delete_if_empty(db, &a[1], emptied);
        integer(1)
    }

    // port of valkey-9.1.2 t_hash.c:hgetexCommand
    pub(super) fn hash_getex(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let mut fi = None;
        for (i, arg) in a.iter().enumerate() {
            if i >= a.len() - 1 {
                break;
            }
            if eq(arg, b"fields") {
                fi = Some(i);
                break;
            }
        }
        let Some(fi) = fi else {
            return numfields_error();
        };
        if fi < 2 {
            return numfields_error();
        }
        let opts = match SetExOpts::parse(&a[2..fi], true) {
            Ok(opts) => opts,
            Err(reply) => return reply,
        };
        let num_fields = match long(&a[fi + 1]) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        if num_fields <= 0 || num_fields as usize != a.len() - (fi + 2) {
            return numfields_error();
        }
        let now = self.now_ms;
        let loading = self.loading;
        let mut when = keyspace::hash::EXPIRY_NONE;
        let mut set_expiry = false;
        let mut set_expired = false;
        if opts.persist {
            // persist mode; `when` unused.
        } else if let Some((raw, is_ms, is_abs)) = &opts.expire {
            let basetime = if *is_abs { 0 } else { now };
            match convert_expire_arg(raw, basetime, !is_ms, "hgetex") {
                Ok(w) => {
                    // port of valkey-9.1.2 t_hash.c:checkAlreadyExpired:
                    // while loading a past deadline is applied (hidden),
                    // never executed as a delete.
                    if w <= now && !loading {
                        set_expired = true;
                        when = 0;
                    } else {
                        set_expiry = true;
                        when = w;
                    }
                }
                Err(reply) => return reply,
            }
        }
        // A bare HGETEX is a pure read (no snapshot write path, no dirty).
        if !opts.persist && !set_expiry && !set_expired {
            return match self.hash_read(db, &a[1], true, true, |h| {
                let mut out = Vec::new();
                array_header(&mut out, num_fields as usize);
                for f in &a[fi + 2..] {
                    match h.get(f) {
                        Some(v) => value_into(&mut out, v),
                        None => out.extend_from_slice(b"$-1\r\n"),
                    }
                }
                out
            }) {
                Err(()) => wrong(),
                Ok(None) => {
                    let mut out = Vec::new();
                    array_header(&mut out, num_fields as usize);
                    for _ in 0..num_fields {
                        out.extend_from_slice(b"$-1\r\n");
                    }
                    out
                }
                Ok(Some(out)) => out,
            };
        }
        let mode = if set_expired {
            0
        } else if set_expiry {
            1
        } else {
            2
        };
        let outcome = self.hash_write(db, &a[1], false, |w| {
            let mut out = Vec::new();
            array_header(&mut out, num_fields as usize);
            let mut changed_names: Vec<Vec<u8>> = Vec::new();
            let mut expired = 0u64;
            for f in &a[fi + 2..] {
                match w.as_ref().get(f) {
                    Some(v) => value_into(&mut out, v),
                    None => out.extend_from_slice(b"$-1\r\n"),
                }
                let changed = if mode == 0 {
                    let d = w.delete(f);
                    expired += u64::from(d.deleted);
                    d.deleted
                } else if mode == 1 {
                    matches!(
                        w.set_expire(f, when, ExpireFlag::Always),
                        SetExpireResult::Successful
                    )
                } else {
                    matches!(w.persist(f), PersistResult::Successful)
                };
                if changed {
                    changed_names.push(f.clone());
                }
            }
            let emptied = w.is_empty();
            (out, changed_names, expired, emptied, w.has_volatile())
        });
        let (out, changed_names, expired, emptied, has_volatile) = match outcome {
            Err(()) => return wrong(),
            Ok(None) => {
                let mut out = Vec::new();
                array_header(&mut out, num_fields as usize);
                for _ in 0..num_fields {
                    out.extend_from_slice(b"$-1\r\n");
                }
                return out;
            }
            Ok(Some(tuple)) => tuple,
        };
        // HGETEX with expiry options never propagates as-is: HDEL,
        // HPEXPIREAT or HPERSIST with only the changed fields.
        // port of valkey-9.1.2 t_hash.c:hgetexCommand: the volatile tracking
        // follows; the rewrite propagates first, then exactly one of
        // `hexpired` / `hexpire` / `hpersist` fires, like C.
        self.store
            .db(db)
            .unwrap()
            .update_volatile_tracking(&a[1], has_volatile && !emptied);
        if !changed_names.is_empty() {
            let changes = changed_names.len() as u64;
            if mode == 0 {
                // C counts `stat_expiredfields` per deleted field here.
                self.expired_fields += expired;
                self.propagate_fields_deletion(&a[1], &changed_names);
                self.notify_keyspace_event(HEXPIRED_HASH, &a[1], db);
            } else if mode == 1 {
                let argv = vec![
                    HPEXPIREAT_CMD.to_vec(),
                    a[1].clone(),
                    when.to_string().into_bytes(),
                    b"FIELDS".to_vec(),
                    changes.to_string().into_bytes(),
                ];
                let mut argv = argv;
                argv.extend(changed_names.iter().cloned());
                self.propagate_uncounted(|| argv);
                self.notify_keyspace_event(HEXPIRE_EVENT, &a[1], db);
            } else {
                let argv = vec![
                    HPERSIST_CMD.to_vec(),
                    a[1].clone(),
                    b"FIELDS".to_vec(),
                    changes.to_string().into_bytes(),
                ];
                let mut argv = argv;
                argv.extend(changed_names.iter().cloned());
                self.propagate_uncounted(|| argv);
                self.notify_keyspace_event(HPERSIST_EVENT, &a[1], db);
            }
            self.rdb_changes_since_last_save += changes;
            self.signal_modified_key(db, &a[1]);
        }
        self.hash_delete_if_empty(db, &a[1], !changed_names.is_empty() && emptied);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::tests::{client, run};

    fn exec(server: &mut Server, c: &mut Client, line: &str) -> String {
        let parts: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
        String::from_utf8_lossy(&run(server, c, &parts)).into_owned()
    }

    // port of valkey-9.1.2 tests/unit/type/hashexpire.tcl (HEXPIRE/HTTPL basics)
    #[test]
    fn hexpire_hpersist_httl_roundtrip() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f1 v1 f2 v2"), ":2\r\n");
        // Missing key: -2 per field.
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE no 10 FIELDS 1 f"),
            "*1\r\n:-2\r\n"
        );
        // Set: 1 per field; missing field: -2.
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 10 FIELDS 2 f1 no"),
            "*2\r\n:1\r\n:-2\r\n"
        );
        // TTL in seconds, rounded like C ((ms + 500) / 1000).
        assert_eq!(
            exec(&mut s, &mut c, "HTTL h FIELDS 2 f1 f2"),
            "*2\r\n:10\r\n:-1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HPTTL h FIELDS 1 f1"),
            "*1\r\n:10000\r\n"
        );
        // The field still reads before its deadline.
        assert_eq!(exec(&mut s, &mut c, "HGET h f1"), "$2\r\nv1\r\n");
        // Past the deadline the field hides (E1: no reclaim, HLEN still 2).
        s.now_ms = 1_020_000;
        assert_eq!(exec(&mut s, &mut c, "HGET h f1"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h f1"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HLEN h"), ":2\r\n");
        // Expired-but-unreclaimed reads as missing everywhere, TTL included
        // (the probe hides it, like C's `hashtableFind` + validateEntry).
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 f1"), "*1\r\n:-2\r\n");
        // HPERSIST on an expired field: -2, never resurrected (C's
        // `hashtableFindRef` validates).
        assert_eq!(
            exec(&mut s, &mut c, "HPERSIST h FIELDS 1 f1"),
            "*1\r\n:-2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HGET h f1"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 f1"), "*1\r\n:-2\r\n");
        // HPERSIST on the expired field: -2; with no expiry: -1;
        // missing field: -2.
        assert_eq!(
            exec(&mut s, &mut c, "HPERSIST h FIELDS 3 f1 f2 no"),
            "*3\r\n:-2\r\n:-1\r\n:-2\r\n"
        );
    }

    // port of valkey-9.1.2 t_hash.c:hashTypeSetExpire (NX/XX/GT/LT + ASAP)
    #[test]
    fn hexpire_flags_and_asap() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f v"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 10 NX FIELDS 1 f"),
            "*1\r\n:1\r\n"
        );
        // NX fails now that an expiry exists.
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 20 NX FIELDS 1 f"),
            "*1\r\n:0\r\n"
        );
        // XX/GT/LT against the 10s expiry (deadline 1010000).
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 20 XX FIELDS 1 f"),
            "*1\r\n:1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 5 GT FIELDS 1 f"),
            "*1\r\n:0\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 5 LT FIELDS 1 f"),
            "*1\r\n:1\r\n"
        );
        // GT on a field with no expiry fails.
        assert_eq!(exec(&mut s, &mut c, "HSET h g v"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 5 GT FIELDS 1 g"),
            "*1\r\n:0\r\n"
        );
        // A past expiry deletes at once (2) and propagates HDEL.
        s.propagated.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 0 FIELDS 1 f"),
            "*1\r\n:2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h f"), ":0\r\n");
        assert!(
            s.propagated
                .iter()
                .any(|cmd| cmd == &vec![b"HDEL".to_vec(), b"h".to_vec(), b"f".to_vec()])
        );
        // Incompatible flags are rejected like C.
        assert!(exec(&mut s, &mut c, "HEXPIRE h 5 NX XX FIELDS 1 g").starts_with("-ERR NX and XX"));
    }

    // NEW-1: HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT with a past time (ASAP)
    // counts `stat_expiredfields` per field (t_hash.c:1952).
    #[test]
    fn hexpire_asap_counts_expired_fields() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1"), ":1\r\n");
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 0 FIELDS 1 a"),
            "*1\r\n:2\r\n"
        );
        assert_eq!(s.expired_fields, before + 1);
        let info = String::from_utf8_lossy(&s.info(false, &[b"INFO".to_vec()])).into_owned();
        assert!(info.contains("\r\nexpired_fields:1\r\n"), "{info}");
        // N ASAP fields count N.
        assert_eq!(exec(&mut s, &mut c, "HSET m a 1 b 2 c 3"), ":3\r\n");
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE m 0 FIELDS 3 a b c"),
            "*3\r\n:2\r\n:2\r\n:2\r\n"
        );
        assert_eq!(s.expired_fields, before + 3);
        // The other three spellings count too.
        assert_eq!(exec(&mut s, &mut c, "HSET v a 1 b 1 c 1 d 1"), ":4\r\n");
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HPEXPIRE v 0 FIELDS 1 a"),
            "*1\r\n:2\r\n"
        );
        assert_eq!(s.expired_fields, before + 1);
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIREAT v 1 FIELDS 1 b"),
            "*1\r\n:2\r\n"
        );
        assert_eq!(s.expired_fields, before + 1);
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HPEXPIREAT v 1 FIELDS 1 c"),
            "*1\r\n:2\r\n"
        );
        assert_eq!(s.expired_fields, before + 1);
        // A future expiry counts nothing.
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE v 100 FIELDS 1 d"),
            "*1\r\n:1\r\n"
        );
        assert_eq!(s.expired_fields, before);
    }

    // NEW-1: the HSETEX past-expiry path counts `stat_expiredfields` per
    // field, like the HEXPIRE ASAP path above.
    #[test]
    fn hsetex_past_expiry_counts_expired_fields() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1 b 2"), ":2\r\n");
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 0 FIELDS 2 a b v w"),
            ":1\r\n"
        );
        assert_eq!(s.expired_fields, before + 2);
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h a"), ":0\r\n");
    }

    // NEW-1: HGETEX with a past expiry counts `stat_expiredfields` per
    // deleted field.
    #[test]
    fn hgetex_past_expiry_counts_expired_fields() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1 b 2"), ":2\r\n");
        let before = s.expired_fields;
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h EX 0 FIELDS 2 a b"),
            "*2\r\n$1\r\n1\r\n$1\r\n2\r\n"
        );
        assert_eq!(s.expired_fields, before + 2);
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h a"), ":0\r\n");
    }

    // port of valkey-9.1.2 expire.c:activeExpireCycleJob (FIELDS) +
    // db.c:dbReclaimExpiredFields
    #[test]
    fn active_field_expiry_reclaims_and_propagates() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f1 v1 f2 v2 f3 v3"), ":3\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 10 FIELDS 2 f1 f2"),
            "*2\r\n:1\r\n:1\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HSET gone a 1 b 2"), ":2\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE gone 5 FIELDS 2 a b"),
            "*2\r\n:1\r\n:1\r\n"
        );
        // Past both deadlines: the slow cycle reclaims everything due.
        s.now_ms = 2_000_000;
        s.propagated.clear();
        s.expire_cycle(true);
        assert_eq!(exec(&mut s, &mut c, "HGET h f1"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HLEN h"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "EXISTS gone"), ":0\r\n");
        assert_eq!(s.expired_fields, 4);
        // One batched HDEL per key, in oldest-first order.
        assert!(s.propagated.iter().any(|cmd| cmd
            == &vec![
                b"HDEL".to_vec(),
                b"h".to_vec(),
                b"f1".to_vec(),
                b"f2".to_vec()
            ]));
        assert!(s.propagated.iter().any(|cmd| cmd
            == &vec![
                b"HDEL".to_vec(),
                b"gone".to_vec(),
                b"a".to_vec(),
                b"b".to_vec()
            ]));
        // The emptied key propagates its deletion after the HDEL.
        let hdel = s
            .propagated
            .iter()
            .position(|cmd| cmd.first().is_some_and(|c| c == b"HDEL") && cmd[1] == b"gone")
            .expect("HDEL gone");
        // port of valkey-9.1.2 db.c:propagateDeletion: UNLINK when
        // `lazyfree-lazy-expire` is yes (the default here, like the
        // `lazy_and_active_expiry_propagate_unlink` test).
        assert!(
            s.propagated[hdel + 1] == vec![b"UNLINK".to_vec(), b"gone".to_vec()],
            "del follows the HDEL, like db.c:2085-2088: {:?}",
            s.propagated
        );
        // INFO reports the reclaimed fields and the volatile index is clean.
        let info = String::from_utf8_lossy(&s.info(false, &[b"INFO".to_vec()])).into_owned();
        assert!(info.contains("\r\nexpired_fields:4\r\n"), "{info}");
        assert_eq!(s.store.db(0).unwrap().volatile_count(), 0);
    }

    // port of valkey-9.1.2 rdb.c:rdbSaveObject/rdbLoadObject (HASH_2 round
    // trip through DUMP/RESTORE; RESTORE passes now=0 like cluster.c, so no
    // expired field is skipped)
    #[test]
    fn hash2_dump_restore_roundtrip() {
        use crate::notify::tests::run;
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f1 v1 f2 v2"), ":2\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100000000000 FIELDS 1 f1"),
            "*1\r\n:1\r\n"
        );
        // DUMP saves HASH_2 (type 22) now that the hash tracks expiry.
        let parts: Vec<&[u8]> = [b"DUMP".as_slice(), b"h".as_slice()].to_vec();
        let payload = run(&mut s, &mut c, &parts);
        assert!(!payload.is_empty(), "DUMP replies with a payload");
        // The reply is a bulk string: `$len\r\n<body>\r\n`.
        fn bulk_body(reply: &[u8]) -> &[u8] {
            assert_eq!(reply[0], b'$', "DUMP replies with a bulk string");
            let end = reply
                .windows(2)
                .position(|w| w == b"\r\n")
                .expect("bulk header");
            let len: usize = std::str::from_utf8(&reply[1..end])
                .expect("bulk length")
                .parse()
                .expect("bulk length");
            &reply[end + 2..end + 2 + len]
        }
        let body = bulk_body(&payload);
        assert_eq!(body[0], 22, "a volatile hash dumps as HASH_2");
        // RESTORE into a new key keeps values and expiries.
        let mut argv = vec![
            b"RESTORE".to_vec(),
            b"h2".to_vec(),
            b"0".to_vec(),
            body.to_vec(),
        ];
        let refs: Vec<&[u8]> = argv.iter().map(Vec::as_slice).collect();
        assert_eq!(run(&mut s, &mut c, &refs), b"+OK\r\n".to_vec());
        assert_eq!(
            exec(&mut s, &mut c, "HGETALL h2"),
            "*4\r\n$2\r\nf1\r\n$2\r\nv1\r\n$2\r\nf2\r\n$2\r\nv2\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HTTL h2 FIELDS 1 f1"),
            "*1\r\n:100000000000\r\n"
        );
        // Hand-built HASH_2 payloads exercise the load-time skip against
        // the wall clock (the server clock is fake in tests): f1 expired
        // long ago, f2 live forever.
        fn hash2_payload(pairs: &[(&[u8], &[u8], i64)]) -> Vec<u8> {
            use keyspace::snapshot_stream::{crc64, rdb_length, rdb_raw_string};
            let mut body = vec![22u8];
            rdb_length(&mut body, pairs.len());
            for (f, v, exp) in pairs {
                rdb_raw_string(&mut body, f);
                rdb_raw_string(&mut body, v);
                body.extend_from_slice(&exp.to_le_bytes());
            }
            body.extend_from_slice(&80u16.to_le_bytes());
            let crc = crc64(0, &body);
            body.extend_from_slice(&crc.to_le_bytes());
            body
        }
        // RESTORE passes now=0 (cluster.c:272), so no field is skipped:
        // f1 (expiry 1000, long past) loads hidden with its past expiry.
        let body = hash2_payload(&[(b"f1", b"v1", 1000), (b"f2", b"v2", i64::MAX)]);
        argv = vec![b"RESTORE".to_vec(), b"h3".to_vec(), b"0".to_vec(), body];
        let refs: Vec<&[u8]> = argv.iter().map(Vec::as_slice).collect();
        assert_eq!(run(&mut s, &mut c, &refs), b"+OK\r\n".to_vec());
        assert_eq!(exec(&mut s, &mut c, "HGET h3 f1"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h3 f1"), ":0\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HGETALL h3"),
            "*2\r\n$2\r\nf2\r\n$2\r\nv2\r\n"
        );
        // Hidden but present: HTTL -2, HLEN still counts it (as Valkey does;
        // see the restore parity test against the real binary).
        assert_eq!(exec(&mut s, &mut c, "HTTL h3 FIELDS 1 f1"), "*1\r\n:-2\r\n");
        assert_eq!(exec(&mut s, &mut c, "HLEN h3"), ":2\r\n");
        // An all-expired payload restores OK with every field hidden.
        let body = hash2_payload(&[(b"a", b"1", 1000)]);
        argv = vec![b"RESTORE".to_vec(), b"h5".to_vec(), b"0".to_vec(), body];
        let refs: Vec<&[u8]> = argv.iter().map(Vec::as_slice).collect();
        assert_eq!(run(&mut s, &mut c, &refs), b"+OK\r\n".to_vec());
        assert_eq!(exec(&mut s, &mut c, "EXISTS h5"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET h5 a"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HLEN h5"), ":1\r\n");
    }

    // MEDIUM #5: the field-expiry notification stream matches Valkey event
    // for event and in order: exactly one `hexpired`/`hexpire`/`hpersist`
    // per command, with `hdel`/`del` where applicable. Port of the
    // notification expectations in hashexpire.tcl (which need PSUBSCRIBE to
    // run against a live server; here the captured keyevent channel stands
    // in).
    #[test]
    fn field_expiry_notifications_fire_once_in_valkey_order() {
        fn keyevents(s: &Server) -> Vec<String> {
            s.published
                .iter()
                .filter(|(channel, _)| channel.starts_with(b"__keyevent@0__:"))
                .map(|(channel, key)| {
                    format!(
                        "{}:{}",
                        String::from_utf8_lossy(&channel[b"__keyevent@0__:".len()..]),
                        String::from_utf8_lossy(key)
                    )
                })
                .collect()
        }
        fn enable(s: &mut Server) {
            s.capture_published = true;
            assert_eq!(
                s.config(&[
                    b"CONFIG".to_vec(),
                    b"SET".to_vec(),
                    b"notify-keyspace-events".to_vec(),
                    b"KEA".to_vec()
                ]),
                b"+OK\r\n"
            );
        }
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        enable(&mut s);
        // HEXPIRE setting a TTL: one `hexpire`.
        assert_eq!(exec(&mut s, &mut c, "HSET h f v"), ":1\r\n");
        s.published.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100 FIELDS 1 f"),
            "*1\r\n:1\r\n"
        );
        assert_eq!(keyevents(&s), vec!["hexpire:h"]);
        // HEXPIRE on a missing field: nothing.
        s.published.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100 FIELDS 1 missing"),
            "*1\r\n:-2\r\n"
        );
        assert_eq!(keyevents(&s), Vec::<String>::new());
        // HEXPIRE in the past: `hexpired`, then `del` for the emptied key.
        s.published.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 0 FIELDS 1 f"),
            "*1\r\n:2\r\n"
        );
        assert_eq!(keyevents(&s), vec!["hexpired:h", "del:h"]);
        // HSETEX in the past: `hset`, `hexpire`, `hexpired`, then `del`.
        s.published.clear();
        assert_eq!(exec(&mut s, &mut c, "HSETEX h EX 0 FIELDS 1 f v"), ":1\r\n");
        assert_eq!(
            keyevents(&s),
            vec!["hset:h", "hexpire:h", "hexpired:h", "del:h"]
        );
        // HSET overwriting a lazy-expired field: one `hexpired`, then `hset`.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 100 FIELDS 1 f v"),
            ":1\r\n"
        );
        s.now_ms += 200;
        s.published.clear();
        assert_eq!(exec(&mut s, &mut c, "HSET h f v2"), ":1\r\n");
        assert_eq!(keyevents(&s), vec!["hexpired:h", "hset:h"]);
        // HSETEX KEEPTTL overwriting a lazy-expired field: still exactly one
        // `hexpired`, then `hset`.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 100 FIELDS 1 f v"),
            ":1\r\n"
        );
        s.now_ms += 200;
        s.published.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h KEEPTTL FIELDS 1 f v2"),
            ":1\r\n"
        );
        assert_eq!(keyevents(&s), vec!["hexpired:h", "hset:h"]);
        // HGETEX in the past: `hexpired`, then `del`.
        assert_eq!(exec(&mut s, &mut c, "HSET gx g v"), ":1\r\n");
        s.published.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX gx EX 0 FIELDS 1 g"),
            "*1\r\n$1\r\nv\r\n"
        );
        assert_eq!(keyevents(&s), vec!["hexpired:gx", "del:gx"]);
        // HGETEX PERSIST: one `hpersist`.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 100000 FIELDS 1 g v"),
            ":1\r\n"
        );
        s.published.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h PERSIST FIELDS 1 g"),
            "*1\r\n$1\r\nv\r\n"
        );
        assert_eq!(keyevents(&s), vec!["hpersist:h"]);
        // HDEL on a live field: `hdel`. HDEL on a lazy-expired field: nothing.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 100 FIELDS 1 e v"),
            ":1\r\n"
        );
        s.now_ms += 200;
        s.published.clear();
        assert_eq!(exec(&mut s, &mut c, "HDEL h e"), ":0\r\n");
        assert_eq!(keyevents(&s), Vec::<String>::new());
        s.published.clear();
        assert_eq!(exec(&mut s, &mut c, "HDEL h g"), ":1\r\n");
        assert_eq!(keyevents(&s), vec!["hdel:h"]);
    }

    // MEDIUM #6: the FIELDS job rotates through the volatile index (port
    // of `db->expiry[FIELDS].cursor`), so keys past the first prefix get
    // expired; and the stale ratio counts keys, never fields.
    #[test]
    fn active_expiry_rotates_past_the_first_prefix() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        // Twenty hashes whose fields expire far in the future: sampled every
        // cycle, never due, never untracked.
        for i in 0..20 {
            let line = format!("HSETEX h{i} PX 1000000 FIELDS 1 f v");
            assert_eq!(exec(&mut s, &mut c, &line), ":1\r\n");
        }
        // One hash tracked after them whose field is already due.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX late PX 1 FIELDS 1 f v"),
            ":1\r\n"
        );
        s.now_ms += 100;
        // A fixed prefix would sample the same twenty keys forever; the
        // cursor reaches `late` on the second cycle.
        for _ in 0..3 {
            s.expire_cycle(true);
        }
        assert_eq!(exec(&mut s, &mut c, "HGET late f"), "$-1\r\n");
        assert_eq!(s.expired_fields, 1);
        // The long-TTL hashes are untouched.
        assert_eq!(exec(&mut s, &mut c, "HGET h0 f"), "$1\r\nv\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET h19 f"), "$1\r\nv\r\n");
    }

    #[test]
    fn active_expiry_stale_ratio_counts_keys_not_fields() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        // One hash with a hundred fields expiring together.
        let mut line = String::from("HSETEX big PX 1000000 FIELDS 100");
        for i in 0..100 {
            line.push_str(&format!(" f{i} v"));
        }
        assert_eq!(exec(&mut s, &mut c, &line), ":1\r\n");
        s.now_ms += 2_000_000;
        s.expire_cycle(true);
        assert!(
            s.expire_stale_ratio <= 1.0,
            "stale ratio counts keys, got {}",
            s.expire_stale_ratio
        );
    }

    // NEW-2: the FIELDS job holds `db->expiry[FIELDS].cursor` when a key
    // reclaimed exactly the per-key budget (expire.c:173,343-344), so the
    // same region is revisited instead of rotating past leftover fields.
    #[test]
    fn active_expiry_holds_cursor_on_full_batch() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        // One hash with a hundred fields expiring together, tracked first.
        let mut line = String::from("HSETEX big PX 1000 FIELDS 100");
        for i in 0..100 {
            line.push_str(&format!(" f{i} v"));
        }
        assert_eq!(exec(&mut s, &mut c, &line), ":1\r\n");
        for i in 0..20 {
            let line = format!("HSETEX h{i} PX 1000000 FIELDS 1 f v");
            assert_eq!(exec(&mut s, &mut c, &line), ":1\r\n");
        }
        s.now_ms += 2_000;
        s.expire_cycle(true);
        // Exactly the per-key budget (80) reclaimed: the cursor holds.
        assert_eq!(exec(&mut s, &mut c, "HLEN big"), ":20\r\n");
        assert_eq!(s.expire_fields_cursors[0], 0);
        s.expire_cycle(true);
        // The remainder drains on revisit, then the cursor advances.
        assert_eq!(exec(&mut s, &mut c, "HLEN big"), ":0\r\n");
        assert_eq!(s.expire_fields_cursors[0], 20);
        assert_eq!(s.expired_fields, 100);
    }

    // MEDIUM #7: HSETEX NX/XX/FNX/FXX respect key-level expiry (C's
    // `lookupKeyWrite` expires the key first): XX fails and NX proceeds on
    // a due key, and a due non-hash key reads as missing, not WRONGTYPE.
    #[test]
    fn hsetex_nx_xx_respect_key_expiry() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f v"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "PEXPIRE h 10"), ":1\r\n");
        s.now_ms += 20;
        // The key is due: XX fails, NX proceeds on a fresh key.
        assert_eq!(exec(&mut s, &mut c, "HSETEX h XX FIELDS 1 g w"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSETEX h NX FIELDS 1 g w"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET h g"), "$1\r\nw\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h f"), ":0\r\n");
        // A due non-hash key is missing, not a wrong type.
        assert_eq!(exec(&mut s, &mut c, "SET s v"), "+OK\r\n");
        assert_eq!(exec(&mut s, &mut c, "PEXPIRE s 10"), ":1\r\n");
        s.now_ms += 20;
        assert_eq!(exec(&mut s, &mut c, "HSETEX s NX FIELDS 1 f v"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HGET s f"), "$1\r\nv\r\n");
    }

    // MEDIUM #10: an expiry equal to now reads as live (C's
    // `timestampIsExpired`: `now > when`), on every read path including
    // HSCAN and HRANDFIELD.
    #[test]
    fn expiry_equal_to_now_reads_as_live() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 100 FIELDS 1 f v"),
            ":1\r\n"
        );
        s.now_ms += 100;
        assert_eq!(exec(&mut s, &mut c, "HGET h f"), "$1\r\nv\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h f"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 f"), "*1\r\n:0\r\n");
        assert!(
            exec(&mut s, &mut c, "HSCAN h 0").contains("$1\r\nf\r\n"),
            "HSCAN hides an expiry equal to now"
        );
        assert_eq!(exec(&mut s, &mut c, "HRANDFIELD h"), "$1\r\nf\r\n");
        // One millisecond later the field is expired everywhere.
        s.now_ms += 1;
        assert_eq!(exec(&mut s, &mut c, "HGET h f"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HRANDFIELD h"), "$-1\r\n");
    }

    // LOW-5: the HDEL→DEL notify order (P1-2b fix1-3 changed the code; this
    // pins `hdel` before `del`).
    #[test]
    fn hdel_emptied_key_notifies_hdel_before_del() {
        use crate::notify::tests::run;
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1 b 2"), ":2\r\n");
        s.capture_published = true;
        assert_eq!(
            s.config(&[
                b"CONFIG".to_vec(),
                b"SET".to_vec(),
                b"notify-keyspace-events".to_vec(),
                b"Khg".to_vec()
            ]),
            b"+OK\r\n"
        );
        s.published.clear();
        assert_eq!(exec(&mut s, &mut c, "HDEL h a b"), ":2\r\n");
        let kinds: Vec<(&[u8], &[u8])> = s
            .published
            .iter()
            .map(|(ch, msg)| (ch.as_slice(), msg.as_slice()))
            .collect();
        // "Khg" enables the keyspace channel only: `hdel` precedes `del`.
        assert_eq!(
            kinds,
            vec![
                (b"__keyspace@0__:h".as_slice(), b"hdel".as_slice()),
                (b"__keyspace@0__:h".as_slice(), b"del".as_slice()),
            ]
        );
        let _ = run;
    }

    // Expired-but-unreclaimed fields are hidden with exact reply lengths
    // (the Tcl `HRANDFIELD - returns null response when all fields are
    // expired` failure): HGETALL/HKEYS/HVALS defer the array length instead
    // of counting `len()`, and HRANDFIELD samples with TTL ignored so an
    // all-expired table cannot hang the sampler.
    #[test]
    fn expired_fields_hidden_with_exact_lengths() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSETEX h PX 1 FIELDS 1 f v"), ":1\r\n");
        s.now_ms += 5_000;
        assert_eq!(exec(&mut s, &mut c, "HGETALL h"), "*0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HKEYS h"), "*0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HVALS h"), "*0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 f"), "*1\r\n:-2\r\n");
        assert_eq!(exec(&mut s, &mut c, "HRANDFIELD h"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HRANDFIELD h 5"), "*0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HRANDFIELD h -5"), "*0\r\n");
    }

    // HIGH #3: HPERSIST and the HEXPIRE family return -2 for a
    // lazy-expired field and never resurrect it (C's `hashtableFindRef`
    // validates); HDEL on an expired field deletes nothing and counts
    // nothing. Port of hashexpire.tcl "HDEL - expired field is removed
    // without triggering expiry logic".
    #[test]
    fn lazy_expired_fields_are_missing_for_expire_and_persist() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 10 FIELDS 1 f v"),
            ":1\r\n"
        );
        s.now_ms += 20;
        let before = s.expired_fields;
        // HPERSIST: -2, no resurrection.
        assert_eq!(
            exec(&mut s, &mut c, "HPERSIST h FIELDS 1 f"),
            "*1\r\n:-2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HGET h f"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HPTTL h FIELDS 1 f"), "*1\r\n:-2\r\n");
        // HEXPIRE family: -2, no resurrection.
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100 FIELDS 1 f"),
            "*1\r\n:-2\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100 XX FIELDS 1 f"),
            "*1\r\n:-2\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HGET h f"), "$-1\r\n");
        // HDEL: 0, no expiry accounting.
        assert_eq!(exec(&mut s, &mut c, "HDEL h f"), ":0\r\n");
        assert_eq!(s.expired_fields, before);
        assert_eq!(
            exec(&mut s, &mut c, "HGETDEL h FIELDS 1 f"),
            "*1\r\n$-1\r\n"
        );
        assert_eq!(s.expired_fields, before);
        // A live field still works through the same commands.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 100000 FIELDS 1 g w"),
            ":1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HPERSIST h FIELDS 1 g"),
            "*1\r\n:1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100 FIELDS 1 g"),
            "*1\r\n:1\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HDEL h g"), ":1\r\n");
    }

    // HIGH #4: HINCRBY/HINCRBYFLOAT keep a live field's TTL (like C's
    // `hashTypeSet` with the read-back expiry) and propagate HSETEX PXAT
    // when the hash has volatile fields. Port of the second halves of
    // hashexpire.tcl "HINCRBY - on expired field" / "HINCRBYFLOAT - on
    // expired field".
    #[test]
    fn hincrby_keeps_live_ttl_and_propagates_hsetex() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f 1"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100000 FIELDS 1 f"),
            "*1\r\n:1\r\n"
        );
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "HINCRBY h f 1"), ":2\r\n");
        // The live TTL survives the increment.
        let ttl: i64 = exec(&mut s, &mut c, "HPTTL h FIELDS 1 f")
            .trim_start_matches("*1\r\n:")
            .trim_end_matches("\r\n")
            .parse()
            .expect("integer ttl");
        assert!(ttl > 0, "HINCRBY must keep the live TTL, got {ttl}");
        // With volatile fields the increment propagates as HSETEX PXAT.
        let last = s.propagated.last().expect("propagated command");
        assert_eq!(last[0], b"HSETEX".to_vec());
        assert_eq!(last[2], b"PXAT".to_vec());
        assert_eq!(exec(&mut s, &mut c, "HGET h f"), "$1\r\n2\r\n");
        // Without volatile fields the original command propagates.
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "HSET p g 1"), ":1\r\n");
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "HINCRBY p g 1"), ":2\r\n");
        let last = s.propagated.last().expect("propagated command");
        assert_eq!(last[0], b"HINCRBY".to_vec());
        // HINCRBYFLOAT keeps the TTL too and always rewrites the command.
        s.propagated.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HINCRBYFLOAT h f 1.5"),
            "$3\r\n3.5\r\n"
        );
        let ttl: i64 = exec(&mut s, &mut c, "HPTTL h FIELDS 1 f")
            .trim_start_matches("*1\r\n:")
            .trim_end_matches("\r\n")
            .parse()
            .expect("integer ttl");
        assert!(ttl > 0, "HINCRBYFLOAT must keep the live TTL, got {ttl}");
        let last = s.propagated.last().expect("propagated command");
        assert_eq!(last[0], b"HSETEX".to_vec());
        // An expired field restarts from zero with no TTL (C's read misses).
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h PX 10 FIELDS 1 e 1"),
            ":1\r\n"
        );
        s.now_ms += 20;
        assert_eq!(exec(&mut s, &mut c, "HINCRBY h e 1"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HPTTL h FIELDS 1 e"), "*1\r\n:-1\r\n");
    }

    // LOW-5: the HSCAN post-decrement (the loop runs `maxiterations--`
    // pages): COUNT 1 pages over a hashtable hash terminate and cover all.
    #[test]
    fn hscan_count_one_pages_cover_hashtable_hash() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            exec(&mut s, &mut c, "CONFIG SET hash-max-listpack-entries 5"),
            "+OK\r\n"
        );
        let mut argv = vec![b"HSET".to_vec(), b"h".to_vec()];
        for i in 0..20 {
            argv.push(format!("f{i:02}").into_bytes());
            argv.push(format!("v{i:02}").into_bytes());
        }
        let refs: Vec<&[u8]> = argv.iter().map(Vec::as_slice).collect();
        assert_eq!(
            String::from_utf8_lossy(&crate::notify::tests::run(&mut s, &mut c, &refs)),
            ":20\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "OBJECT ENCODING h"),
            "$9\r\nhashtable\r\n"
        );
        // Walk every page with COUNT 1; the loop must end at cursor 0.
        let mut cursor = "0".to_string();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..100 {
            let reply = exec(&mut s, &mut c, &format!("HSCAN h {cursor} COUNT 1"));
            // Reply: `*2 $len <next> *<2n> ($len <field> $len <value>)...`.
            let lines: Vec<&str> = reply.split("\r\n").collect();
            cursor = lines[2].to_string();
            // Bulk strings alternate field/value from here; fields first.
            let mut i = 4;
            let mut field = true;
            while i < lines.len() && lines[i].starts_with('$') {
                let len: usize = lines[i][1..].parse().expect("bulk length");
                if field {
                    seen.insert(lines[i + 1][..len.min(lines[i + 1].len())].to_string());
                }
                field = !field;
                i += 2;
            }
            if cursor == "0" {
                break;
            }
        }
        assert_eq!(cursor, "0", "HSCAN terminates");
        assert_eq!(seen.len(), 20, "every field is visited");
    }

    // port of valkey-9.1.2 t_hash.c:hsetexCommand + hgetexCommand
    #[test]
    fn hsetex_hgetex() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        // HSETEX with EX sets value + expiry.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h EX 10 FIELDS 1 f v"),
            ":1\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 f"), "*1\r\n:10\r\n");
        // NX fails on an existing key; XX passes.
        assert_eq!(exec(&mut s, &mut c, "HSETEX h NX FIELDS 1 g w"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSETEX h XX FIELDS 1 g w"), ":1\r\n");
        // KEEPTTL keeps the old expiry.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h KEEPTTL FIELDS 1 f v2"),
            ":1\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HGET h f"), "$2\r\nv2\r\n");
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 f"), "*1\r\n:10\r\n");
        // FNX fails when the field exists; FXX fails when it does not.
        assert_eq!(exec(&mut s, &mut c, "HSETEX h FNX FIELDS 1 f v"), ":0\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h FXX FIELDS 1 missing v"),
            ":0\r\n"
        );
        // A past expiry deletes at once and still replies 1.
        assert_eq!(exec(&mut s, &mut c, "HSETEX h EX 0 FIELDS 1 f v"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h f"), ":0\r\n");
        // HGETEX with PERSIST clears the expiry and propagates HPERSIST.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h EX 100 FIELDS 1 p v"),
            ":1\r\n"
        );
        s.propagated.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h PERSIST FIELDS 1 p"),
            "*1\r\n$1\r\nv\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 p"), "*1\r\n:-1\r\n");
        assert!(
            s.propagated
                .iter()
                .any(|cmd| cmd.first().is_some_and(|c| c == b"HPERSIST"))
        );
        // HGETEX with EX sets the expiry and propagates HPEXPIREAT.
        s.propagated.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h EX 50 FIELDS 1 p"),
            "*1\r\n$1\r\nv\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HTTL h FIELDS 1 p"), "*1\r\n:50\r\n");
        assert!(
            s.propagated
                .iter()
                .any(|cmd| cmd.first().is_some_and(|c| c == b"HPEXPIREAT"))
        );
        // HGETEX with a past expiry deletes and propagates HDEL.
        s.propagated.clear();
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h EX 0 FIELDS 1 p"),
            "*1\r\n$1\r\nv\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "HEXISTS h p"), ":0\r\n");
        assert!(
            s.propagated
                .iter()
                .any(|cmd| cmd.first().is_some_and(|c| c == b"HDEL"))
        );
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

    // HSETNX propagates as HSET when the hash has volatile fields
    // (t_hash.c:1276-1279): a replica cannot trust HSETNX there, since its
    // copy of the field may carry a different expiry.
    #[test]
    fn hsetnx_propagates_hset_when_volatile() {
        let mut s = Server::new();
        let mut c = client();
        s.now_ms = 1_000_000;
        // No volatile fields: HSETNX propagates as-is.
        assert_eq!(exec(&mut s, &mut c, "HSET p g 1"), ":1\r\n");
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "HSETNX p h 2"), ":1\r\n");
        let last = s.propagated.last().expect("propagated command");
        assert_eq!(last[0], b"HSETNX".to_vec());
        // With volatile fields the same command propagates as HSET.
        assert_eq!(exec(&mut s, &mut c, "HSET h a 1"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE h 100000 FIELDS 1 a"),
            "*1\r\n:1\r\n"
        );
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "HSETNX h b 2"), ":1\r\n");
        let last = s.propagated.last().expect("propagated command");
        assert_eq!(
            last,
            &vec![
                b"HSET".to_vec(),
                b"h".to_vec(),
                b"b".to_vec(),
                b"2".to_vec()
            ]
        );
        assert_eq!(exec(&mut s, &mut c, "HGET h b"), "$1\r\n2\r\n");
        // LOW 5: the propagation decision reads volatility from *before* the
        // set. Overwriting a lazy-expired last volatile field clears the
        // tracking, but the command still propagates as HSET (t_hash.c
        // captures `has_volatile_fields` before `hashTypeSet`).
        assert_eq!(exec(&mut s, &mut c, "HSET solo f 1"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "HEXPIRE solo 1 FIELDS 1 f"),
            "*1\r\n:1\r\n"
        );
        s.now_ms = 2_000_000;
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "HSETNX solo f 2"), ":1\r\n");
        let last = s.propagated.last().expect("propagated command");
        assert_eq!(
            last,
            &vec![
                b"HSET".to_vec(),
                b"solo".to_vec(),
                b"f".to_vec(),
                b"2".to_vec()
            ]
        );
        assert_eq!(exec(&mut s, &mut c, "HGET solo f"), "$1\r\n2\r\n");
        assert!(!s.store.db(0).unwrap().has_volatile(b"solo"));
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

    // port of valkey-9.1.2 t_hash.c:hsetexCommand propagation rewrites: the
    // batched HDEL for past expiries is capped at EXPIRE_BULK_LIMIT (1024)
    // fields per command (db.c:propagateFieldsDeletion).
    #[test]
    fn hash_propagate_fields_deletion_splits_at_bulk_limit() {
        let mut s = Server::new();
        s.capture_propagation = true;
        let fields: Vec<Vec<u8>> = (0..1500).map(|i| format!("f{i:04}").into_bytes()).collect();
        s.propagate_fields_deletion(b"k", &fields);
        // One SELECT prefix plus two HDEL batches (1024 + 476).
        assert_eq!(s.propagated.len(), 3, "SELECT + 2 batches");
        assert_eq!(s.propagated[0], vec![b"SELECT".to_vec(), b"0".to_vec()]);
        let first = &s.propagated[1];
        assert_eq!(first[0], b"HDEL".to_vec());
        assert_eq!(first[1], b"k".to_vec());
        assert_eq!(first.len(), 2 + 1024, "first batch carries 1024 fields");
        assert_eq!(first[2], b"f0000".to_vec());
        assert_eq!(first[1025], b"f1023".to_vec());
        let second = &s.propagated[2];
        assert_eq!(second[0], b"HDEL".to_vec());
        assert_eq!(second.len(), 2 + 476, "second batch carries the rest");
        assert_eq!(second[2], b"f1024".to_vec());
        assert_eq!(second[477], b"f1499".to_vec());
    }

    // End-to-end: the field-expiry propagation rewrites reach the AOF file,
    // and a fresh server reloading that AOF observes the same logical state.
    // Same bytes feed replicas (feed_propagation fans one command out).
    #[test]
    fn hash_field_expiry_rewrites_reach_aof_and_reload() {
        use crate::aof::{Aof, FsyncPolicy, Options};
        use crate::array;
        let dir = std::env::temp_dir().join(format!("ferrokv-hexpire-aof-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let options = Options {
            dir: dir.clone(),
            fsync: FsyncPolicy::Always,
            ..Options::default()
        };
        let mut s = Server::new();
        let mut c = client();
        // Real wall clock: absolute expiries must stay in the future across
        // the AOF reload below (the loader skips itemexpiry < now, like C).
        s.now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        s.aof = Some(Aof::open(&options, &mut s).unwrap());
        // Absolute HEXPIREAT propagates as HPEXPIREAT with absolute
        // milliseconds (deterministic timestamp).
        let abs_ms = (s.now_ms / 1000 + 3_600) * 1000;
        let abs_s = abs_ms / 1000;
        assert_eq!(exec(&mut s, &mut c, "HSET h f v"), ":1\r\n");
        assert_eq!(
            exec(&mut s, &mut c, &format!("HEXPIREAT h {abs_s} FIELDS 1 f")),
            "*1\r\n:1\r\n"
        );
        // Past-expiry HSETEX propagates an HDEL rewrite (the field must
        // exist: deleting a missing field is a no-op and propagates nothing,
        // like C's set_expired HDEL path).
        assert_eq!(exec(&mut s, &mut c, "HSET h g w"), ":1\r\n");
        assert_eq!(exec(&mut s, &mut c, "HSETEX h EX 0 FIELDS 1 g w"), ":1\r\n");
        // HGETEX PERSIST propagates HPERSIST; HGETEX EX propagates HPEXPIREAT.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX h EX 3600 FIELDS 1 p v"),
            ":1\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h PERSIST FIELDS 1 f"),
            "*1\r\n$1\r\nv\r\n"
        );
        assert_eq!(
            exec(&mut s, &mut c, "HGETEX h EX 3600 FIELDS 1 p"),
            "*1\r\n$1\r\nv\r\n"
        );
        // Active expiry reclaims both expired fields in one batched HDEL.
        assert_eq!(
            exec(&mut s, &mut c, "HSETEX z EX 1 FIELDS 2 a 1 b 2"),
            ":1\r\n"
        );
        s.now_ms += 5_000;
        s.expire_cycle(true);
        assert_eq!(exec(&mut s, &mut c, "HLEN z"), ":0\r\n");
        let now = s.now_ms;
        s.aof.as_mut().unwrap().flush(true, now);
        // Read back the INCR file and match each rewritten command by bytes.
        let mut incr_paths = std::fs::read_dir(dir.join("appendonlydir"))
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.extension().is_some_and(|x| x == "aof")
                    && p.file_name().unwrap().to_string_lossy().contains("incr")
            })
            .collect::<Vec<_>>();
        assert_eq!(incr_paths.len(), 1, "one INCR file: {incr_paths:?}");
        let bytes = std::fs::read(incr_paths.pop().unwrap()).unwrap();
        let has = |cmd: &[Vec<u8>]| {
            let wire = array(cmd);
            bytes.windows(wire.len()).any(|w| w == wire.as_slice())
        };
        assert!(
            has(&[
                b"HPEXPIREAT".to_vec(),
                b"h".to_vec(),
                abs_ms.to_string().into_bytes(),
                b"FIELDS".to_vec(),
                b"1".to_vec(),
                b"f".to_vec(),
            ]),
            "HEXPIREAT propagates as HPEXPIREAT with absolute ms"
        );
        assert!(
            has(&[b"HDEL".to_vec(), b"h".to_vec(), b"g".to_vec()]),
            "past-expiry HSETEX propagates HDEL"
        );
        assert!(
            has(&[
                b"HPERSIST".to_vec(),
                b"h".to_vec(),
                b"FIELDS".to_vec(),
                b"1".to_vec(),
                b"f".to_vec(),
            ]),
            "HGETEX PERSIST propagates HPERSIST"
        );
        assert!(
            has(&[
                b"HDEL".to_vec(),
                b"z".to_vec(),
                b"a".to_vec(),
                b"b".to_vec()
            ]),
            "active expiry propagates one batched HDEL, oldest first"
        );
        // Reload the AOF into a fresh server: values, expiries, TTLs agree.
        let mut r = Server::new();
        r.now_ms = now;
        let _aof = Aof::open(&options, &mut r).unwrap();
        let mut c2 = client();
        let run_str = |s: &mut Server, c: &mut Client, parts: &[&[u8]]| {
            String::from_utf8_lossy(&run(s, c, parts)).into_owned()
        };
        assert_eq!(
            run_str(&mut r, &mut c2, &[b"HGET", b"h", b"f"]),
            "$1\r\nv\r\n"
        );
        assert_eq!(
            run_str(&mut r, &mut c2, &[b"HGET", b"h", b"p"]),
            "$1\r\nv\r\n"
        );
        assert_eq!(
            run_str(&mut r, &mut c2, &[b"HTTL", b"h", b"FIELDS", b"1", b"p"]),
            "*1\r\n:3595\r\n"
        );
        assert_eq!(run_str(&mut r, &mut c2, &[b"HLEN", b"z"]), ":0\r\n");
        drop(_aof);
        drop(r);
        drop(s);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
