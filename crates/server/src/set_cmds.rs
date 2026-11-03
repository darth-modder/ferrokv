//! The set commands of `t_set.c` over the keyspace's real set type
//! (`keyspace::set`): replies, error messages, keyspace events and dirty counts.
//!
//! Read commands go through [`Server::set_read`], which only hands out a [`SetRef`].
//! Write commands go through [`Server::set_write`], which applies the snapshot rule
//! before the closure runs.
use super::config::NOTIFY_SET;
use super::notify::Event;
use super::*;
use keyspace::set::{LoadedSet, SetItem, SetLookup, SetRef, SetWrite, SetWriteLookup};

const SADD: Event = (NOTIFY_SET, "sadd");
const SREM: Event = (NOTIFY_SET, "srem");
const SPOP: Event = (NOTIFY_SET, "spop");
const SINTERSTORE: Event = (NOTIFY_SET, "sinterstore");
const SUNIONSTORE: Event = (NOTIFY_SET, "sunionstore");
const SDIFFSTORE: Event = (NOTIFY_SET, "sdiffstore");
const NEW: Event = (config::NOTIFY_NEW, "new");

// Port of valkey-9.1.2 t_set.c:SRANDFIELD_RANDOM_SAMPLE_LIMIT: listpack
// case 1 draws at most this many entries per `lpRandomEntries` call.
const SRANDMEMBER_RANDOM_SAMPLE_LIMIT: usize = 1000;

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

// port of valkey-9.1.2 object.c:getPositiveLongFromObjectOrReply (SPOP count)
fn positive_long(arg: &[u8]) -> Result<u64, Vec<u8>> {
    match string2ll(arg) {
        None => Err(err(b"ERR value is not an integer or out of range")),
        Some(n) if n < 0 => Err(err(b"ERR value is out of range, must be positive")),
        Some(n) => Ok(n as u64),
    }
}

// port of valkey-9.1.2 object.c:getRangeLongFromObjectOrReply (SRANDMEMBER count)
fn range_long(arg: &[u8]) -> Result<i64, Vec<u8>> {
    match string2ll(arg) {
        None => Err(err(b"ERR value is not an integer or out of range")),
        // C's range is -LONG_MAX..LONG_MAX: LONG_MIN is out of range.
        Some(i64::MIN) => Err(err(
            b"ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
        )),
        Some(n) => Ok(n),
    }
}

impl Server {
    // port of valkey-9.1.2 db.c:lookupKeyRead (hits and misses, expiry)
    /// `lookupKeyRead` + `checkType` for a set command. `Err(())` is a wrong type,
    /// `Ok(None)` a missing key, and `Ok(Some(r))` is `f` applied to the set.
    pub(super) fn set_read<R>(
        &mut self,
        db: u32,
        key: &[u8],
        touch: bool,
        stats: bool,
        f: impl FnOnce(&SetRef<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        let mut result = None;
        let state = match database
            .lookup_set_unless_due(key, touch, |t| !loading && expiry::is_due(t, now))
        {
            SetLookup::Set(set) => {
                result = Some(f(&set));
                1
            }
            SetLookup::Missing => 0,
            SetLookup::WrongType => 2,
            SetLookup::Due => 3,
        };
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
    /// `lookupKeyWrite` + `checkType` for a set command that writes (no hit or miss
    /// statistics). `Ok(None)` is a missing key.
    /// The closure sees the set with the snapshot rule applied.
    pub(super) fn set_write<R>(
        &mut self,
        db: u32,
        key: &[u8],
        f: impl FnOnce(&mut SetWrite<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        let mut result = None;
        let mut f = Some(f);
        let state = match database
            .lookup_set_write_unless_due(key, |t| !loading && expiry::is_due(t, now))
        {
            SetWriteLookup::Set(mut set) => {
                result = Some((f.take().expect("called once"))(&mut set));
                1
            }
            SetWriteLookup::Missing => 0,
            SetWriteLookup::WrongType => 2,
            SetWriteLookup::Due => 3,
        };
        match state {
            1 => Ok(result),
            2 => Err(()),
            _ => {
                if state == 3 {
                    self.expire_if_needed(db, key);
                }
                self.forget_fixture(db, key);
                Ok(None)
            }
        }
    }

    /// The reporting every set write ends with: the key is signalled, the events fire in
    /// order, `dirty` moves by the changed member count, and the command is propagated when
    /// something changed (`call()` propagates a command whose dirty count moved).
    fn set_changed(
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

    // port of valkey-9.1.2 t_set.c:saddCommand
    pub(super) fn set_add(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        // port of valkey-9.1.2 t_set.c:setTypeCreate + dbAdd for a missing key
        // (the encoding is chosen from the first member and the member count).
        let hint = a.len() - 2;
        let added = self.set_write(db, &a[1], |w| {
            // port of valkey-9.1.2 t_set.c:setTypeMaybeConvert
            w.maybe_convert_for_add(hint);
            let mut added = 0u64;
            for m in &a[2..] {
                added += u64::from(w.add(m));
            }
            added
        });
        match added {
            Err(()) => wrong(),
            Ok(Some(added)) => {
                if added > 0 {
                    self.set_changed(db, &a[1], &[SADD], added, || a.to_vec());
                }
                integer(added as i64)
            }
            Ok(None) => {
                let mut w = self
                    .store
                    .db(db)
                    .unwrap()
                    .set_create_for_add(&a[1], &a[2], hint);
                let mut added = 0u64;
                for m in &a[2..] {
                    added += u64::from(w.add(m));
                }
                drop(w);
                self.forget_fixture(db, &a[1]);
                self.signal_key_as_ready(db, &a[1]);
                self.notify_keyspace_event(NEW, &a[1], db);
                self.set_changed(db, &a[1], &[SADD], added, || a.to_vec());
                integer(added as i64)
            }
        }
    }

    // port of valkey-9.1.2 t_set.c:sremCommand
    pub(super) fn set_rem(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        let deleted = self.set_write(db, &a[1], |w| {
            // Auto-shrink stays paused across the loop (intermediate sizes
            // never shrink the table); resumed below unless the key is gone.
            w.pause_auto_shrink();
            let mut deleted = 0u64;
            for m in &a[2..] {
                if w.remove(m) {
                    deleted += 1;
                    if w.is_empty() {
                        break;
                    }
                }
            }
            let emptied = w.is_empty();
            if !emptied {
                w.resume_auto_shrink();
            }
            (deleted, emptied)
        });
        match deleted {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some((deleted, emptied))) => {
                // port of valkey-9.1.2 t_set.c:sremCommand: signal, notify
                // `srem` and move dirty first; the `del` for an emptied key
                // comes after, like C's `dbDelete` + `notifyKeyspaceEvent(del)`
                // after the `srem` event.
                if deleted > 0 {
                    self.set_changed(db, &a[1], &[SREM], deleted, || a.to_vec());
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

    // port of valkey-9.1.2 t_set.c:smoveCommand
    pub(super) fn set_move(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() != 4 {
            return arity(n);
        }
        // port of valkey-9.1.2 t_set.c:smoveCommand (`srcset == dstset`): the
        // same key in the same DB is a no-op answering membership. Both
        // lookups are `lookupKeyWrite`, which moves no hit/miss counters, so
        // the stats stay off here (only the LRU word is refreshed).
        if a[1] == a[2] {
            return match self.set_read(db, &a[1], true, false, |s| s.contains(&a[3])) {
                Err(()) => wrong(),
                Ok(None) => integer(0),
                Ok(Some(true)) => integer(1),
                Ok(Some(false)) => integer(0),
            };
        }
        // port of valkey-9.1.2 t_set.c:smoveCommand (lookup order): both
        // lookups expire due keys first (`lookupKeyWrite`); a missing or due
        // source answers 0 before any type check, and a due destination is
        // deleted before its type is checked. In particular a missing source
        // answers 0 even for a wrong-type destination.
        if self.expire_if_needed(db, &a[1]) {
            return integer(0);
        }
        self.expire_if_needed(db, &a[2]);
        let src_kind = self.store.db(db).unwrap().key_type(&a[1]);
        if src_kind.is_none() {
            return integer(0);
        }
        if src_kind.is_some_and(|t| t != keyspace::ObjType::Set) {
            return wrong();
        }
        if self
            .store
            .db(db)
            .unwrap()
            .key_type(&a[2])
            .is_some_and(|t| t != keyspace::ObjType::Set)
        {
            return wrong();
        }
        let removed = self.set_write(db, &a[1], |w| {
            let removed = w.remove(&a[3]);
            (removed, w.is_empty())
        });
        let (removed, emptied) = match removed {
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some((false, _))) => return integer(0),
            Ok(Some((true, emptied))) => (true, emptied),
        };
        let _ = removed;
        self.signal_modified_key(db, &a[1]);
        self.notify_keyspace_event(SREM, &a[1], db);
        if emptied {
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            self.db_delete(db, &a[1], allow_async);
            self.notify_keyspace_event(notify::DEL, &a[1], db);
        }
        // port of valkey-9.1.2 t_set.c:smoveCommand (destination half).
        let added = match self.set_write(db, &a[2], |w| w.add(&a[3])) {
            Err(()) => return wrong(),
            Ok(Some(added)) => added,
            Ok(None) => {
                let mut w = self
                    .store
                    .db(db)
                    .unwrap()
                    .set_create_for_add(&a[2], &a[3], 1);
                let added = w.add(&a[3]);
                drop(w);
                self.forget_fixture(db, &a[2]);
                self.signal_key_as_ready(db, &a[2]);
                self.notify_keyspace_event(NEW, &a[2], db);
                added
            }
        };
        self.rdb_changes_since_last_save += 1;
        if added {
            self.rdb_changes_since_last_save += 1;
            self.signal_modified_key(db, &a[2]);
            self.notify_keyspace_event(SADD, &a[2], db);
        }
        self.propagate_uncounted(|| a.to_vec());
        integer(1)
    }

    // port of valkey-9.1.2 t_set.c:sismemberCommand
    pub(super) fn set_is_member(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() != 3 {
            return arity(n);
        }
        match self.set_read(db, &a[1], true, true, |s| s.contains(&a[2])) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(true)) => integer(1),
            Ok(Some(false)) => integer(0),
        }
    }

    // port of valkey-9.1.2 t_set.c:smismemberCommand
    pub(super) fn set_mis_member(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        // port of valkey-9.1.2 t_set.c:smismemberCommand: a missing key is an
        // empty set (a run of zeros); a present non-set is an error.
        match self.set_read(db, &a[1], true, true, |s| {
            a[2..].iter().map(|m| s.contains(m)).collect::<Vec<_>>()
        }) {
            Err(()) => wrong(),
            Ok(None) => {
                let mut out = Vec::with_capacity(a.len());
                array_header(&mut out, a.len() - 2);
                for _ in &a[2..] {
                    out.extend_from_slice(b":0\r\n");
                }
                out
            }
            Ok(Some(found)) => {
                let mut out = Vec::with_capacity(a.len());
                array_header(&mut out, found.len());
                for b in found {
                    out.extend_from_slice(if b { b":1\r\n" } else { b":0\r\n" });
                }
                out
            }
        }
    }

    // port of valkey-9.1.2 t_set.c:scardCommand
    pub(super) fn set_card(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() != 2 {
            return arity(n);
        }
        match self.set_read(db, &a[1], true, true, |s| s.len()) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(len)) => integer(len as i64),
        }
    }

    // port of valkey-9.1.2 t_set.c:spopCommand
    pub(super) fn set_pop(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2 {
            return arity(n);
        }
        if a.len() == 3 {
            return self.set_pop_count(db, a);
        } else if a.len() > 3 {
            return syntax();
        }
        let popped = self.set_write(db, &a[1], |w| {
            let popped = w.pop_random();
            (popped, w.is_empty())
        });
        match popped {
            Err(()) => wrong(),
            Ok(None) => null(),
            Ok(Some((None, _))) => null(),
            Ok(Some((Some(ele), emptied))) => {
                // port of valkey-9.1.2 t_set.c:spopCommand: notify `spop`,
                // propagate the rewrite as one SREM, reply, then delete an
                // emptied key (`del` event after), signal and dirty++.
                self.notify_keyspace_event(SPOP, &a[1], db);
                let key = a[1].clone();
                let ele2 = ele.clone();
                self.propagate_uncounted(move || vec![b"SREM".to_vec(), key, ele2]);
                if emptied {
                    let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
                    self.db_delete(db, &a[1], allow_async);
                    self.notify_keyspace_event(notify::DEL, &a[1], db);
                }
                self.signal_modified_key(db, &a[1]);
                self.rdb_changes_since_last_save += 1;
                bulk(&ele)
            }
        }
    }

    // port of valkey-9.1.2 t_set.c:spopWithCountCommand
    fn set_pop_count(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let count = match positive_long(&a[2]) {
            Ok(count) => count,
            Err(reply) => return reply,
        };
        // port of valkey-9.1.2 t_set.c:spopWithCountCommand: a missing key
        // answers an empty set.
        let size = match self.set_read(db, &a[1], false, false, |s| s.len()) {
            Err(()) => return wrong(),
            Ok(None) => return b"*0\r\n".to_vec(),
            Ok(Some(size)) => size,
        };
        if count == 0 {
            return b"*0\r\n".to_vec();
        }
        // Every path notifies `spop` and moves dirty by the popped count.
        self.notify_keyspace_event(SPOP, &a[1], db);
        self.rdb_changes_since_last_save += count.min(size as u64);
        // CASE 1: the whole set goes: reply it all (like SUNION over one key),
        // delete the key and propagate the rewrite as DEL/UNLINK.
        if count >= size as u64 {
            let members = match self.set_read(db, &a[1], false, false, |s| s.members()) {
                Err(()) => return wrong(),
                Ok(None) => Vec::new(),
                Ok(Some(members)) => members,
            };
            let mut out = Vec::new();
            array_header(&mut out, members.len());
            for m in &members {
                bulk_into(&mut out, m);
            }
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            self.db_delete(db, &a[1], allow_async);
            self.notify_keyspace_event(notify::DEL, &a[1], db);
            let del: Vec<u8> = if self.lazyfree_enabled(b"lazyfree-lazy-server-del") {
                b"UNLINK".to_vec()
            } else {
                b"DEL".to_vec()
            };
            let key = a[1].clone();
            self.propagate_uncounted(move || vec![del, key]);
            self.signal_modified_key(db, &a[1]);
            return out;
        }
        // CASES 2 and 3: fewer than `size` members go, as SREM rewrites in
        // batches of 1024 (alsoPropagate). The C strategies pick the removal
        // order by encoding; every order here is a fair random draw, so one
        // uniform loop of single pops is observationally identical (random
        // reply order, identical SREM batches) without the encoding-specific
        // traversals.
        //
        // CASE 3 (`remaining * 5 <= count`, C's `SPOP_MOVE_STRATEGY_MUL`):
        // most of the set goes. C moves the `remaining` survivors into a
        // fresh set (listpack, or intset when the source is an intset),
        // replies the rest and installs the fresh set as the value
        // (`dbReplaceValue`, keeping the TTL). A hashtable source converts
        // back down, exactly as C's rebuild does.
        let remaining = size as u64 - count;
        if remaining.wrapping_mul(5) <= count {
            return self.set_pop_rebuild(db, &a[1], remaining as usize, count as usize);
        }
        let mut out = Vec::new();
        array_header(&mut out, count as usize);
        let mut batch: Vec<Vec<u8>> = Vec::with_capacity(1024);
        for _ in 0..count {
            let ele = match self.set_write(db, &a[1], |w| w.pop_random()) {
                Err(()) => return wrong(),
                Ok(None) | Ok(Some(None)) => break,
                Ok(Some(Some(ele))) => ele,
            };
            bulk_into(&mut out, &ele);
            batch.push(ele);
            if batch.len() == 1024 {
                let key = a[1].clone();
                let members = std::mem::replace(&mut batch, Vec::with_capacity(1024));
                self.propagate_uncounted(move || {
                    let mut argv = Vec::with_capacity(members.len() + 2);
                    argv.push(b"SREM".to_vec());
                    argv.push(key);
                    argv.extend(members);
                    argv
                });
            }
        }
        if !batch.is_empty() {
            let key = a[1].clone();
            self.propagate_uncounted(move || {
                let mut argv = Vec::with_capacity(batch.len() + 2);
                argv.push(b"SREM".to_vec());
                argv.push(key);
                argv.extend(batch);
                argv
            });
        }
        // port of valkey-9.1.2 t_set.c:spopWithCountCommand (tail):
        // `preventCommandPropagation` (the original SPOP never propagates) and
        // `signalModifiedKey`.
        self.signal_modified_key(db, &a[1]);
        out
    }

    // port of valkey-9.1.2 t_set.c:spopWithCountCommand (CASE 3: `remaining * 5
    // <= count`): most of the set goes. The `remaining` survivors move into a
    // fresh set (listpack, or intset when the source is an intset, like C's
    // `newset`), the rest is replied, and the fresh set is installed as the
    // value (`dbReplaceValue`: the TTL survives the swap). Every path here
    // notifies `spop` and moves dirty by the popped count in the caller.
    fn set_pop_rebuild(&mut self, db: u32, key: &[u8], remaining: usize, count: usize) -> Vec<u8> {
        let enc = match self.set_read(db, key, false, false, |s| s.encoding()) {
            Err(()) => return wrong(),
            Ok(None) => return b"*0\r\n".to_vec(),
            Ok(Some(enc)) => enc,
        };
        let expire = self.store.db(db).unwrap().expire(key);
        // Random draws move the survivors out of the old set.
        let mut survivors: Vec<Vec<u8>> = Vec::with_capacity(remaining);
        for _ in 0..remaining {
            match self.set_write(db, key, |w| w.pop_random()) {
                Err(()) => return wrong(),
                Ok(None) | Ok(Some(None)) => break,
                Ok(Some(Some(ele))) => survivors.push(ele),
            }
        }
        // The rest is the reply (C iterates the old set; storage order here).
        // It propagates as SREM batches, exactly like cases 1 and 2.
        let rest = match self.set_read(db, key, false, false, |s| s.members()) {
            Err(()) => return wrong(),
            Ok(None) => Vec::new(),
            Ok(Some(members)) => members,
        };
        debug_assert_eq!(rest.len(), count);
        // Unreachable today (the popped count plus the survivors always cover
        // the set), but a short reply must never be silently returned: fail
        // loud in release too.
        assert_eq!(rest.len(), count);
        let mut out = Vec::new();
        array_header(&mut out, rest.len());
        let mut batch: Vec<Vec<u8>> = Vec::with_capacity(1024);
        for m in &rest {
            bulk_into(&mut out, m);
            batch.push(m.clone());
            if batch.len() == 1024 {
                let key = key.to_vec();
                let members = std::mem::replace(&mut batch, Vec::with_capacity(1024));
                self.propagate_uncounted(move || {
                    let mut argv = Vec::with_capacity(members.len() + 2);
                    argv.push(b"SREM".to_vec());
                    argv.push(key);
                    argv.extend(members);
                    argv
                });
            }
        }
        if !batch.is_empty() {
            let key = key.to_vec();
            self.propagate_uncounted(move || {
                let mut argv = Vec::with_capacity(batch.len() + 2);
                argv.push(b"SREM".to_vec());
                argv.push(key);
                argv.extend(batch);
                argv
            });
        }
        // Install the survivors as a fresh set; the TTL survives the swap.
        let fresh = if enc == keyspace::Encoding::Intset {
            keyspace::set::new_intset_set()
        } else {
            keyspace::set::new_listpack_set()
        };
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_delete(db, key, allow_async);
        self.store
            .db(db)
            .unwrap()
            .set_owned_object(key, fresh, expire);
        if self
            .set_write(db, key, |w| {
                for m in &survivors {
                    match string2ll(m) {
                        Some(v) if enc == keyspace::Encoding::Intset => {
                            w.add_int(v);
                        }
                        _ => {
                            w.add(m);
                        }
                    }
                }
            })
            .is_err()
        {
            return wrong();
        }
        // port of valkey-9.1.2 t_set.c:spopWithCountCommand (tail):
        // `preventCommandPropagation` (the original SPOP never propagates) and
        // `signalModifiedKey`.
        self.signal_modified_key(db, key);
        out
    }

    // port of valkey-9.1.2 t_set.c:srandmemberCommand
    pub(super) fn set_rand_member(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2 {
            return arity(n);
        }
        if a.len() == 3 {
            return self.set_rand_member_count(db, a);
        } else if a.len() > 3 {
            return syntax();
        }
        match self.set_read(db, &a[1], true, true, |s| {
            s.random_item().map(|m| m.bytes())
        }) {
            Err(()) => wrong(),
            Ok(None) => null(),
            Ok(Some(None)) => null(),
            Ok(Some(Some(ele))) => bulk(&ele),
        }
    }

    // port of valkey-9.1.2 t_set.c:srandmemberWithCountCommand
    fn set_rand_member_count(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let count_arg = match range_long(&a[2]) {
            Ok(v) => v,
            Err(reply) => return reply,
        };
        let (uniq, count) = if count_arg >= 0 {
            (true, count_arg as u64 as usize)
        } else {
            (false, count_arg.unsigned_abs() as usize)
        };
        // A zero count still does the single lookup (hit/miss/wrongtype like
        // C) but copies nothing.
        if count == 0 {
            return match self.set_read(db, &a[1], true, true, |_| ()) {
                Err(()) => wrong(),
                Ok(None) => b"*0\r\n".to_vec(),
                Ok(Some(())) => b"*0\r\n".to_vec(),
            };
        }
        // Port of valkey-9.1.2 t_set.c:srandmemberWithCountCommand: one lookup
        // (one keyspace hit), every draw inside the closure. Cases 1 (with
        // replacement, or a single draw) and 4 (sparse unique sample) are
        // O(count): hashtable/intset draw O(1) each via `random_item`, and
        // the listpack case 1 draws through chunked `lpRandomEntries` calls
        // (per-draw `lp_seek` would be O(count x n)); cases 2, 2.5 and 3
        // are O(n) like C and may load the whole input. A missing key
        // answers an empty array.
        match self.set_read(db, &a[1], true, true, |s| {
            let size = s.len();
            if size == 0 {
                let mut out = Vec::new();
                array_header(&mut out, 0);
                return out;
            }
            // CASE 1: with replacement, or a single draw. Hashtable and
            // intset draws are O(1) each via `random_item` (C draws from
            // its single looked-up set). The listpack path draws through
            // `lpRandomEntries` in SRANDMEMBER_RANDOM_SAMPLE_LIMIT chunks
            // like C (t_set.c): no O(count) auxiliary buffer remains, only
            // the O(count) reply itself, which C also builds. Per-draw
            // `random_item` would be O(count x n) (`lp_seek` walks O(n/2)
            // per draw).
            if !uniq || count == 1 {
                if s.encoding() == keyspace::Encoding::Listpack
                    && count <= u32::MAX as usize
                {
                    // Chunked draws with replacement (M-E): each
                    // `random_entries_repeat` chunk bounds both auxiliary
                    // buffers (the entries vec and the picks sort) to one
                    // chunk, so a huge negative count stays bounded.
                    let mut out = Vec::new();
                    array_header(&mut out, count);
                    let mut remaining = count;
                    while remaining > 0 {
                        let chunk = remaining.min(SRANDMEMBER_RANDOM_SAMPLE_LIMIT);
                        remaining -= chunk;
                        let Some(items) = s.random_entries_repeat(chunk) else {
                            break;
                        };
                        for m in &items {
                            bulk_into(&mut out, &m.bytes());
                        }
                    }
                    return out;
                }
                let mut out = Vec::new();
                array_header(&mut out, count);
                for _ in 0..count {
                    if let Some(m) = s.random_item() {
                        bulk_into(&mut out, &m.bytes());
                    }
                }
                return out;
            }
            // CASE 2: at least as many requested as held: the whole set.
            if count >= size {
                let mut out = Vec::new();
                array_header(&mut out, size);
                s.for_each(|m| bulk_into(&mut out, &m.bytes()));
                return out;
            }
            // CASE 2.5 (listpack only): a uniform random subset in storage order
            // (C's `lpNextRandom` traversal emits the same distribution).
            // O(n) like C: load the input once inside this same lookup.
            if s.encoding() == keyspace::Encoding::Listpack {
                let loaded = s.loaded();
                let mut idx: Vec<usize> = (0..size).collect();
                // Partial Fisher-Yates: first `count` slots are a fair sample.
                let mut i = 0;
                while i < count {
                    let j =
                        i + (encodings::hashtable::hashtable_random_u32() as usize % (size - i));
                    idx.swap(i, j);
                    i += 1;
                }
                idx.truncate(count);
                idx.sort_unstable();
                let mut reply = Vec::new();
                array_header(&mut reply, idx.len());
                for k in idx {
                    bulk_into(&mut reply, &loaded.items[k].bytes());
                }
                return reply;
            }
            // CASE 3 (small set relative to the request): O(n) like C, which
            // fills a temp dict from all members and removes random ones.
            use std::collections::HashSet;
            if (count as u64) * 3 > size as u64 {
                let loaded = s.loaded();
                let mut picked: Vec<Vec<u8>> = Vec::with_capacity(count);
                for m in &loaded.items {
                    picked.push(m.bytes());
                }
                // Partial Fisher-Yates: first `count` slots are a fair sample.
                let mut i = 0;
                while i < count {
                    let j =
                        i + (encodings::hashtable::hashtable_random_u32() as usize % (size - i));
                    picked.swap(i, j);
                    i += 1;
                }
                picked.truncate(count);
                let mut out = Vec::new();
                array_header(&mut out, picked.len());
                for ele in &picked {
                    bulk_into(&mut out, ele);
                }
                return out;
            }
            // CASE 4: sparse unique sample, O(count): rejection-sample live
            // members until `count` distinct byte strings are held (C samples
            // its single lookup into a temp dict the same way). Reply order
            // differs from C (temp-hashtable bucket order); both are unspecified.
            let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(count * 2);
            let mut picked: Vec<Vec<u8>> = Vec::with_capacity(count);
            while picked.len() < count {
                match s.random_item() {
                    None => break,
                    Some(m) => {
                        let b = m.bytes();
                        if seen.insert(b.clone()) {
                            picked.push(b);
                        }
                    }
                }
            }
            let mut out = Vec::new();
            array_header(&mut out, picked.len());
            for ele in &picked {
                bulk_into(&mut out, ele);
            }
            out
        }) {
            Err(()) => wrong(),
            Ok(None) => b"*0\r\n".to_vec(),
            Ok(Some(reply)) => reply,
        }
    }

    /// One input's shape for a multi-key set command: its encoding and member
    /// count, without copying any members (C looks the inputs up once and
    /// streams them; only the smallest input is ever materialised here).
    fn input_shapes(
        &mut self,
        db: u32,
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<(keyspace::Encoding, usize)>>, ()> {
        let mut shapes = Vec::with_capacity(keys.len());
        for key in keys {
            match self.set_read(db, key, true, true, |s| (s.encoding(), s.len())) {
                Err(()) => return Err(()),
                Ok(None) => shapes.push(None),
                Ok(Some(shape)) => shapes.push(Some(shape)),
            }
        }
        Ok(shapes)
    }

    /// C's `setTypeIsMemberAux` on one other input, without copying it: the
    /// probe hits the live table (`Db::set_is_member`). A wrong type aborts
    /// like C's `checkType`.
    fn is_member_of(&mut self, db: u32, key: &[u8], item: &SetItem) -> Result<bool, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        match database.set_is_member(key, item, |t| !loading && expiry::is_due(t, now)) {
            Err(_) => Err(()),
            Ok(present) => Ok(present),
        }
    }

    // port of valkey-9.1.2 t_set.c:sinterGenericCommand
    #[allow(clippy::too_many_arguments)]
    fn sinter_generic(
        &mut self,
        db: u32,
        keys: &[Vec<u8>],
        dst: Option<&[u8]>,
        cardinality_only: bool,
        limit: u64,
    ) -> Vec<u8> {
        // Every input is looked up once for its shape; the smallest input is
        // streamed and the rest are probed live, never materialised (C's lazy
        // intersection ordered by cardinality).
        let shapes = match self.input_shapes(db, keys) {
            Err(()) => return wrong(),
            Ok(shapes) => shapes,
        };
        // An empty input (missing key) short-circuits, like C's `empty > 0`.
        if shapes.iter().any(Option::is_none) {
            if let Some(dstkey) = dst {
                let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
                if self.db_delete(db, dstkey, allow_async) {
                    self.signal_modified_key(db, dstkey);
                    self.notify_keyspace_event(notify::DEL, dstkey, db);
                    self.rdb_changes_since_last_save += 1;
                    // Port of valkey-9.1.2 t_set.c:sinterGenericCommand: C's
                    // `server.dirty++` propagates the original command, so
                    // replicas/AOF delete the destination too.
                    let dst = dstkey.to_vec();
                    let keys = keys.to_vec();
                    self.propagate_uncounted(move || {
                        let mut argv = Vec::with_capacity(keys.len() + 2);
                        argv.push(b"SINTERSTORE".to_vec());
                        argv.push(dst);
                        argv.extend(keys);
                        argv
                    });
                }
                return integer(0);
            } else if cardinality_only {
                return integer(0);
            } else {
                return b"*0\r\n".to_vec();
            }
        }
        // Sort smallest first (C's `qsortCompareSetsByCardinality`); the
        // smallest input is streamed below and the rest are probed live, so
        // only it is materialised. Inputs identical to the first are skipped
        // by key equality below (C compares `robj` pointers).
        let mut order: Vec<usize> = (0..shapes.len()).collect();
        order.sort_by_key(|&i| shapes[i].expect("no miss").1);
        let first_idx = order[0];
        let first_key = &keys[first_idx];
        let (first_enc, _) = shapes[first_idx].expect("no miss");
        let first_is_ht = first_enc == keyspace::Encoding::Hashtable;
        // The smallest input, loaded once (C iterates `sets[0]`); every other
        // input stays on its live table and is probed per candidate.
        let first = match self.set_read(db, first_key, false, false, |s| s.loaded()) {
            Err(()) => return wrong(),
            Ok(None) => LoadedSet {
                encoding: first_enc,
                items: Vec::new(),
            },
            Ok(Some(loaded)) => loaded,
        };
        let mut result: Vec<SetItem> = Vec::new();
        let mut only_integers = true;
        'outer: for item in &first.items {
            for &i in &order[1..] {
                if keys[i].as_slice() == first_key {
                    continue;
                }
                match self.is_member_of(db, &keys[i], item) {
                    Err(()) => return wrong(),
                    Ok(false) => continue 'outer,
                    Ok(true) => {}
                }
            }
            if cardinality_only {
                result.push(item.clone());
                if limit != 0 && result.len() as u64 >= limit {
                    break;
                }
            } else if dst.is_none() {
                result.push(item.clone());
            } else {
                // port of valkey-9.1.2 t_set.c:sinterGenericCommand (STORE add):
                // integers stay integers; a hashtable-sourced numeric string
                // becomes an integer, anything else clears `only_integers`.
                match item {
                    SetItem::Int(n) => result.push(SetItem::Int(*n)),
                    SetItem::Str(s) if only_integers && first_is_ht && string2ll(s).is_some() => {
                        result.push(SetItem::Int(string2ll(s).expect("checked")));
                    }
                    SetItem::Str(s) => {
                        only_integers = false;
                        result.push(SetItem::Str(s.clone()));
                    }
                }
            }
        }
        if cardinality_only {
            return integer(result.len() as i64);
        }
        if dst.is_none() {
            // Non-store replies emit the candidates (C iterates the first set).
            let mut out = Vec::new();
            array_header(&mut out, result.len());
            for item in &result {
                bulk_into(&mut out, &item.bytes());
            }
            return out;
        }
        // STORE path: install the result under `dst`.
        let dstkey = dst.expect("store");
        if result.is_empty() {
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            if self.db_delete(db, dstkey, allow_async) {
                self.rdb_changes_since_last_save += 1;
                self.signal_modified_key(db, dstkey);
                self.notify_keyspace_event(notify::DEL, dstkey, db);
                // As above: the delete dirtied the key, so the original
                // SINTERSTORE propagates (replicas/AOF drop the destination).
                let dst = dstkey.to_vec();
                let keys = keys.to_vec();
                self.propagate_uncounted(move || {
                    let mut argv = Vec::with_capacity(keys.len() + 2);
                    argv.push(b"SINTERSTORE".to_vec());
                    argv.push(dst);
                    argv.extend(keys);
                    argv
                });
            }
            return integer(0);
        }
        if only_integers {
            result.sort_by_key(|m| match m {
                SetItem::Int(n) => *n,
                SetItem::Str(_) => i64::MAX,
            });
        }
        let existed = self.store.db(db).unwrap().key_type(dstkey).is_some();
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_delete(db, dstkey, allow_async);
        // The result encoding follows C's `dstset` choice (intset when the
        // smallest input is an intset, listpack sized like it, else listpack):
        // `SetWrite::add` converts on overflow exactly like `setTypeAddAux`.
        let mut w = match first.encoding {
            keyspace::Encoding::Intset => self.store.db(db).unwrap().set_create_intset(dstkey),
            _ => self.store.db(db).unwrap().set_create_listpack(dstkey),
        };
        for item in &result {
            match item {
                SetItem::Int(n) => {
                    w.add_int(*n);
                }
                SetItem::Str(s) => {
                    w.add(s);
                }
            }
        }
        if only_integers {
            w.maybe_convert_to_intset();
        }
        let size = w.len();
        drop(w);
        self.forget_fixture(db, dstkey);
        if !existed {
            self.signal_key_as_ready(db, dstkey);
            self.notify_keyspace_event(NEW, dstkey, db);
        }
        self.signal_modified_key(db, dstkey);
        self.notify_keyspace_event(SINTERSTORE, dstkey, db);
        self.rdb_changes_since_last_save += 1;
        self.propagate_uncounted(|| {
            let mut argv = Vec::with_capacity(keys.len() + 2);
            argv.push(b"SINTERSTORE".to_vec());
            argv.push(dstkey.to_vec());
            argv.extend(keys.iter().cloned());
            argv
        });
        integer(size as i64)
    }

    // port of valkey-9.1.2 t_set.c:sinterCommand (+ SMEMBERS, which is SINTER
    // over one key: commands/smembers.json maps SMEMBERS to sinterCommand)
    pub(super) fn set_inter(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2 {
            return arity(n);
        }
        self.sinter_generic(db, &a[1..], None, false, 0)
    }

    // port of valkey-9.1.2 t_set.c:sinterCardCommand
    pub(super) fn set_inter_card(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        let numkeys = match string2ll(&a[1]) {
            Some(v) if v >= 1 => v as usize,
            _ => return err(b"ERR numkeys should be greater than 0"),
        };
        if numkeys > a.len() - 2 {
            return err(b"ERR Number of keys can't be greater than number of args");
        }
        let mut limit = 0u64;
        let mut j = 2 + numkeys;
        while j < a.len() {
            let more = a.len() - j >= 2;
            if eq(&a[j], b"limit") && more {
                j += 1;
                match string2ll(&a[j]) {
                    Some(v) if v >= 0 => limit = v as u64,
                    _ => return err(b"ERR LIMIT can't be negative"),
                }
                j += 1;
            } else {
                return syntax();
            }
        }
        self.sinter_generic(db, &a[2..2 + numkeys], None, true, limit)
    }

    // port of valkey-9.1.2 t_set.c:sinterstoreCommand
    pub(super) fn set_inter_store(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        self.sinter_generic(db, &a[2..], Some(&a[1]), false, 0)
    }

    // port of valkey-9.1.2 t_set.c:sunionDiffGenericCommand (SET_OP_UNION = 0,
    // SET_OP_DIFF = 1)
    fn union_diff_generic(
        &mut self,
        db: u32,
        keys: &[Vec<u8>],
        dst: Option<&[u8]>,
        op_diff: bool,
    ) -> Vec<u8> {
        // Every input is looked up once for its shape (C's `lookupKeyRead`
        // loop); members stream input by input below, so only one input is
        // ever materialised at a time — never every input at once.
        let shapes = match self.input_shapes(db, keys) {
            Err(()) => return wrong(),
            Ok(shapes) => shapes,
        };
        // C's `dstset_encoding`: intset unless a listpack/hashtable input exists
        // (and this is not a store: stores always start intset).
        let mut dst_is_intset = true;
        if dst.is_none() {
            for s in shapes.iter().flatten() {
                if s.0 != keyspace::Encoding::Intset {
                    dst_is_intset = false;
                    break;
                }
            }
        }
        // C's `sameset`: an input after the first identical to the first.
        let sameset = keys.len() > 1 && keys[1..].iter().any(|k| k == &keys[0]);
        // C's DIFF algorithm choice.
        let mut diff_algo = 1;
        if op_diff && shapes[0].is_some() && !sameset {
            let mut algo_one_work = 0usize;
            let mut algo_two_work = 0usize;
            for s in shapes.iter().flatten() {
                algo_one_work += shapes[0].expect("checked").1;
                algo_two_work += s.1;
            }
            algo_one_work /= 2;
            diff_algo = if algo_one_work <= algo_two_work { 1 } else { 2 };
        }
        // Collect the result members (with kinds, for the encoding choice).
        let mut result: Vec<SetItem> = Vec::new();
        if !op_diff {
            // UNION: every member of every present set, streamed one input at
            // a time; first-seen wins (byte dedup matches C's temp set).
            use std::collections::HashSet;
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            for key in keys {
                let (now, loading) = (self.now_ms, self.loading);
                if self
                    .store
                    .db(db)
                    .unwrap()
                    .set_for_each(
                        key,
                        |t| !loading && expiry::is_due(t, now),
                        |m| {
                            if seen.insert(m.bytes()) {
                                result.push(SetItem::from(m));
                            }
                        },
                    )
                    .is_err()
                {
                    return wrong();
                }
            }
        } else if sameset {
            // An input repeats the first: the difference is empty.
        } else if shapes[0].is_none() {
            // A missing first set differences to nothing.
        } else if diff_algo == 1 {
            // DIFF algorithm 1: keep first-set members absent from all others.
            // C probes the others in decreasing size order; only the first
            // input is materialised, the rest are probed live.
            let mut others: Vec<usize> = (1..keys.len()).collect();
            others.sort_by_key(|&i| std::cmp::Reverse(shapes[i].map_or(0, |s| s.1)));
            let first = match self.set_read(db, &keys[0], false, false, |s| s.loaded()) {
                Err(()) => return wrong(),
                Ok(None) => LoadedSet {
                    encoding: keyspace::Encoding::Listpack,
                    items: Vec::new(),
                },
                Ok(Some(loaded)) => loaded,
            };
            'outer: for m in &first.items {
                // C's inner loop (`sets[j] == sets[0]` breaks, a missing input
                // is skipped, any hit drops the member).
                for &j in &others {
                    if shapes[j].is_none() {
                        continue;
                    }
                    if keys[j] == keys[0] {
                        continue 'outer;
                    }
                    match self.is_member_of(db, &keys[j], m) {
                        Err(()) => return wrong(),
                        Ok(true) => continue 'outer,
                        Ok(false) => {}
                    }
                }
                result.push(m.clone());
            }
        } else {
            // DIFF algorithm 2: add the first set, remove the rest (streamed
            // one input at a time, with early exit when nothing is live).
            use std::collections::HashSet;
            let first = match self.set_read(db, &keys[0], false, false, |s| s.loaded()) {
                Err(()) => return wrong(),
                Ok(None) => LoadedSet {
                    encoding: keyspace::Encoding::Listpack,
                    items: Vec::new(),
                },
                Ok(Some(loaded)) => loaded,
            };
            let mut kept: Vec<SetItem> = Vec::new();
            let mut live: HashSet<Vec<u8>> = HashSet::new();
            for m in &first.items {
                if live.insert(m.bytes()) {
                    kept.push(m.clone());
                }
            }
            for key in &keys[1..] {
                if live.is_empty() {
                    break;
                }
                let (now, loading) = (self.now_ms, self.loading);
                if self
                    .store
                    .db(db)
                    .unwrap()
                    .set_for_each(
                        key,
                        |t| !loading && expiry::is_due(t, now),
                        |m| {
                            live.remove(&m.bytes());
                        },
                    )
                    .is_err()
                {
                    return wrong();
                }
            }
            kept.retain(|m| live.contains(&m.bytes()));
            result = kept;
        }
        let cardinality = result.len();
        if dst.is_none() {
            // Non-store replies: integers were collected as ints; C iterates
            // the built set (intset sorted, listpack insertion, hashtable
            // bucket order). Hashtable bucket order is unspecified, so emit
            // insertion order for those; sort numerically for intset results.
            if dst_is_intset {
                result.sort_by_key(|m| match m {
                    SetItem::Int(n) => *n,
                    SetItem::Str(s) => string2ll(s).unwrap_or(i64::MAX),
                });
            }
            let mut out = Vec::new();
            array_header(&mut out, cardinality);
            for m in &result {
                bulk_into(&mut out, &m.bytes());
            }
            return out;
        }
        // STORE path.
        let dstkey = dst.expect("store");
        let event = if op_diff { SDIFFSTORE } else { SUNIONSTORE };
        if result.is_empty() {
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            if self.db_delete(db, dstkey, allow_async) {
                self.rdb_changes_since_last_save += 1;
                self.signal_modified_key(db, dstkey);
                self.notify_keyspace_event(notify::DEL, dstkey, db);
                // As in `sinter_generic`: the delete dirtied the key, so the
                // original STORE command propagates (replicas/AOF drop dst).
                let dst = dstkey.to_vec();
                let keys = keys.to_vec();
                let verb: &[u8] = if op_diff {
                    b"SDIFFSTORE"
                } else {
                    b"SUNIONSTORE"
                };
                let verb = verb.to_vec();
                self.propagate_uncounted(move || {
                    let mut argv = Vec::with_capacity(keys.len() + 2);
                    argv.push(verb);
                    argv.push(dst);
                    argv.extend(keys);
                    argv
                });
            }
            return integer(0);
        }
        let existed = self.store.db(db).unwrap().key_type(dstkey).is_some();
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_delete(db, dstkey, allow_async);
        // C starts the store set as intset, or as a plain hashtable when
        // `dstset_encoding` is hashtable: `SetWrite::add` converts on overflow
        // exactly like `setTypeAddAux`. Stores always start intset here (the
        // hashtable-start choice above only applies to non-store replies), so
        // there is no hashtable-start arm.
        let verb: &[u8] = if op_diff {
            b"SDIFFSTORE"
        } else {
            b"SUNIONSTORE"
        };
        debug_assert!(dst_is_intset, "stores always start intset");
        let mut w = self.store.db(db).unwrap().set_create_intset(dstkey);
        for m in &result {
            match m {
                SetItem::Int(n) => {
                    w.add_int(*n);
                }
                SetItem::Str(s) => {
                    w.add(s);
                }
            }
        }
        let size = w.len();
        drop(w);
        self.finish_store(db, dstkey, existed, event, keys, verb, size)
    }

    /// The tail shared by the STORE commands: fixture bookkeeping, NEW on
    /// create, signal, notify, dirty and propagation of the original command.
    #[allow(clippy::too_many_arguments)]
    fn finish_store(
        &mut self,
        db: u32,
        dstkey: &[u8],
        existed: bool,
        event: Event,
        keys: &[Vec<u8>],
        verb: &[u8],
        size: usize,
    ) -> Vec<u8> {
        self.forget_fixture(db, dstkey);
        if !existed {
            self.signal_key_as_ready(db, dstkey);
            self.notify_keyspace_event(NEW, dstkey, db);
        }
        self.signal_modified_key(db, dstkey);
        self.notify_keyspace_event(event, dstkey, db);
        self.rdb_changes_since_last_save += 1;
        let verb = verb.to_vec();
        let dst = dstkey.to_vec();
        let keys = keys.to_vec();
        self.propagate_uncounted(move || {
            let mut argv = Vec::with_capacity(keys.len() + 2);
            argv.push(verb);
            argv.push(dst);
            argv.extend(keys);
            argv
        });
        integer(size as i64)
    }

    // port of valkey-9.1.2 t_set.c:sunionCommand
    pub(super) fn set_union(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2 {
            return arity(n);
        }
        self.union_diff_generic(db, &a[1..], None, false)
    }

    // port of valkey-9.1.2 t_set.c:sunionstoreCommand
    pub(super) fn set_union_store(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        self.union_diff_generic(db, &a[2..], Some(&a[1]), false)
    }

    // port of valkey-9.1.2 t_set.c:sdiffCommand
    pub(super) fn set_diff(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2 {
            return arity(n);
        }
        self.union_diff_generic(db, &a[1..], None, true)
    }

    // port of valkey-9.1.2 t_set.c:sdiffstoreCommand
    pub(super) fn set_diff_store(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 3 {
            return arity(n);
        }
        self.union_diff_generic(db, &a[2..], Some(&a[1]), true)
    }

    // port of valkey-9.1.2 t_set.c:sscanCommand + db.c:scanGenericCommandWithOptions
    pub(super) fn set_scan(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("sscan");
        }
        let Some(cursor) = string2ull(&a[2]) else {
            return err(b"ERR invalid cursor");
        };
        // port of valkey-9.1.2 t_set.c:sscanCommand: the cursor is parsed, then
        // the key is looked up, and only then are the options parsed. So a
        // missing key answers an empty scan even with trailing options, and a
        // wrong type beats a bad option.
        let reply = self.set_read(db, &a[1], true, true, |s| {
            let pattern: Vec<u8> = b"*".to_vec();
            let mut pattern = pattern;
            let mut count = 10usize;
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
                    // Port of valkey-9.1.2 db.c:parseScanOptionsOrReply
                    // (`COUNT < 1` is a syntax error there too); `n` fits in
                    // `usize` on 64-bit, as C's `(unsigned long)count`.
                    count = n as usize;
                    i += 2;
                } else if eq(&a[i], b"match") && more {
                    pattern = a[i + 1].clone();
                    i += 2;
                } else {
                    return syntax();
                }
            }
            let use_pattern = !(pattern.len() == 1 && pattern[0] == b'*');
            let mut items: Vec<u8> = Vec::new();
            let mut n = 0usize;
            let mut next = 0u64;
            match s.encoding() {
                keyspace::Encoding::Intset | keyspace::Encoding::Listpack => {
                    // Small sets reply with everything in a single call.
                    s.for_each(|m| {
                        let bytes = m.bytes();
                        if use_pattern && !glob(&pattern, &bytes) {
                            return;
                        }
                        bulk_into(&mut items, &bytes);
                        n += 1;
                    });
                }
                keyspace::Encoding::Hashtable => {
                    // port of valkey-9.1.2 db.c:scanGenericCommandWithOptions
                    // (OBJ_SET): up to `count` sampled entries per call, over at
                    // most `count * 10 + 1` pages.
                    let mut maxiterations = count.saturating_mul(10);
                    let mut sampled = 0;
                    let mut cur = cursor as usize;
                    while let Some((next_cursor, page)) = s.scan_page(cur) {
                        cur = next_cursor as usize;
                        for ele in &page {
                            sampled += 1;
                            if use_pattern && !glob(&pattern, ele) {
                                continue;
                            }
                            bulk_into(&mut items, ele);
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
            bulk_into(&mut out, next.to_string().as_bytes());
            out.extend_from_slice(format!("*{}\r\n", n).as_bytes());
            out.extend_from_slice(&items);
            out
        });
        match reply {
            Err(()) => wrong(),
            // port of valkey-9.1.2 t_set.c:sscanCommand (missing key: empty scan)
            Ok(None) => b"*2\r\n$1\r\n0\r\n*0\r\n".to_vec(),
            Ok(Some(reply)) => reply,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::tests::{client, run};

    fn sadd(server: &mut Server, c: &mut Client, parts: &[&[u8]]) -> Vec<u8> {
        run(server, c, parts)
    }

    #[test]
    fn sadd_picks_encodings_and_dedups() {
        let mut s = Server::new();
        let mut c = client();
        // Integers start an intset.
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"i", b"3", b"1", b"2"]),
            b":3\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"i"]),
            b"$6\r\nintset\r\n"
        );
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"i", b"2", b"1"]),
            b":0\r\n"
        );
        // A non-integer converts intset(3) to listpack.
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"i", b"x"]), b":1\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"i"]),
            b"$8\r\nlistpack\r\n"
        );
        // SMEMBERS shows all four.
        let got = run(&mut s, &mut c, &[b"SMEMBERS", b"i"]);
        assert!(got.starts_with(b"*4\r\n"), "{got:?}");
        // Strings start a listpack.
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"s", b"b", b"a"]),
            b":2\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"s"]),
            b"$8\r\nlistpack\r\n"
        );
        // An over-long member converts to a hashtable.
        let big = vec![b'x'; 65];
        assert_eq!(run(&mut s, &mut c, &[b"SADD", b"s", &big]), b":1\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"s"]),
            b"$9\r\nhashtable\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"TYPE", b"s"]), b"+set\r\n");
        // Wrong type and arity.
        assert_eq!(run(&mut s, &mut c, &[b"SADD", b"s", b"y", b"z"]), b":2\r\n");
        s.store.db(0).unwrap().set(b"str", b"v", None);
        assert_eq!(run(&mut s, &mut c, &[b"SADD", b"str", b"v"]), wrong());
        assert_eq!(run(&mut s, &mut c, &[b"SADD", b"only"]), arity("sadd"));
    }

    #[test]
    fn srem_empties_deletes_and_notifies() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(run(&mut s, &mut c, &[b"SREM", b"missing", b"a"]), b":0\r\n");
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"k", b"a", b"b"]),
            b":2\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"SREM", b"k", b"nope"]), b":0\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"SREM", b"k", b"a", b"b"]), b":2\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"k"]), b":0\r\n");
        // The last SREM propagated, and the emptying DEL too.
        assert!(s.propagated.iter().any(|p| p[0] == b"SREM"));
        s.store.db(0).unwrap().set(b"str", b"v", None);
        assert_eq!(run(&mut s, &mut c, &[b"SREM", b"str", b"v"]), wrong());
    }

    #[test]
    fn smove_moves_and_same_key_is_membership() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            run(&mut s, &mut c, &[b"SMOVE", b"a", b"b", b"x"]),
            b":0\r\n"
        );
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"a", b"x", b"y"]),
            b":2\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SMOVE", b"a", b"b", b"x"]),
            b":1\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"SISMEMBER", b"a", b"x"]), b":0\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"SISMEMBER", b"b", b"x"]), b":1\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"SMOVE", b"a", b"a", b"y"]),
            b":1\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SMOVE", b"a", b"a", b"z"]),
            b":0\r\n"
        );
        // Moving the last member deletes the source.
        assert_eq!(
            run(&mut s, &mut c, &[b"SMOVE", b"a", b"b", b"y"]),
            b":1\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"a"]), b":0\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"SMOVE", b"a", b"b"]), arity("smove"));
    }

    #[test]
    fn membership_and_card() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"missing"]), b":0\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"SISMEMBER", b"missing", b"a"]),
            b":0\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SMISMEMBER", b"missing", b"a", b"b"]),
            b"*2\r\n:0\r\n:0\r\n"
        );
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"k", b"a", b"1"]),
            b":2\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"k"]), b":2\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"SISMEMBER", b"k", b"1"]), b":1\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"SMISMEMBER", b"k", b"a", b"no", b"1"]),
            b"*3\r\n:1\r\n:0\r\n:1\r\n"
        );
        s.store.db(0).unwrap().set(b"str", b"v", None);
        assert_eq!(run(&mut s, &mut c, &[b"SISMEMBER", b"str", b"v"]), wrong());
        assert_eq!(run(&mut s, &mut c, &[b"SMISMEMBER", b"str", b"v"]), wrong());
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"str"]), wrong());
    }

    #[test]
    fn spop_single_and_count_propagate_as_srem() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(run(&mut s, &mut c, &[b"SPOP", b"missing"]), b"$-1\r\n");
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"k", b"only"]), b":1\r\n");
        s.propagated.clear();
        assert_eq!(run(&mut s, &mut c, &[b"SPOP", b"k"]), b"$4\r\nonly\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"k"]), b":0\r\n");
        // Single SPOP propagates one SREM.
        assert_eq!(
            s.propagated.last().unwrap(),
            &vec![b"SREM".to_vec(), b"k".to_vec(), b"only".to_vec()]
        );
        // Count form: all members, key deleted, DEL propagated.
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"j", b"a", b"b", b"c"]),
            b":3\r\n"
        );
        s.propagated.clear();
        let out = run(&mut s, &mut c, &[b"SPOP", b"j", b"5"]);
        assert!(out.starts_with(b"*3\r\n"), "{out:?}");
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"j"]), b":0\r\n");
        assert!(
            s.propagated
                .iter()
                .any(|p| p[0] == b"DEL" || p[0] == b"UNLINK")
        );
        // Count form: partial, SREM batches propagated, original SPOP not.
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"p", b"1", b"2", b"3", b"4"]),
            b":4\r\n"
        );
        s.propagated.clear();
        let out = run(&mut s, &mut c, &[b"SPOP", b"p", b"2"]);
        assert!(out.starts_with(b"*2\r\n"), "{out:?}");
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"p"]), b":2\r\n");
        assert!(s.propagated.iter().all(|p| p[0] == b"SREM"));
        assert_eq!(run(&mut s, &mut c, &[b"SPOP", b"p", b"0"]), b"*0\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"SPOP", b"p", b"-1"]),
            err(b"ERR value is out of range, must be positive")
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SPOP", b"p", b"nan"]),
            err(b"ERR value is not an integer or out of range")
        );
    }

    #[test]
    fn spop_count_case_3_rebuilds_and_converts_down() {
        let mut s = Server::new();
        let mut c = client();
        // 200 short string members force a hashtable encoding. SPOP 180
        // leaves 20 survivors (`20 * 5 <= 180`): C's case 3 rebuilds them
        // into a fresh listpack, keeping the TTL.
        for i in 0..200 {
            let m = format!("m{i:03}");
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"h", m.as_bytes()]),
                b":1\r\n"
            );
        }
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"h"]),
            b"$9\r\nhashtable\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXPIRE", b"h", b"100"]), b":1\r\n");
        s.propagated.clear();
        let out = run(&mut s, &mut c, &[b"SPOP", b"h", b"180"]);
        assert!(out.starts_with(b"*180\r\n"), "{out:?}");
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"h"]), b":20\r\n");
        // The survivors converted back down, exactly like C's rebuild.
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"h"]),
            b"$8\r\nlistpack\r\n"
        );
        // The TTL survives the swap (`dbReplaceValue` keeps the entry).
        assert_eq!(run(&mut s, &mut c, &[b"TTL", b"h"]), b":100\r\n");
        // The popped members propagate as SREMs, never as SPOP.
        assert!(s.propagated.iter().all(|p| p[0] == b"SREM"));
        assert_eq!(s.propagated.iter().map(|p| p.len() - 2).sum::<usize>(), 180);
        // An intset source rebuilds into an intset.
        let mut args = vec![b"SADD".as_slice(), b"i"];
        let owned: Vec<Vec<u8>> = (1..=200).map(|i| i.to_string().into_bytes()).collect();
        let refs: Vec<&[u8]> = owned.iter().map(|v| v.as_slice()).collect();
        args.extend(refs);
        assert_eq!(sadd(&mut s, &mut c, &args), b":200\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"i"]),
            b"$6\r\nintset\r\n"
        );
        let out = run(&mut s, &mut c, &[b"SPOP", b"i", b"190"]);
        assert!(out.starts_with(b"*190\r\n"), "{out:?}");
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"i"]), b":10\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"i"]),
            b"$6\r\nintset\r\n"
        );
    }

    #[test]
    fn sinter_probes_live_inputs_instead_of_copying_them() {
        let mut s = Server::new();
        let mut c = client();
        // Two disjoint 1000-member hashtable sets: SINTER must stream the
        // smallest and probe the other live (one probe per candidate), not
        // copy both inputs and scan the copies.
        for i in 0..1000 {
            let a = format!("a{i:04}");
            let b = format!("b{i:04}");
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"x", a.as_bytes()]),
                b":1\r\n"
            );
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"y", b.as_bytes()]),
                b":1\r\n"
            );
        }
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"x"]),
            b"$9\r\nhashtable\r\n"
        );
        let before = s.store.db(0).unwrap().set_probe_count();
        assert_eq!(run(&mut s, &mut c, &[b"SINTER", b"x", b"y"]), b"*0\r\n");
        // Every candidate of the smallest input probes the other input once
        // and misses: exactly 1000 live probes, zero copied inputs.
        assert_eq!(s.store.db(0).unwrap().set_probe_count() - before, 1000);
        let before = s.store.db(0).unwrap().set_probe_count();
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERCARD", b"2", b"x", b"y"]),
            b":0\r\n"
        );
        assert_eq!(s.store.db(0).unwrap().set_probe_count() - before, 1000);
        // Identical inputs with LIMIT 1: the first probe hits and the count
        // stops early (C's `limit && cardinality >= limit` break) instead of
        // loading everything first.
        for i in 0..500 {
            let m = format!("m{i:04}");
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"p", m.as_bytes()]),
                b":1\r\n"
            );
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"q", m.as_bytes()]),
                b":1\r\n"
            );
        }
        let before = s.store.db(0).unwrap().set_probe_count();
        assert_eq!(
            run(
                &mut s,
                &mut c,
                &[b"SINTERCARD", b"2", b"p", b"q", b"LIMIT", b"1"]
            ),
            b":1\r\n"
        );
        assert_eq!(s.store.db(0).unwrap().set_probe_count() - before, 1);
    }

    #[test]
    fn srandmember_cases() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            run(&mut s, &mut c, &[b"SRANDMEMBER", b"missing"]),
            b"$-1\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SRANDMEMBER", b"missing", b"3"]),
            b"*0\r\n"
        );
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"k", b"a", b"b", b"c"]),
            b":3\r\n"
        );
        // Single draw is a member.
        let one = run(&mut s, &mut c, &[b"SRANDMEMBER", b"k"]);
        assert!(one == b"$1\r\na\r\n" || one == b"$1\r\nb\r\n" || one == b"$1\r\nc\r\n");
        // Count >= size returns the whole set.
        let all = run(&mut s, &mut c, &[b"SRANDMEMBER", b"k", b"9"]);
        assert!(all.starts_with(b"*3\r\n"), "{all:?}");
        // Zero count.
        assert_eq!(
            run(&mut s, &mut c, &[b"SRANDMEMBER", b"k", b"0"]),
            b"*0\r\n"
        );
        // Negative count: draws with replacement.
        let rep = run(&mut s, &mut c, &[b"SRANDMEMBER", b"k", b"-4"]);
        assert!(rep.starts_with(b"*4\r\n"), "{rep:?}");
        // Unique sample.
        let two = run(&mut s, &mut c, &[b"SRANDMEMBER", b"k", b"2"]);
        assert!(two.starts_with(b"*2\r\n"), "{two:?}");
        // Bad count.
        assert_eq!(
            run(&mut s, &mut c, &[b"SRANDMEMBER", b"k", b"nan"]),
            err(b"ERR value is not an integer or out of range")
        );
    }

    fn loaded_members() -> u64 {
        keyspace::set::SET_LOADED_MEMBERS.with(|c| c.get())
    }

    fn reset_loaded_members() {
        keyspace::set::SET_LOADED_MEMBERS.with(|c| c.set(0))
    }

    #[test]
    fn srandmember_negative_count_does_not_copy_set() {
        let mut s = Server::new();
        let mut c = client();
        // 100k short members force a hashtable encoding; every member is one
        // heap copy under the old `s.loaded()` path.
        for chunk in 0..1000 {
            let owned: Vec<Vec<u8>> = (0..100)
                .map(|i| format!("m{:05}-{:03}", chunk * 100 + i, i).into_bytes())
                .collect();
            let mut args: Vec<&[u8]> = vec![b"SADD", b"big"];
            args.extend(owned.iter().map(|v| v.as_slice()));
            assert_eq!(sadd(&mut s, &mut c, &args), b":100\r\n");
        }
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"big"]),
            b"$9\r\nhashtable\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"big"]), b":100000\r\n");
        // Case 1 (with replacement): one draw copies zero members and costs
        // one keyspace hit, not one hit plus a 100k-member copy.
        reset_loaded_members();
        let hits = s.hits;
        let one = run(&mut s, &mut c, &[b"SRANDMEMBER", b"big", b"-1"]);
        assert!(one.starts_with(b"*1\r\n"), "{one:?}");
        assert_eq!(
            loaded_members(),
            0,
            "SRANDMEMBER -1 copied the set through loaded()"
        );
        assert_eq!(s.hits - hits, 1, "SRANDMEMBER -1 must cost one hit");
        // Case 1 with a larger count is still O(count).
        reset_loaded_members();
        let rep = run(&mut s, &mut c, &[b"SRANDMEMBER", b"big", b"-100"]);
        assert!(rep.starts_with(b"*100\r\n"), "{rep:?}");
        assert_eq!(
            loaded_members(),
            0,
            "SRANDMEMBER -100 copied the set through loaded()"
        );
        // Case 4 (sparse unique sample: 10*3 <= 100000) is O(count) too.
        reset_loaded_members();
        let ten = run(&mut s, &mut c, &[b"SRANDMEMBER", b"big", b"10"]);
        assert!(ten.starts_with(b"*10\r\n"), "{ten:?}");
        assert_eq!(
            loaded_members(),
            0,
            "SRANDMEMBER 10 (case 4) copied the set through loaded()"
        );
    }

    /// Build a small listpack set of `n` short members; asserts the encoding
    /// so the case selection below is the listpack one. Returns the members.
    fn make_listpack_set(s: &mut Server, c: &mut Client, name: &[u8], n: usize) -> Vec<Vec<u8>> {
        let owned: Vec<Vec<u8>> = (0..n).map(|i| format!("m{i:03}").into_bytes()).collect();
        let mut args: Vec<&[u8]> = vec![b"SADD", name];
        args.extend(owned.iter().map(|v| v.as_slice()));
        let added = run(s, c, &args);
        assert_eq!(added, format!(":{n}\r\n").as_bytes(), "{name:?} sadd");
        assert_eq!(
            run(s, c, &[b"OBJECT", b"ENCODING", name]),
            b"$8\r\nlistpack\r\n",
            "{name:?} must stay listpack"
        );
        owned
    }

    fn reply_one(reply: &[u8]) -> Vec<u8> {
        // Single-draw SRANDMEMBER answers one bulk string (never an array).
        assert_eq!(reply[0], b'$', "{reply:?}");
        let end = reply.iter().position(|&b| b == b'\n').unwrap() + 1;
        let len: usize = std::str::from_utf8(&reply[1..end - 2])
            .unwrap()
            .parse()
            .unwrap();
        let body = &reply[end..];
        assert_eq!(body.len(), len + 2, "{reply:?}");
        body[..len].to_vec()
    }

    fn reply_members(reply: &[u8]) -> Vec<Vec<u8>> {
        // Minimal RESP array-of-bulk-strings parser for test replies.
        let mut out = Vec::new();
        let mut p = reply;
        assert_eq!(p[0], b'*');
        let end = p.iter().position(|&b| b == b'\n').unwrap() + 1;
        let n: usize = std::str::from_utf8(&p[1..end - 2])
            .unwrap()
            .parse()
            .unwrap();
        p = &p[end..];
        for _ in 0..n {
            assert_eq!(p[0], b'$');
            let end = p.iter().position(|&b| b == b'\n').unwrap() + 1;
            let len: usize = std::str::from_utf8(&p[1..end - 2])
                .unwrap()
                .parse()
                .unwrap();
            p = &p[end..];
            out.push(p[..len].to_vec());
            p = &p[len + 2..];
        }
        assert!(p.is_empty(), "{reply:?}");
        out
    }

    #[test]
    fn srandmember_listpack_case1_is_ocount_without_copy() {
        // M1/M3: listpack case 1 (negative count) must not copy the set and
        // must return `count` members with replacement.
        let mut s = Server::new();
        let mut c = client();
        let owned = make_listpack_set(&mut s, &mut c, b"lp", 100);
        reset_loaded_members();
        let hits = s.hits;
        let rep = run(&mut s, &mut c, &[b"SRANDMEMBER", b"lp", b"-10"]);
        let got = reply_members(&rep);
        assert_eq!(got.len(), 10, "{rep:?}");
        assert!(got.iter().all(|m| owned.contains(m)), "{rep:?}");
        assert_eq!(loaded_members(), 0, "listpack case 1 copied the set");
        assert_eq!(s.hits - hits, 1, "must cost one hit");
        // Single draw (no count): one member as a bulk string, no copy.
        reset_loaded_members();
        let one = run(&mut s, &mut c, &[b"SRANDMEMBER", b"lp"]);
        let got = reply_one(&one);
        assert!(owned.contains(&got), "{one:?}");
        assert_eq!(loaded_members(), 0);
        // Zero count: empty array, one lookup, nothing copied.
        reset_loaded_members();
        assert_eq!(
            run(&mut s, &mut c, &[b"SRANDMEMBER", b"lp", b"0"]),
            b"*0\r\n"
        );
        assert_eq!(loaded_members(), 0);
        // Case 2 (count >= size): the whole set.
        let all = run(&mut s, &mut c, &[b"SRANDMEMBER", b"lp", b"200"]);
        assert_eq!(reply_members(&all).len(), 100, "{all:?}");
        // Case 2.5 (listpack unique sample): `count` distinct members.
        let some = run(&mut s, &mut c, &[b"SRANDMEMBER", b"lp", b"7"]);
        let mut got = reply_members(&some);
        assert_eq!(got.len(), 7, "{some:?}");
        got.sort_unstable();
        got.dedup();
        assert_eq!(got.len(), 7, "case 2.5 must be distinct: {some:?}");
        assert!(got.iter().all(|m| owned.contains(m)), "{some:?}");
        // Missing key and wrong type behave like C.
        assert_eq!(
            run(&mut s, &mut c, &[b"SRANDMEMBER", b"nope", b"-3"]),
            b"*0\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"SET", b"str", b"v"]), b"+OK\r\n");
        assert!(run(&mut s, &mut c, &[b"SRANDMEMBER", b"str", b"-3"]).starts_with(b"-WRONGTYPE"));
    }

    #[test]
    fn srandmember_listpack_case1_chunks() {
        // M-E: a negative count past SRANDMEMBER_RANDOM_SAMPLE_LIMIT draws
        // in chunks: the reply holds `count` members with replacement while
        // the auxiliary buffers never exceed one chunk.
        let mut s = Server::new();
        let mut c = client();
        let owned = make_listpack_set(&mut s, &mut c, b"lpbig", 5);
        reset_loaded_members();
        let rep = run(&mut s, &mut c, &[b"SRANDMEMBER", b"lpbig", b"-2500"]);
        let got = reply_members(&rep);
        assert_eq!(got.len(), 2500, "chunked case 1 must return count members");
        assert!(got.iter().all(|m| owned.contains(m)), "members with replacement");
        assert_eq!(loaded_members(), 0, "chunked case 1 copied the set");
        // A huge negative count stays bounded (auxiliary buffers are one
        // chunk; only the reply itself grows, like C).
        let rep = run(&mut s, &mut c, &[b"SRANDMEMBER", b"lpbig", b"-100000"]);
        let got = reply_members(&rep);
        assert_eq!(got.len(), 100000);
        assert!(got.iter().all(|m| owned.contains(m)));
        assert_eq!(loaded_members(), 0);
    }

    #[test]
    fn srandmember_intset_cases_without_copy() {
        // M3: intset coverage — case 1 draws are O(1) with no copy.
        let mut s = Server::new();
        let mut c = client();
        let mut args: Vec<&[u8]> = vec![b"SADD", b"ints"];
        let owned: Vec<Vec<u8>> = (1..=50).map(|i| i.to_string().into_bytes()).collect();
        args.extend(owned.iter().map(|v| v.as_slice()));
        assert_eq!(run(&mut s, &mut c, &args), b":50\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"ints"]),
            b"$6\r\nintset\r\n"
        );
        reset_loaded_members();
        let rep = run(&mut s, &mut c, &[b"SRANDMEMBER", b"ints", b"-5"]);
        let got = reply_members(&rep);
        assert_eq!(got.len(), 5, "{rep:?}");
        assert!(got.iter().all(|m| owned.contains(m)), "{rep:?}");
        assert_eq!(loaded_members(), 0, "intset case 1 copied the set");
        let one = run(&mut s, &mut c, &[b"SRANDMEMBER", b"ints"]);
        assert!(owned.contains(&reply_one(&one)), "{one:?}");
        let all = run(&mut s, &mut c, &[b"SRANDMEMBER", b"ints", b"99"]);
        assert_eq!(reply_members(&all).len(), 50, "{all:?}");
    }

    #[test]
    fn sinter_union_diff_and_stores() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"a", b"1", b"2", b"3"]),
            b":3\r\n"
        );
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"b", b"2", b"3", b"4"]),
            b":3\r\n"
        );
        // SINTER.
        let inter = run(&mut s, &mut c, &[b"SINTER", b"a", b"b"]);
        assert!(inter.starts_with(b"*2\r\n"), "{inter:?}");
        // SMEMBERS (SINTER over one key).
        let members = run(&mut s, &mut c, &[b"SMEMBERS", b"a"]);
        assert!(members.starts_with(b"*3\r\n"), "{members:?}");
        // SUNION.
        let union = run(&mut s, &mut c, &[b"SUNION", b"a", b"b"]);
        assert!(union.starts_with(b"*4\r\n"), "{union:?}");
        // SDIFF.
        let diff = run(&mut s, &mut c, &[b"SDIFF", b"a", b"b"]);
        assert!(diff.starts_with(b"*1\r\n$1\r\n1\r\n"), "{diff:?}");
        // Missing inputs behave as empty sets.
        assert_eq!(run(&mut s, &mut c, &[b"SINTER", b"a", b"nope"]), b"*0\r\n");
        let union = run(&mut s, &mut c, &[b"SUNION", b"a", b"nope"]);
        assert!(union.starts_with(b"*3\r\n"), "{union:?}");
        assert_eq!(run(&mut s, &mut c, &[b"SDIFF", b"nope", b"a"]), b"*0\r\n");
        // SINTERCARD with and without LIMIT.
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERCARD", b"2", b"a", b"b"]),
            b":2\r\n"
        );
        assert_eq!(
            run(
                &mut s,
                &mut c,
                &[b"SINTERCARD", b"2", b"a", b"b", b"LIMIT", b"1"]
            ),
            b":1\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERCARD", b"0", b"a"]),
            err(b"ERR numkeys should be greater than 0")
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERCARD", b"3", b"a", b"b"]),
            err(b"ERR Number of keys can't be greater than number of args")
        );
        // Stores.
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERSTORE", b"dst", b"a", b"b"]),
            b":2\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"SCARD", b"dst"]), b":2\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"SUNIONSTORE", b"dst", b"a", b"b"]),
            b":4\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SDIFFSTORE", b"dst", b"a", b"b"]),
            b":1\r\n"
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SMEMBERS", b"dst"]),
            b"*1\r\n$1\r\n1\r\n"
        );
        // A store over an empty intersection deletes the destination.
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERSTORE", b"dst", b"a", b"nope"]),
            b":0\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"dst"]), b":0\r\n");
        // Wrong type aborts.
        s.store.db(0).unwrap().set(b"str", b"v", None);
        assert_eq!(run(&mut s, &mut c, &[b"SINTER", b"a", b"str"]), wrong());
        assert_eq!(run(&mut s, &mut c, &[b"SUNION", b"str"]), wrong());
    }

    #[test]
    fn empty_stores_propagate_the_original_command() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"a", b"1", b"2"]),
            b":2\r\n"
        );
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"b", b"3"]), b":1\r\n");
        // Each empty-result STORE below must propagate its original argv (like
        // C's dirty-moved `call()`), so replicas/AOF delete the destination.
        // SINTERSTORE with a missing input.
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"d1", b"x"]), b":1\r\n");
        s.propagated.clear();
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERSTORE", b"d1", b"a", b"nope"]),
            b":0\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"d1"]), b":0\r\n");
        assert_eq!(
            s.propagated.last().unwrap(),
            &vec![
                b"SINTERSTORE".to_vec(),
                b"d1".to_vec(),
                b"a".to_vec(),
                b"nope".to_vec()
            ]
        );
        // SINTERSTORE with an empty (disjoint) result.
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"d2", b"x"]), b":1\r\n");
        s.propagated.clear();
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERSTORE", b"d2", b"a", b"b"]),
            b":0\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"d2"]), b":0\r\n");
        assert_eq!(
            s.propagated.last().unwrap(),
            &vec![
                b"SINTERSTORE".to_vec(),
                b"d2".to_vec(),
                b"a".to_vec(),
                b"b".to_vec()
            ]
        );
        // SUNIONSTORE over missing inputs.
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"d3", b"x"]), b":1\r\n");
        s.propagated.clear();
        assert_eq!(
            run(&mut s, &mut c, &[b"SUNIONSTORE", b"d3", b"nope1", b"nope2"]),
            b":0\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"d3"]), b":0\r\n");
        assert_eq!(
            s.propagated.last().unwrap(),
            &vec![
                b"SUNIONSTORE".to_vec(),
                b"d3".to_vec(),
                b"nope1".to_vec(),
                b"nope2".to_vec()
            ]
        );
        // SDIFFSTORE with an empty result (first key missing).
        assert_eq!(sadd(&mut s, &mut c, &[b"SADD", b"d4", b"x"]), b":1\r\n");
        s.propagated.clear();
        assert_eq!(
            run(&mut s, &mut c, &[b"SDIFFSTORE", b"d4", b"nope", b"a"]),
            b":0\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"d4"]), b":0\r\n");
        assert_eq!(
            s.propagated.last().unwrap(),
            &vec![
                b"SDIFFSTORE".to_vec(),
                b"d4".to_vec(),
                b"nope".to_vec(),
                b"a".to_vec()
            ]
        );
        // No destination to delete, no propagation: the key never existed.
        s.propagated.clear();
        assert_eq!(
            run(&mut s, &mut c, &[b"SINTERSTORE", b"fresh", b"a", b"nope"]),
            b":0\r\n"
        );
        assert!(s.propagated.is_empty(), "{:?}", s.propagated);
    }

    #[test]
    fn sscan_pages_match_and_count() {
        let mut s = Server::new();
        let mut c = client();
        // Missing key: an empty scan.
        assert_eq!(
            run(&mut s, &mut c, &[b"SSCAN", b"missing", b"0"]),
            b"*2\r\n$1\r\n0\r\n*0\r\n".to_vec()
        );
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"k", b"a", b"b", b"c"]),
            b":3\r\n"
        );
        // Intset and listpack sets answer in one page.
        let page = run(&mut s, &mut c, &[b"SSCAN", b"k", b"0"]);
        assert!(page.starts_with(b"*2\r\n$1\r\n0\r\n*3\r\n"), "{page:?}");
        // MATCH filters.
        let page = run(&mut s, &mut c, &[b"SSCAN", b"k", b"0", b"MATCH", b"b*"]);
        assert!(page.starts_with(b"*2\r\n$1\r\n0\r\n*1\r\n"), "{page:?}");
        // Bad cursor and bad option.
        assert_eq!(
            run(&mut s, &mut c, &[b"SSCAN", b"k", b"nope"]),
            err(b"ERR invalid cursor")
        );
        assert_eq!(
            run(&mut s, &mut c, &[b"SSCAN", b"k", b"0", b"BOGUS", b"x"]),
            syntax()
        );
        // Push past the listpack limit for a hashtable scan with COUNT.
        for i in 0..200 {
            let m = format!("m{i:03}");
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"big", m.as_bytes()]),
                b":1\r\n"
            );
        }
        let mut cursor = b"0".to_vec();
        let mut seen = std::collections::HashSet::new();
        loop {
            let page = run(
                &mut s,
                &mut c,
                &[b"SSCAN", b"big", &cursor, b"COUNT", b"50"],
            );
            let text = String::from_utf8_lossy(&page).into_owned();
            let mut lines = text.lines();
            assert_eq!(lines.next(), Some("*2"));
            cursor = lines
                .next()
                .and_then(|l| l.strip_prefix('$'))
                .and_then(|_| lines.next())
                .unwrap_or("0")
                .as_bytes()
                .to_vec();
            for line in lines.skip(2).step_by(2) {
                seen.insert(line.to_string());
            }
            if cursor == b"0" {
                break;
            }
        }
        assert_eq!(seen.len(), 200);
        s.store.db(0).unwrap().set(b"str", b"v", None);
        assert_eq!(run(&mut s, &mut c, &[b"SSCAN", b"str", b"0"]), wrong());
    }

    #[test]
    fn sscan_count_bounds_hashtable_pages() {
        let mut s = Server::new();
        let mut c = client();
        // 200 members force a hashtable encoding; COUNT 1 must bound each
        // page (C's `sampled < count` stop), not return the whole set.
        for i in 0..200 {
            let m = format!("m{i:03}");
            assert_eq!(
                run(&mut s, &mut c, &[b"SADD", b"big", m.as_bytes()]),
                b":1\r\n"
            );
        }
        fn page(text: &str) -> (String, Vec<String>) {
            let mut lines = text.lines();
            assert_eq!(lines.next(), Some("*2"));
            let cursor = lines
                .next()
                .and_then(|l| l.strip_prefix('$'))
                .and_then(|_| lines.next())
                .unwrap_or("0")
                .to_string();
            let mut members = Vec::new();
            let mut lines = lines.skip(1);
            while let (Some(len), Some(member)) = (lines.next(), lines.next()) {
                assert!(len.starts_with('$'), "{len:?}");
                members.push(member.to_string());
            }
            (cursor, members)
        }
        let mut cursor = "0".to_string();
        let mut calls = 0;
        let mut seen = std::collections::HashSet::new();
        loop {
            let reply = run(
                &mut s,
                &mut c,
                &[b"SSCAN", b"big", cursor.as_bytes(), b"COUNT", b"1"],
            );
            let (next, members) = page(&String::from_utf8_lossy(&reply));
            // A COUNT 1 page is one bucket's worth of members, never the
            // whole 200-member set (before the fix COUNT parsed as
            // `usize::MAX` and the first reply held everything).
            assert!(members.len() < 200, "COUNT 1 page holds {}", members.len());
            for m in members {
                seen.insert(m);
            }
            calls += 1;
            cursor = next;
            assert!(calls < 1000, "SSCAN COUNT 1 must terminate");
            if cursor == "0" {
                break;
            }
        }
        assert!(calls > 1, "COUNT 1 must page, not finish in one call");
        assert_eq!(seen.len(), 200);
    }

    #[test]
    fn dump_restore_copy_rename_roundtrip() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(
            sadd(&mut s, &mut c, &[b"SADD", b"k", b"1", b"2", b"x"]),
            b":3\r\n"
        );
        let dump = run(&mut s, &mut c, &[b"DUMP", b"k"]);
        assert!(!dump.is_empty());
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
        let body = bulk_body(&dump).to_vec();
        assert_eq!(body[0], 20, "a listpack set dumps as SET_LISTPACK");
        assert_eq!(run(&mut s, &mut c, &[b"DEL", b"k"]), b":1\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"RESTORE", b"k", b"0", &body]),
            b"+OK\r\n"
        );
        let members = run(&mut s, &mut c, &[b"SMEMBERS", b"k"]);
        assert!(members.starts_with(b"*3\r\n"), "{members:?}");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"k"]),
            b"$8\r\nlistpack\r\n"
        );
        // COPY keeps the encoding; RENAME/MOVE move it.
        assert_eq!(run(&mut s, &mut c, &[b"COPY", b"k", b"k2"]), b":1\r\n");
        assert_eq!(
            run(&mut s, &mut c, &[b"OBJECT", b"ENCODING", b"k2"]),
            b"$8\r\nlistpack\r\n"
        );
        assert_eq!(run(&mut s, &mut c, &[b"RENAME", b"k", b"k3"]), b"+OK\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"MOVE", b"k3", b"1"]), b":1\r\n");
        assert_eq!(run(&mut s, &mut c, &[b"EXISTS", b"k3"]), b":0\r\n");
        assert_eq!(
            s.store.db(1).unwrap().key_type(b"k3"),
            Some(keyspace::ObjType::Set)
        );
    }
}
