// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! The non-blocking list commands of `t_list.c` over the keyspace's real list type
//! (`keyspace::list`): replies, errors, keyspace events and per-key/element `dirty` counts.
//!
//! Read commands go through [`Server::list_read`], which only hands out a [`ListRef`] (the
//! quicklist's frozen API). Write commands go through [`Server::list_write`], which applies
//! the snapshot rule before the closure runs.
use super::config::NOTIFY_LIST;
use super::notify::Event;
use super::*;
use keyspace::list::{
    End, ListLookup, ListRef, ListValue, ListWrite, ListWriteLookup, MAX_ELEMENT_SIZE, Scratch,
    value_eq,
};

const LPUSH: Event = (NOTIFY_LIST, "lpush");
const RPUSH: Event = (NOTIFY_LIST, "rpush");
const LPOP: Event = (NOTIFY_LIST, "lpop");
const RPOP: Event = (NOTIFY_LIST, "rpop");
const NEW: Event = (config::NOTIFY_NEW, "new");

fn end_of(left: bool) -> End {
    if left { End::Head } else { End::Tail }
}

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

fn value_into(out: &mut Vec<u8>, v: ListValue<'_>) {
    match v {
        ListValue::Str(s) => bulk_into(out, s),
        ListValue::Int(n) => {
            let mut text = Vec::with_capacity(20);
            int_into(&mut text, n);
            bulk_into(out, &text);
        }
    }
}

fn array_header(out: &mut Vec<u8>, n: usize) {
    out.push(b'*');
    int_into(out, n as i64);
    out.extend_from_slice(b"\r\n");
}

// port of valkey-9.1.2 object.c:getRangeLongFromObjectOrReply
// port of valkey-9.1.2 object.c:getLongFromObjectOrReply
/// Parses `arg` as an integer in `min..=max`, with the error replies of Valkey: `msg` for
/// every failure when given, otherwise the standard texts.
fn range_long(arg: &[u8], min: i64, max: i64, msg: Option<&str>) -> Result<i64, Vec<u8>> {
    let Some(n) = string2ll(arg) else {
        return Err(err(msg
            .unwrap_or("ERR value is not an integer or out of range")
            .as_bytes()));
    };
    if n < min || n > max {
        return Err(match msg {
            Some(m) => err(m.as_bytes()),
            None => err(
                format!("ERR value is out of range, value must between {min} and {max}").as_bytes(),
            ),
        });
    }
    Ok(n)
}

fn long(arg: &[u8]) -> Result<i64, Vec<u8>> {
    range_long(arg, i64::MIN, i64::MAX, None)
}

// port of valkey-9.1.2 object.c:getPositiveLongFromObjectOrReply
fn positive_long(arg: &[u8], msg: Option<&str>) -> Result<i64, Vec<u8>> {
    range_long(
        arg,
        0,
        i64::MAX,
        Some(msg.unwrap_or("ERR value is out of range, must be positive")),
    )
}

// port of valkey-9.1.2 t_list.c:getListPositionFromObjectOrReply
pub(super) fn list_position(arg: &[u8]) -> Result<bool, Vec<u8>> {
    if eq(arg, b"right") {
        Ok(false)
    } else if eq(arg, b"left") {
        Ok(true)
    } else {
        Err(syntax())
    }
}

fn too_large() -> Vec<u8> {
    err(b"ERR element too large")
}

// port of valkey-9.1.2 t_list.c:addListRangeReply
/// Normalises `start`/`end` against `llen`; `None` means an empty range.
fn normalize_range(mut start: i64, mut end: i64, llen: i64) -> Option<(i64, i64)> {
    if start < 0 {
        start = llen.saturating_add(start);
    }
    if end < 0 {
        end = llen.saturating_add(end);
    }
    if start < 0 {
        start = 0;
    }
    if start > end || start >= llen {
        return None;
    }
    if end >= llen {
        end = llen - 1;
    }
    Some((start, end))
}

// port of valkey-9.1.2 t_list.c:addListRangeReply
fn range_reply(list: &ListRef<'_>, start: i64, end: i64, reverse: bool) -> Vec<u8> {
    let llen = list.len() as i64;
    let Some((start, end)) = normalize_range(start, end, llen) else {
        return b"*0\r\n".to_vec();
    };
    let rangelen = (end - start + 1) as usize;
    let from = if reverse { end } else { start };
    let mut out = Vec::with_capacity(16 + rangelen * 12);
    array_header(&mut out, rangelen);
    list.range(from, rangelen, reverse, |v| value_into(&mut out, v));
    out
}

impl Server {
    // The state a list command's lookup found.
    //
    // port of valkey-9.1.2 db.c:lookupKeyReadWithFlags (hits and misses, expiry)
    /// `lookupKeyRead` + `checkType` for a list command. `Err(())` is a wrong type,
    /// `Ok(None)` a missing key, and `Ok(Some(r))` is `f` applied to the list.
    pub(super) fn list_read<R>(
        &mut self,
        db: u32,
        key: &[u8],
        touch: bool,
        stats: bool,
        f: impl FnOnce(&ListRef<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        let mut result = None;
        let state = match database
            .lookup_list_unless_due(key, touch, |t| !loading && expiry::is_due(t, now))
        {
            ListLookup::List(list) => {
                result = Some(f(&list));
                1
            }
            ListLookup::Missing => 0,
            ListLookup::WrongType => 2,
            ListLookup::Due => 3,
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
    /// `lookupKeyWrite` + `checkType` for a list command that writes (no hit or miss
    /// statistics). `Ok(None)` is a missing key; with `create` a missing key is created as an
    /// empty listpack list first (`createListListpackObject` + `dbAdd`, which fires `new`).
    /// The closure sees the list with the snapshot rule applied.
    pub(super) fn list_write<R>(
        &mut self,
        db: u32,
        key: &[u8],
        create: bool,
        f: impl FnOnce(&mut ListWrite<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        let (now, loading) = (self.now_ms, self.loading);
        let database = self.store.db(db).unwrap();
        let mut result = None;
        let mut f = Some(f);
        let state = match database
            .lookup_list_write_unless_due(key, |t| !loading && expiry::is_due(t, now))
        {
            ListWriteLookup::List(mut list) => {
                result = Some((f.take().expect("called once"))(&mut list));
                1
            }
            ListWriteLookup::Missing => 0,
            ListWriteLookup::WrongType => 2,
            ListWriteLookup::Due => 3,
        };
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
                let mut list = self.store.db(db).unwrap().list_create(key);
                let out = (f.take().expect("called once"))(&mut list);
                drop(list);
                self.notify_keyspace_event(NEW, key, db);
                Ok(Some(out))
            }
        }
    }

    /// Whether the list command's key exists as a list, expiring it first when due:
    /// `lookupKeyWrite` without touching the value (used when the work happens later).
    fn list_exists_for_write(&mut self, db: u32, key: &[u8]) -> Result<bool, ()> {
        self.list_read(db, key, true, false, |_| ())
            .map(|r| r.is_some())
    }

    /// The reporting every list write ends with: the key is signalled, the events fire in
    /// order, `dirty` moves by the number of changed elements, and the command is propagated
    /// when something changed (`call()` propagates a command whose dirty count moved).
    fn list_changed(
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

    // port of valkey-9.1.2 t_list.c:listElementsRemoved
    /// After `count` elements were popped or removed from `key`: the pop event, the deletion
    /// of an emptied key (with `del`), the shrink conversion otherwise, and the signal.
    /// Returns the dirty count; the caller propagates.
    fn list_elements_removed(
        &mut self,
        db: u32,
        key: &[u8],
        left: bool,
        now_len: usize,
        count: u64,
    ) -> u64 {
        self.notify_keyspace_event(if left { LPOP } else { RPOP }, key, db);
        if now_len == 0 {
            self.store.db(db).unwrap().delete(key);
            self.notify_keyspace_event(notify::DEL, key, db);
        }
        self.signal_modified_key(db, key);
        self.rdb_changes_since_last_save += count;
        count
    }

    // port of valkey-9.1.2 t_list.c:pushGenericCommand
    pub(super) fn list_push(&mut self, db: u32, a: &[Vec<u8>], left: bool, xx: bool) -> Vec<u8> {
        if a[2..].iter().any(|e| e.len() >= MAX_ELEMENT_SIZE) {
            return too_large();
        }
        let add_bytes: usize = a[2..].iter().map(Vec::len).sum();
        let end = end_of(left);
        let pushed = self.list_write(db, &a[1], !xx, |w| {
            w.try_convert_growing(add_bytes, a.len() - 2);
            for e in &a[2..] {
                w.push(end, e).expect("size validated");
            }
            w.len()
        });
        match pushed {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(len)) => {
                self.list_changed(
                    db,
                    &a[1],
                    &[if left { LPUSH } else { RPUSH }],
                    (a.len() - 2) as u64,
                    || a.to_vec(),
                );
                integer(len as i64)
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:linsertCommand
    pub(super) fn list_insert(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let after = if eq(&a[2], b"after") {
            true
        } else if eq(&a[2], b"before") {
            false
        } else {
            return syntax();
        };
        // The conversion check and the pivot search are read-only; the list is made
        // writable (cloned or recorded under a snapshot) only when something changes.
        let probe = self.list_read(db, &a[1], true, false, |l| {
            (l.would_convert_growing(a[4].len(), 1), l.find(&a[3], false))
        });
        let (converts, pivot) = match probe {
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some(p)) => p,
        };
        if a[4].len() >= MAX_ELEMENT_SIZE {
            return too_large();
        }
        if !converts && pivot.is_none() {
            // Notify client of a failed insert.
            return integer(-1);
        }
        let result = self.list_write(db, &a[1], false, |w| {
            // We're not sure the value can be inserted yet, but we assume it can and convert
            // the listpack to a quicklist if necessary.
            w.try_convert_growing(a[4].len(), 1);
            if let Some(at) = pivot {
                w.insert_at(at as i64, &a[4], after)
                    .expect("size validated");
            }
            w.len()
        });
        let Ok(Some(len)) = result else {
            return integer(-1);
        };
        if pivot.is_none() {
            return integer(-1);
        }
        self.list_changed(db, &a[1], &[(NOTIFY_LIST, "linsert")], 1, || a.to_vec());
        integer(len as i64)
    }

    // port of valkey-9.1.2 t_list.c:llenCommand
    pub(super) fn list_len(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        match self.list_read(db, &a[1], true, true, |l| l.len()) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(n)) => integer(n as i64),
        }
    }

    // port of valkey-9.1.2 t_list.c:lindexCommand
    pub(super) fn list_index(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        // lookupKeyReadOrReply(null) and checkType come first; the index is parsed after.
        let reply = self.list_read(db, &a[1], true, true, |l| match long(&a[2]) {
            Err(reply) => reply,
            Ok(index) => {
                let mut scratch = Scratch::new();
                match l.get(index, &mut scratch) {
                    Some(v) => {
                        let mut out = Vec::new();
                        value_into(&mut out, v);
                        out
                    }
                    None => null(),
                }
            }
        });
        match reply {
            Err(()) => wrong(),
            Ok(None) => null(),
            Ok(Some(reply)) => reply,
        }
    }

    // port of valkey-9.1.2 t_list.c:lsetCommand
    pub(super) fn list_set(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        match self.list_exists_for_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(false) => return err(b"ERR no such key"),
            Ok(true) => {}
        }
        let index = match long(&a[2]) {
            Ok(i) => i,
            Err(reply) => return reply,
        };
        if a[3].len() >= MAX_ELEMENT_SIZE {
            return too_large();
        }
        // Whether the index is in range is decided read-only; a failing LSET does not make
        // the list writable.
        let (in_range, converts) = self
            .store
            .db(db)
            .unwrap()
            .list_ref(&a[1])
            .ok()
            .flatten()
            .map(|l| {
                let len = l.len() as i64;
                let at = if index < 0 { len + index } else { index };
                (at >= 0 && at < len, l.would_convert_growing(a[3].len(), 1))
            })
            .unwrap_or((false, false));
        if converts {
            let _ = self.list_write(db, &a[1], false, |w| w.try_convert_growing(a[3].len(), 1));
        }
        if !in_range {
            return err(b"ERR index out of range");
        }
        let _ = self.list_write(db, &a[1], false, |w| {
            // We might replace a big item with a small one or vice versa; the growing case
            // was handled above, so just try the conversion for shrinking.
            w.replace_at_index(index, &a[3]).expect("size validated");
            w.try_convert_shrinking();
        });
        self.list_changed(db, &a[1], &[(NOTIFY_LIST, "lset")], 1, || a.to_vec());
        simple(b"OK")
    }

    // port of valkey-9.1.2 t_list.c:popGenericCommand
    pub(super) fn list_pop(&mut self, db: u32, a: &[Vec<u8>], left: bool) -> Vec<u8> {
        let hascount = a.len() == 3;
        let mut count = 0i64;
        if a.len() > 3 {
            return arity(if left { "lpop" } else { "rpop" });
        } else if hascount {
            match positive_long(&a[2], None) {
                Ok(c) => count = c,
                Err(reply) => return reply,
            }
        }
        let end = end_of(left);
        let want = count;
        let popped = self.list_write(db, &a[1], false, |w| {
            if hascount && want == 0 {
                return (b"*0\r\n".to_vec(), 0usize, 0u64);
            }
            if want == 0 {
                // Pop a single element: a bulk string.
                let mut out = Vec::new();
                w.pop_with(end, |v| value_into(&mut out, v));
                let len = w.len();
                if len > 0 {
                    w.try_convert_shrinking();
                }
                return (out, len, 1);
            }
            // Pop a range of elements: an array.
            let llen = w.len() as i64;
            let rangelen = want.min(llen);
            let (rangestart, rangeend) = if left {
                (0, rangelen - 1)
            } else {
                (-rangelen, -1)
            };
            let reply = range_reply(&w.as_ref(), rangestart, rangeend, !left);
            w.del_range(rangestart, rangelen);
            let len = w.len();
            if len > 0 {
                w.try_convert_shrinking();
            }
            (reply, len, rangelen as u64)
        });
        match popped {
            Err(()) => wrong(),
            Ok(None) => {
                if hascount {
                    null_array()
                } else {
                    null()
                }
            }
            Ok(Some((reply, _, 0))) => reply,
            Ok(Some((reply, len, removed))) => {
                let dirty = self.list_elements_removed(db, &a[1], left, len, removed);
                if dirty > 0 {
                    self.propagate_uncounted(|| a.to_vec());
                }
                reply
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:lrangeCommand
    pub(super) fn list_range(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let (start, end) = match (long(&a[2]), long(&a[3])) {
            (Ok(s), Ok(e)) => (s, e),
            (Err(reply), _) | (_, Err(reply)) => return reply,
        };
        match self.list_read(db, &a[1], true, true, |l| range_reply(l, start, end, false)) {
            Err(()) => wrong(),
            Ok(None) => b"*0\r\n".to_vec(),
            Ok(Some(reply)) => reply,
        }
    }

    // port of valkey-9.1.2 t_list.c:ltrimCommand
    pub(super) fn list_trim(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let (start, end) = match (long(&a[2]), long(&a[3])) {
            (Ok(s), Ok(e)) => (s, e),
            (Err(reply), _) | (_, Err(reply)) => return reply,
        };
        let plan = self.list_read(db, &a[1], true, false, |l| {
            (l.len() as i64, l.would_convert_shrinking())
        });
        let (llen, shrinks) = match plan {
            Err(()) => return wrong(),
            Ok(None) => return simple(b"OK"),
            Ok(Some(p)) => p,
        };
        // convert negative indexes
        let (mut start, mut end) = (start, end);
        if start < 0 {
            start += llen;
        }
        if end < 0 {
            end += llen;
        }
        if start < 0 {
            start = 0;
        }
        let (ltrim, rtrim);
        if start > end || start >= llen {
            // Out of range start or start > end result in empty list.
            ltrim = llen;
            rtrim = 0;
        } else {
            if end >= llen {
                end = llen - 1;
            }
            ltrim = start;
            rtrim = llen - end - 1;
        }
        let mut now_len = llen as usize;
        if ltrim + rtrim > 0 || shrinks {
            let result = self.list_write(db, &a[1], false, |w| {
                // Remove list elements to perform the trim.
                w.del_range(0, ltrim);
                w.del_range(-rtrim, rtrim);
                let len = w.len();
                if len > 0 {
                    w.try_convert_shrinking();
                }
                len
            });
            if let Ok(Some(len)) = result {
                now_len = len;
            }
        }
        self.notify_keyspace_event((NOTIFY_LIST, "ltrim"), &a[1], db);
        if now_len == 0 {
            self.store.db(db).unwrap().delete(&a[1]);
            self.notify_keyspace_event(notify::DEL, &a[1], db);
        }
        let total_trim = (ltrim + rtrim) as u64;
        if total_trim > 0 {
            self.signal_modified_key(db, &a[1]);
        }
        self.rdb_changes_since_last_save += total_trim;
        if total_trim > 0 {
            self.propagate_uncounted(|| a.to_vec());
        }
        simple(b"OK")
    }

    // port of valkey-9.1.2 t_list.c:lposCommand
    pub(super) fn list_pos(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let ele = &a[2];
        let mut reverse = false;
        let (mut rank, mut count, mut maxlen) = (1i64, -1i64, 0i64);
        let mut j = 3;
        while j < a.len() {
            let moreargs = a.len() - 1 - j;
            if eq(&a[j], b"rank") && moreargs > 0 {
                j += 1;
                rank = match range_long(&a[j], -i64::MAX, i64::MAX, None) {
                    Ok(r) => r,
                    Err(reply) => return reply,
                };
                if rank == 0 {
                    return err(b"ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list");
                }
            } else if eq(&a[j], b"count") && moreargs > 0 {
                j += 1;
                count = match positive_long(&a[j], Some("ERR COUNT can't be negative")) {
                    Ok(c) => c,
                    Err(reply) => return reply,
                };
            } else if eq(&a[j], b"maxlen") && moreargs > 0 {
                j += 1;
                maxlen = match positive_long(&a[j], Some("ERR MAXLEN can't be negative")) {
                    Ok(m) => m,
                    Err(reply) => return reply,
                };
            } else {
                return syntax();
            }
            j += 1;
        }
        // A negative rank means start from the tail.
        if rank < 0 {
            rank = -rank;
            reverse = true;
        }
        let with_count = count != -1;
        let found = self.list_read(db, &a[1], true, true, |l| {
            let llen = l.len() as i64;
            let (mut index, mut matches, mut matchindex, mut arraylen) = (0i64, 0i64, -1i64, 0i64);
            let mut positions = Vec::new();
            l.iterate(if reverse { -1 } else { 0 }, reverse, |v| {
                if maxlen != 0 && index >= maxlen {
                    return false;
                }
                if value_eq(v, ele) {
                    matches += 1;
                    matchindex = if reverse { llen - index - 1 } else { index };
                    if matches >= rank {
                        if with_count {
                            arraylen += 1;
                            positions.push(matchindex);
                            if count != 0 && matches - rank + 1 >= count {
                                return false;
                            }
                        } else {
                            return false;
                        }
                    }
                }
                index += 1;
                matchindex = -1; // Remember if we exit the loop without a match.
                true
            });
            (positions, matchindex, arraylen)
        });
        match found {
            Err(()) => wrong(),
            Ok(None) => {
                if with_count {
                    b"*0\r\n".to_vec()
                } else {
                    null()
                }
            }
            Ok(Some((positions, matchindex, _))) => {
                if with_count {
                    let mut out = Vec::new();
                    array_header(&mut out, positions.len());
                    for p in positions {
                        out.extend(integer(p));
                    }
                    out
                } else if matchindex != -1 {
                    integer(matchindex)
                } else {
                    null()
                }
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:lremCommand
    pub(super) fn list_rem(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let toremove = match range_long(&a[2], -i64::MAX, i64::MAX, None) {
            Ok(n) => n,
            Err(reply) => return reply,
        };
        let from_tail = toremove < 0;
        let limit = toremove.unsigned_abs() as usize;
        // Read-only: is there anything to remove? Only then is the list made writable.
        let any = self.list_read(db, &a[1], true, false, |l| {
            l.find(&a[3], from_tail).is_some()
        });
        let removed = match any {
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some(false)) => return integer(0),
            Ok(Some(true)) => {
                let r = self.list_write(db, &a[1], false, |w| {
                    let removed = w.remove_equal(&a[3], limit, from_tail);
                    (removed, w.len())
                });
                match r {
                    Ok(Some(r)) => r,
                    _ => (0, 0),
                }
            }
        };
        let (removed, len) = removed;
        if removed > 0 {
            self.notify_keyspace_event((NOTIFY_LIST, "lrem"), &a[1], db);
            if len == 0 {
                self.store.db(db).unwrap().delete(&a[1]);
                self.notify_keyspace_event(notify::DEL, &a[1], db);
            } else {
                let _ = self.list_write(db, &a[1], false, |w| w.try_convert_shrinking());
            }
            self.signal_modified_key(db, &a[1]);
            self.rdb_changes_since_last_save += removed as u64;
            self.propagate_uncounted(|| a.to_vec());
        }
        integer(removed as i64)
    }

    // port of valkey-9.1.2 t_list.c:lmoveGenericCommand
    pub(super) fn list_move(
        &mut self,
        db: u32,
        a: &[Vec<u8>],
        from_left: bool,
        to_left: bool,
    ) -> Vec<u8> {
        // The source: lookupKeyWriteOrReply(null) + checkType.
        match self.list_exists_for_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(false) => return null(),
            Ok(true) => {}
        }
        // The destination: lookupKeyWrite + checkType.
        let dest_exists = match self.list_exists_for_write(db, &a[2]) {
            Err(()) => return wrong(),
            Ok(e) => e,
        };
        // The element is only read here, so a move that cannot proceed never makes a list
        // writable; the pop and the push below do.
        let popped = self.list_write(db, &a[1], false, |w| {
            let v = w.pop(end_of(from_left)).expect("source list is not empty");
            (v, w.len())
        });
        let Ok(Some((value, src_len))) = popped else {
            return null();
        };
        // lmoveHandlePush: create the list if the key does not exist.
        let pushed = self.list_write(db, &a[2], !dest_exists, |w| {
            w.try_convert_growing(value.len(), 1);
            w.push(end_of(to_left), &value).expect("size validated");
        });
        debug_assert!(matches!(pushed, Ok(Some(()))));
        self.signal_modified_key(db, &a[2]);
        self.notify_keyspace_event(if to_left { LPUSH } else { RPUSH }, &a[2], db);
        // The source may have been emptied by the pop only, and may be the destination.
        let src_len = if a[1] == a[2] {
            self.store
                .db(db)
                .unwrap()
                .list_ref(&a[1])
                .ok()
                .flatten()
                .map_or(0, |l| l.len())
        } else {
            src_len
        };
        if src_len > 0 {
            let _ = self.list_write(db, &a[1], false, |w| w.try_convert_shrinking());
        }
        let dirty = self.list_elements_removed(db, &a[1], from_left, src_len, 1);
        if dirty > 0 {
            self.propagate_uncounted(|| a.to_vec());
        }
        bulk(&value)
    }

    // port of valkey-9.1.2 t_list.c:lmpopGenericCommand
    // port of valkey-9.1.2 t_list.c:mpopGenericCommand
    pub(super) fn list_mpop(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let numkeys = match range_long(
            &a[1],
            1,
            i64::MAX,
            Some("ERR numkeys should be greater than 0"),
        ) {
            Ok(n) => n as usize,
            Err(reply) => return reply,
        };
        // The position of `where` in the arguments.
        let where_idx = 1usize.saturating_add(numkeys).saturating_add(1);
        if where_idx >= a.len() {
            return syntax();
        }
        let left = match list_position(&a[where_idx]) {
            Ok(l) => l,
            Err(reply) => return reply,
        };
        let mut count = -1i64;
        let mut j = where_idx + 1;
        while j < a.len() {
            let moreargs = a.len() - 1 - j;
            if count == -1 && eq(&a[j], b"count") && moreargs > 0 {
                j += 1;
                count = match range_long(
                    &a[j],
                    1,
                    i64::MAX,
                    Some("ERR count should be greater than 0"),
                ) {
                    Ok(c) => c,
                    Err(reply) => return reply,
                };
            } else {
                return syntax();
            }
            j += 1;
        }
        if count == -1 {
            count = 1;
        }
        for key in &a[2..2 + numkeys] {
            let popped = self.list_write(db, key, false, |w| {
                let llen = w.len() as i64;
                if llen == 0 {
                    return None;
                }
                let rangelen = count.min(llen);
                let (rangestart, rangeend) = if left {
                    (0, rangelen - 1)
                } else {
                    (-rangelen, -1)
                };
                // Pop a range of elements in a nested arrays way.
                let mut out = Vec::new();
                array_header(&mut out, 2);
                bulk_into(&mut out, key);
                out.extend(range_reply(&w.as_ref(), rangestart, rangeend, !left));
                w.del_range(rangestart, rangelen);
                let len = w.len();
                if len > 0 {
                    w.try_convert_shrinking();
                }
                Some((out, len, rangelen))
            });
            match popped {
                Err(()) => return wrong(),
                // Non-existing key, move to next key.
                Ok(None) | Ok(Some(None)) => continue,
                Ok(Some(Some((reply, len, rangelen)))) => {
                    self.list_elements_removed(db, key, left, len, rangelen as u64);
                    // Replicate it as [LR]POP COUNT.
                    self.propagate_uncounted(|| {
                        vec![
                            if left {
                                b"LPOP".to_vec()
                            } else {
                                b"RPOP".to_vec()
                            },
                            key.clone(),
                            rangelen.to_string().into_bytes(),
                        ]
                    });
                    return reply;
                }
            }
        }
        // Look like we are not able to pop up any elements.
        null_array()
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

    #[test]
    fn push_pop_range_and_len_reply_like_valkey() {
        let mut s = Server::new();
        let mut c = client();
        assert_eq!(exec(&mut s, &mut c, "RPUSH l a b c"), ":3\r\n");
        assert_eq!(exec(&mut s, &mut c, "LPUSH l z"), ":4\r\n");
        assert_eq!(exec(&mut s, &mut c, "LLEN l"), ":4\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "LRANGE l 0 -1"),
            "*4\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "LPOP l"), "$1\r\nz\r\n");
        assert_eq!(
            exec(&mut s, &mut c, "RPOP l 2"),
            "*2\r\n$1\r\nc\r\n$1\r\nb\r\n"
        );
        assert_eq!(exec(&mut s, &mut c, "LINDEX l 0"), "$1\r\na\r\n");
        assert_eq!(exec(&mut s, &mut c, "LINDEX l 5"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "LPOP l"), "$1\r\na\r\n");
        assert_eq!(exec(&mut s, &mut c, "EXISTS l"), ":0\r\n");
        assert_eq!(exec(&mut s, &mut c, "LPOP l"), "$-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "LPOP l 2"), "*-1\r\n");
        assert_eq!(exec(&mut s, &mut c, "LPUSHX l a"), ":0\r\n");
    }

    #[test]
    fn dirty_counts_follow_the_elements_not_the_command() {
        let mut s = Server::new();
        let mut c = client();
        let dirty = |s: &Server| s.rdb_changes_since_last_save;
        exec(&mut s, &mut c, "RPUSH l a b c d e f");
        assert_eq!(dirty(&s), 6);
        exec(&mut s, &mut c, "LPOP l 3");
        assert_eq!(dirty(&s), 9);
        exec(&mut s, &mut c, "LTRIM l 1 1");
        assert_eq!(dirty(&s), 11);
        exec(&mut s, &mut c, "LINSERT l BEFORE e x");
        assert_eq!(dirty(&s), 12);
        exec(&mut s, &mut c, "LINSERT l BEFORE nope x");
        assert_eq!(dirty(&s), 12);
        exec(&mut s, &mut c, "LSET l 0 q");
        assert_eq!(dirty(&s), 13);
        exec(&mut s, &mut c, "LMOVE l m LEFT RIGHT");
        assert_eq!(dirty(&s), 14);
        exec(&mut s, &mut c, "LREM m 0 q");
        assert_eq!(dirty(&s), 15);
    }

    #[test]
    fn wrongtype_and_errors() {
        let mut s = Server::new();
        let mut c = client();
        exec(&mut s, &mut c, "SET k v");
        for line in [
            "LPUSH k a",
            "LLEN k",
            "LPOP k",
            "LRANGE k 0 1",
            "LINDEX k 0",
            "LTRIM k 0 1",
        ] {
            assert!(
                exec(&mut s, &mut c, line).starts_with("-WRONGTYPE"),
                "{line}"
            );
        }
        assert_eq!(
            exec(&mut s, &mut c, "LSET nokey 0 a"),
            "-ERR no such key\r\n"
        );
        exec(&mut s, &mut c, "RPUSH l a");
        assert_eq!(
            exec(&mut s, &mut c, "LSET l 4 a"),
            "-ERR index out of range\r\n"
        );
        assert!(
            exec(&mut s, &mut c, "LPOP l -1")
                .starts_with("-ERR value is out of range, must be positive")
        );
        assert_eq!(
            exec(&mut s, &mut c, "LINSERT l MIDDLE a b"),
            "-ERR syntax error\r\n"
        );
    }
}
