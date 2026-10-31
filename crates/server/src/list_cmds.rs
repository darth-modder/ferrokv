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
    value_eq, value_to_vec,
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

/// The reply for SORT forms that are not ported yet.
const SORT_UNSUPPORTED: &[u8] =
    b"ERR SORT with BY or GET, or on a set or sorted set, is not supported yet";

/// Whether `strtod(text)` would have set ERANGE: an overflow to infinity (not the literal
/// "inf"), or an underflow to zero or to a subnormal.
fn strtod_out_of_range(text: &str, value: f64) -> bool {
    if value.is_infinite() {
        return !text.to_ascii_lowercase().contains("inf");
    }
    let mantissa = text.split(['e', 'E']).next().unwrap_or("");
    let nonzero_mantissa = mantissa.bytes().any(|b| (b'1'..=b'9').contains(&b));
    nonzero_mantissa && value.abs() < f64::MIN_POSITIVE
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
                self.signal_key_as_ready(db, key);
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
            // An emptied key is a `dbDelete` (`server.lazyfree_lazy_server_del`).
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            self.db_delete(db, key, allow_async);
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
            // listTypeReplaceAtIndex takes an `int`: Valkey narrows the parsed `long` to 32
            // bits (LSET key 9223372036854775807 replaces the last element).
            Ok(i) => i64::from(i as i32),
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
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
            self.db_delete(db, &a[1], allow_async);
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
                let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
                self.db_delete(db, &a[1], allow_async);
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
        propagated: &[Vec<u8>],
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
            // BLMOVE and BRPOPLPUSH replicate as LMOVE and RPOPLPUSH.
            self.propagate_uncounted(|| propagated.to_vec());
        }
        bulk(&value)
    }

    // port of valkey-9.1.2 sort.c:sortCommand
    /// SORT of a list (or a missing key) with ASC, DESC, ALPHA, LIMIT and STORE. BY and GET
    /// need the string and hash commands' lookups and are not supported yet; sets and sorted
    /// sets are not sortable here.
    pub(super) fn sort(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let (mut desc, mut alpha, mut limit, mut store) = (false, false, None, None);
        let mut unsupported = false;
        let mut j = 2;
        while j < a.len() {
            let left = a.len() - j - 1;
            if eq(&a[j], b"asc") {
                desc = false;
            } else if eq(&a[j], b"desc") {
                desc = true;
            } else if eq(&a[j], b"alpha") {
                alpha = true;
            } else if eq(&a[j], b"limit") && left >= 2 {
                let (Some(off), Some(cnt)) = (i64v(&a[j + 1]), i64v(&a[j + 2])) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                limit = Some((off, cnt));
                j += 2;
            } else if eq(&a[j], b"store") && left >= 1 {
                store = Some(a[j + 1].clone());
                j += 1;
            } else if (eq(&a[j], b"by") || eq(&a[j], b"get")) && left >= 1 {
                // Valkey looks the weights and the values up in other keys (string and hash
                // lookups); that is not ported yet.
                unsupported = true;
                j += 1;
            } else {
                return syntax();
            }
            j += 1;
        }
        if unsupported {
            return err(SORT_UNSUPPORTED);
        }
        // Sets and sorted sets are sortable in Valkey; not ported yet, so say so instead of
        // answering WRONGTYPE.
        self.expire_if_needed(db, &a[1]);
        if matches!(self.type_name(db, &a[1]), "set" | "zset") {
            return err(SORT_UNSUPPORTED);
        }
        let mut items: Vec<Vec<u8>> = Vec::new();
        if self
            .list_read(db, &a[1], true, true, |l| {
                l.range(0, l.len(), false, |v| items.push(value_to_vec(v)))
            })
            .is_err()
        {
            return wrong();
        }
        if alpha {
            items.sort();
        } else {
            let mut keyed = Vec::with_capacity(items.len());
            for item in items {
                let parsed = std::str::from_utf8(&item)
                    .ok()
                    .filter(|s| !s.is_empty() && !s.starts_with(char::is_whitespace))
                    .and_then(|s| {
                        s.parse::<f64>()
                            .ok()
                            .filter(|n| !n.is_nan())
                            .map(|n| (s, n))
                    })
                    // sort.c:sortCommand rejects what strtod reports with ERANGE.
                    .filter(|(s, n)| !strtod_out_of_range(s, *n))
                    .map(|(_, n)| n);
                let Some(n) = parsed else {
                    return err(b"ERR One or more scores can't be converted into double");
                };
                keyed.push((n, item));
            }
            keyed.sort_by(|x, y| x.0.partial_cmp(&y.0).unwrap().then_with(|| x.1.cmp(&y.1)));
            items = keyed.into_iter().map(|(_, item)| item).collect();
        }
        if desc {
            items.reverse();
        }
        // SORT ... STORE overwrites the destination (`dbDelete`, `server-del`).
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        if let Some((off, cnt)) = limit {
            let len = items.len() as i64;
            let start = off.max(0).min(len);
            let end = if cnt < 0 { len } else { (start + cnt).min(len) };
            items = items[start as usize..end as usize].to_vec();
        }
        let Some(dest) = store else {
            return array(&items);
        };
        let n = items.len();
        if n == 0 {
            if self.db_delete(db, &dest, allow_async) {
                self.signal_modified_key(db, &dest);
                self.notify_keyspace_event(notify::DEL, &dest, db);
                self.rdb_changes_since_last_save += 1;
                self.propagate_uncounted(|| a.to_vec());
            }
        } else {
            self.forget_fixture(db, &dest);
            self.db_delete(db, &dest, allow_async);
            let add_bytes: usize = items.iter().map(Vec::len).sum();
            let _ = self.list_write(db, &dest, true, |w| {
                w.try_convert_growing(add_bytes, n);
                for item in &items {
                    let _ = w.push(End::Tail, item);
                }
            });
            self.signal_modified_key(db, &dest);
            self.notify_keyspace_event((config::NOTIFY_LIST, "sortstore"), &dest, db);
            self.rdb_changes_since_last_save += n as u64;
            self.propagate_uncounted(|| a.to_vec());
        }
        integer(n as i64)
    }

    // port of valkey-9.1.2 t_list.c:lmpopCommand
    pub(super) fn list_mpop(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        self.lmpop_generic(db, a, 1, None)
    }

    // port of valkey-9.1.2 t_list.c:blmpopCommand
    pub(super) fn list_blmpop(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        let db = c.db;
        self.lmpop_generic(db, a, 2, Some(c))
    }

    // port of valkey-9.1.2 t_list.c:lmpopGenericCommand
    /// `numkeys_idx` is the position of the key count; `block` is the blocking client of
    /// BLMPOP (`is_block`).
    fn lmpop_generic(
        &mut self,
        db: u32,
        a: &[Vec<u8>],
        numkeys_idx: usize,
        block: Option<&mut Client>,
    ) -> Vec<u8> {
        let numkeys = match range_long(
            &a[numkeys_idx],
            1,
            i64::MAX,
            Some("ERR numkeys should be greater than 0"),
        ) {
            Ok(n) => n as usize,
            Err(reply) => return reply,
        };
        // The position of `where` in the arguments.
        let where_idx = numkeys_idx.saturating_add(numkeys).saturating_add(1);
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
        let keys = &a[numkeys_idx + 1..numkeys_idx + 1 + numkeys];
        match block {
            // NON-BLOCK
            None => match self.mpop_keys(db, keys, left, count) {
                Err(reply) => reply,
                Ok(Some(reply)) => reply,
                Ok(None) => null_array(),
            },
            // BLOCK: the timeout is argument 1.
            Some(client) => self.blocking_pop_generic(client, a, keys, left, 1, count),
        }
    }

    // port of valkey-9.1.2 t_list.c:mpopGenericCommand
    /// Pops from the first non-empty key. `Ok(None)` when no key has elements, `Err` is a
    /// WRONGTYPE reply.
    fn mpop_keys(
        &mut self,
        db: u32,
        keys: &[Vec<u8>],
        left: bool,
        count: i64,
    ) -> Result<Option<Vec<u8>>, Vec<u8>> {
        for key in keys {
            match self.mpop_key(db, key, left, count) {
                Err(()) => return Err(wrong()),
                // Non-existing key, move to next key.
                Ok(None) => continue,
                Ok(Some(reply)) => return Ok(Some(reply)),
            }
        }
        // Look like we are not able to pop up any elements.
        Ok(None)
    }

    // port of valkey-9.1.2 t_list.c:listPopRangeAndReplyWithKey
    /// Pops up to `count` elements of `key` as `[key, [elements]]`, with events and the
    /// `[LR]POP key count` propagation. `Ok(None)` for a missing key, `Err` for a wrong type.
    fn mpop_key(
        &mut self,
        db: u32,
        key: &[u8],
        left: bool,
        count: i64,
    ) -> Result<Option<Vec<u8>>, ()> {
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
        match popped? {
            None | Some(None) => Ok(None),
            Some(Some((reply, len, rangelen))) => {
                self.list_elements_removed(db, key, left, len, rangelen as u64);
                // Replicate it as [LR]POP COUNT.
                self.propagate_uncounted(|| {
                    vec![
                        if left {
                            b"LPOP".to_vec()
                        } else {
                            b"RPOP".to_vec()
                        },
                        key.to_vec(),
                        rangelen.to_string().into_bytes(),
                    ]
                });
                Ok(Some(reply))
            }
        }
    }

    // port of valkey-9.1.2 t_list.c:blpopCommand
    pub(super) fn list_blpop(&mut self, c: &mut Client, a: &[Vec<u8>], left: bool) -> Vec<u8> {
        let keys = &a[1..a.len() - 1];
        self.blocking_pop_generic(c, a, keys, left, a.len() - 1, -1)
    }

    // port of valkey-9.1.2 t_list.c:blockingPopGenericCommand
    /// `count == -1` is a plain single pop (a `[key, element]` reply); otherwise BLMPOP.
    fn blocking_pop_generic(
        &mut self,
        c: &mut Client,
        a: &[Vec<u8>],
        keys: &[Vec<u8>],
        left: bool,
        timeout_idx: usize,
        count: i64,
    ) -> Vec<u8> {
        let timeout = match blocked::timeout_from_arg(&a[timeout_idx], self.now_ms) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let db = c.db;
        // Traverse all input keys, we take action only based on one key.
        for key in keys {
            if count != -1 {
                match self.mpop_key(db, key, left, count) {
                    Err(()) => return wrong(),
                    Ok(None) => continue,
                    Ok(Some(reply)) => return reply,
                }
            }
            let popped = self.list_write(db, key, false, |w| {
                if w.is_empty() {
                    return None;
                }
                let mut out = Vec::new();
                array_header(&mut out, 2);
                bulk_into(&mut out, key);
                w.pop_with(end_of(left), |v| value_into(&mut out, v));
                let len = w.len();
                if len > 0 {
                    w.try_convert_shrinking();
                }
                Some((out, len))
            });
            match popped {
                Err(()) => return wrong(),
                Ok(None) | Ok(Some(None)) => continue,
                Ok(Some(Some((reply, len)))) => {
                    self.list_elements_removed(db, key, left, len, 1);
                    // Replicate it as an [LR]POP instead of B[LR]POP.
                    self.propagate_uncounted(|| {
                        vec![
                            if left {
                                b"LPOP".to_vec()
                            } else {
                                b"RPOP".to_vec()
                            },
                            key.clone(),
                        ]
                    });
                    return reply;
                }
            }
        }
        // If we are not allowed to block the client, the only thing we can do is treating it
        // as a timeout (even with timeout 0).
        if c.blocking.deny_blocking {
            return null_array();
        }
        // If the keys do not exist we must block.
        self.block_for_keys(c, a, keys, timeout);
        Vec::new()
    }

    // port of valkey-9.1.2 t_list.c:blmoveCommand
    pub(super) fn list_blmove(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        let from_left = match list_position(&a[3]) {
            Ok(p) => p,
            Err(reply) => return reply,
        };
        let to_left = match list_position(&a[4]) {
            Ok(p) => p,
            Err(reply) => return reply,
        };
        let timeout = match blocked::timeout_from_arg(&a[5], self.now_ms) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let propagated = vec![
            b"LMOVE".to_vec(),
            a[1].clone(),
            a[2].clone(),
            a[3].clone(),
            a[4].clone(),
        ];
        self.blmove_generic(c, a, from_left, to_left, timeout, &propagated)
    }

    // port of valkey-9.1.2 t_list.c:brpoplpushCommand
    pub(super) fn list_brpoplpush(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        let timeout = match blocked::timeout_from_arg(&a[3], self.now_ms) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let propagated = vec![b"RPOPLPUSH".to_vec(), a[1].clone(), a[2].clone()];
        self.blmove_generic(c, a, false, true, timeout, &propagated)
    }

    // port of valkey-9.1.2 t_list.c:blmoveGenericCommand
    fn blmove_generic(
        &mut self,
        c: &mut Client,
        a: &[Vec<u8>],
        from_left: bool,
        to_left: bool,
        timeout: i64,
        propagated: &[Vec<u8>],
    ) -> Vec<u8> {
        let db = c.db;
        match self.list_exists_for_write(db, &a[1]) {
            Err(()) => wrong(),
            Ok(false) => {
                if c.blocking.deny_blocking {
                    // Blocking against an empty list when blocking is not allowed returns
                    // immediately.
                    null()
                } else {
                    // The list is empty and the client blocks.
                    self.block_for_keys(c, a, &a[1..2], timeout);
                    Vec::new()
                }
            }
            // The list exists and has elements, so the regular lmoveCommand is executed.
            Ok(true) => self.list_move(db, a, from_left, to_left, propagated),
        }
    }
}

/// Whether `key` currently holds a list, with no side effects (`lookupKeyReadWithFlags` with
/// `LOOKUP_NOEFFECTS`): an expired key counts as missing but is not deleted.
pub(super) fn list_key_is_list(server: &mut Server, db: u32, key: &[u8]) -> bool {
    let (now, loading) = (server.now_ms, server.loading);
    matches!(
        server
            .store
            .db(db)
            .unwrap()
            .lookup_list_unless_due(key, false, |t| !loading && expiry::is_due(t, now)),
        ListLookup::List(_)
    )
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

    static CONFIG: std::sync::Mutex<()> = std::sync::Mutex::new(());
    fn with_config<R>(fill: i32, depth: i32, f: impl FnOnce() -> R) -> R {
        let _guard = CONFIG.lock().unwrap_or_else(|e| e.into_inner());
        keyspace::list::set_max_listpack_size(fill);
        keyspace::list::set_compress_depth(depth);
        let out = f();
        keyspace::list::set_max_listpack_size(-2);
        keyspace::list::set_compress_depth(0);
        out
    }

    fn events(server: &mut Server) -> Vec<String> {
        std::mem::take(&mut server.published)
            .into_iter()
            .filter(|(channel, _)| channel.starts_with(b"__keyevent"))
            .map(|(channel, key)| {
                let name = String::from_utf8_lossy(&channel);
                let name = name.rsplit(':').next().unwrap_or("").to_string();
                format!("{name} {}", String::from_utf8_lossy(&key))
            })
            .collect()
    }

    #[test]
    fn keyspace_events_fire_in_the_order_of_t_list_c() {
        let mut s = Server::new();
        s.capture_published = true;
        let mut c = client();
        exec(&mut s, &mut c, "CONFIG SET notify-keyspace-events KEnlg");
        exec(&mut s, &mut c, "RPUSH l a b c");
        assert_eq!(events(&mut s), ["new l", "rpush l"].map(String::from));
        exec(&mut s, &mut c, "LPUSH l z");
        assert_eq!(events(&mut s), ["lpush l"].map(String::from));
        exec(&mut s, &mut c, "LINSERT l BEFORE b x");
        exec(&mut s, &mut c, "LSET l 0 y");
        exec(&mut s, &mut c, "LREM l 1 x");
        exec(&mut s, &mut c, "LTRIM l 0 2");
        assert_eq!(
            events(&mut s),
            ["linsert l", "lset l", "lrem l", "ltrim l"].map(String::from)
        );
        // LMOVE: the push on the destination first, then the pop on the source.
        exec(&mut s, &mut c, "LMOVE l m LEFT RIGHT");
        assert_eq!(
            events(&mut s),
            ["new m", "rpush m", "lpop l"].map(String::from)
        );
        exec(&mut s, &mut c, "LPOP l 5");
        assert_eq!(events(&mut s), ["lpop l", "del l"].map(String::from));
        exec(&mut s, &mut c, "LMPOP 2 nokey m LEFT");
        assert_eq!(events(&mut s), ["lpop m", "del m"].map(String::from));
        exec(&mut s, &mut c, "RPUSH t a");
        events(&mut s);
        exec(&mut s, &mut c, "LTRIM t 5 9");
        assert_eq!(events(&mut s), ["ltrim t", "del t"].map(String::from));
    }

    #[test]
    fn lmpop_replicates_as_a_pop_with_count_and_failures_do_not_propagate() {
        let mut s = Server::new();
        let mut c = client();
        exec(&mut s, &mut c, "RPUSH l a b c");
        s.propagated.clear();
        exec(&mut s, &mut c, "LMPOP 2 nokey l RIGHT COUNT 10");
        assert_eq!(
            s.propagated.last().unwrap(),
            &vec![b"RPOP".to_vec(), b"l".to_vec(), b"3".to_vec()]
        );
        s.propagated.clear();
        assert_eq!(exec(&mut s, &mut c, "LMPOP 1 l LEFT"), "*-1\r\n");
        exec(&mut s, &mut c, "LINSERT l BEFORE x y");
        exec(&mut s, &mut c, "LSET l 0 x");
        exec(&mut s, &mut c, "LREM l 0 x");
        exec(&mut s, &mut c, "LPUSHX l x");
        exec(&mut s, &mut c, "RPOPLPUSH l m");
        assert!(s.propagated.is_empty(), "{:?}", s.propagated);
    }

    #[test]
    fn dump_restore_and_rename_copy_move_keep_lists_and_their_encodings() {
        with_config(4, 1, || {
            let mut s = Server::new();
            let mut c = client();
            let elems: Vec<String> = (0..30).map(|i| format!("element-{i}")).collect();
            exec(&mut s, &mut c, &format!("RPUSH q {}", elems.join(" ")));
            exec(&mut s, &mut c, "RPUSH p 1 2 3");
            assert_eq!(
                exec(&mut s, &mut c, "OBJECT ENCODING q"),
                "$9\r\nquicklist\r\n"
            );
            assert_eq!(
                exec(&mut s, &mut c, "OBJECT ENCODING p"),
                "$8\r\nlistpack\r\n"
            );
            assert_eq!(exec(&mut s, &mut c, "TYPE q"), "+list\r\n");
            for key in ["q", "p"] {
                let dump = run(&mut s, &mut c, &[b"DUMP", key.as_bytes()]);
                // $<len>\r\n<payload>\r\n
                let start = dump.iter().position(|b| *b == b'\n').unwrap() + 1;
                let payload = &dump[start..dump.len() - 2];
                let r = run(
                    &mut s,
                    &mut c,
                    &[b"RESTORE", format!("{key}2").as_bytes(), b"0", payload],
                );
                assert_eq!(r, b"+OK\r\n", "{key}");
                assert_eq!(
                    exec(&mut s, &mut c, &format!("OBJECT ENCODING {key}2")),
                    exec(&mut s, &mut c, &format!("OBJECT ENCODING {key}"))
                );
                assert_eq!(
                    exec(&mut s, &mut c, &format!("LRANGE {key}2 0 -1")),
                    exec(&mut s, &mut c, &format!("LRANGE {key} 0 -1"))
                );
                assert_eq!(
                    exec(&mut s, &mut c, &format!("DEBUG DIGEST-VALUE {key}2")),
                    exec(&mut s, &mut c, &format!("DEBUG DIGEST-VALUE {key}"))
                );
            }
            assert_eq!(exec(&mut s, &mut c, "COPY q qc"), ":1\r\n");
            assert_eq!(exec(&mut s, &mut c, "RENAME qc qr"), "+OK\r\n");
            assert_eq!(exec(&mut s, &mut c, "EXISTS qc qr"), ":1\r\n");
            assert_eq!(exec(&mut s, &mut c, "MOVE qr 1"), ":1\r\n");
            assert_eq!(exec(&mut s, &mut c, "LRANGE q 0 -1"), {
                c.db = 1;
                let moved = exec(&mut s, &mut c, "LRANGE qr 0 -1");
                c.db = 0;
                moved
            });
            assert_eq!(exec(&mut s, &mut c, "SET q v NX"), "$-1\r\n");
            assert_eq!(exec(&mut s, &mut c, "TYPE q"), "+list\r\n");
            assert!(exec(&mut s, &mut c, "MEMORY USAGE q").starts_with(':'));
            // A corrupt payload is refused, not loaded.
            let bad = run(
                &mut s,
                &mut c,
                &[
                    b"RESTORE",
                    b"bad",
                    b"0",
                    b"\x12\x01\x02\x05hello\x50\x00\x00\x00\x00\x00\x00\x00\x00\x00",
                ],
            );
            assert!(String::from_utf8_lossy(&bad).starts_with("-ERR"), "{bad:?}");
        });
    }

    #[test]
    fn a_listpack_of_65537_entries_and_bad_nodes_are_load_errors() {
        use keyspace::snapshot_stream::{rdb_length, rdb_raw_string};
        let node = |entries: usize| {
            // Build a valid listpack of `entries` one-byte integers: 2 bytes each.
            let mut lp = Vec::new();
            let total = 6 + entries * 2 + 1;
            lp.extend_from_slice(&(total as u32).to_le_bytes());
            lp.extend_from_slice(&(entries.min(65535) as u16).to_le_bytes());
            for _ in 0..entries {
                lp.extend_from_slice(&[0x01, 0x01]);
            }
            lp.push(0xff);
            lp
        };
        let load = |container: u64, data: &[u8]| {
            let mut body = vec![18u8];
            rdb_raw_string(&mut body, b"k");
            rdb_length(&mut body, 1);
            rdb_length(&mut body, container as usize);
            rdb_raw_string(&mut body, data);
            let mut file = b"VALKEY080".to_vec();
            file.extend_from_slice(&body);
            file.push(255);
            let crc = keyspace::snapshot_stream::crc64(0, &file);
            file.extend_from_slice(&crc.to_le_bytes());
            Server::new().load_rdb(&file[..], rdb_load::LoadOptions::default())
        };
        assert!(load(2, &node(10)).is_ok());
        assert!(load(2, &node(65535)).is_ok());
        assert!(
            load(2, &node(65537)).is_err(),
            "more entries than a node can count"
        );
        assert!(load(3, &node(1)).is_err(), "bad container");
        assert!(load(2, &node(3)[..8]).is_err(), "truncated listpack");
        assert!(load(2, b"").is_err(), "empty node data");
        // An empty listpack is skipped and the key with it (emptykey): no error, no key.
        let mut server = Server::new();
        let mut file = b"VALKEY080".to_vec();
        file.push(18);
        rdb_raw_string(&mut file, b"e");
        rdb_length(&mut file, 1);
        rdb_length(&mut file, 2);
        rdb_raw_string(&mut file, &node(0));
        file.push(255);
        let crc = keyspace::snapshot_stream::crc64(0, &file);
        file.extend_from_slice(&crc.to_le_bytes());
        let stats = server
            .load_rdb(&file[..], rdb_load::LoadOptions::default())
            .unwrap();
        assert_eq!(stats.loaded, 0);
        assert!(!server.store.db(0).unwrap().contains(b"e"));
    }

    #[test]
    fn a_saved_dataset_with_lists_loads_at_startup() {
        with_config(4, 0, || {
            let dir = std::env::temp_dir().join(format!("ferrokv-startup-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let mut s = Server::new();
            s.snapshot_dir = dir.clone();
            let mut c = client();
            exec(&mut s, &mut c, "RPUSH big a b c d e f g h i j");
            exec(&mut s, &mut c, "RPUSH small 1 2");
            exec(&mut s, &mut c, "SET str v");
            s.save_rdb().unwrap();
            let mut fresh = Server::new();
            fresh.snapshot_dir = dir.clone();
            fresh.load_startup_rdb().unwrap();
            let mut c2 = client();
            assert_eq!(exec(&mut fresh, &mut c2, "LLEN big"), ":10\r\n");
            assert_eq!(
                exec(&mut fresh, &mut c2, "OBJECT ENCODING big"),
                "$9\r\nquicklist\r\n"
            );
            assert_eq!(
                exec(&mut fresh, &mut c2, "OBJECT ENCODING small"),
                "$8\r\nlistpack\r\n"
            );
            assert_eq!(
                exec(&mut fresh, &mut c2, "DEBUG DIGEST"),
                exec(&mut s, &mut c, "DEBUG DIGEST")
            );
            // A missing file is an empty dataset.
            let mut none = Server::new();
            none.snapshot_dir = dir.join("nothing-here");
            assert!(none.load_startup_rdb().is_ok());
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[test]
    fn config_changes_apply_to_new_lists_and_proto_max_bulk_len_is_capped() {
        with_config(-2, 0, || {
            let mut s = Server::new();
            let mut c = client();
            exec(&mut s, &mut c, "RPUSH old 1 2 3 4 5 6");
            exec(&mut s, &mut c, "CONFIG SET list-max-listpack-size 4");
            exec(&mut s, &mut c, "RPUSH old 7");
            // The listpack limit is read from the config at each push (listTypeTryConvertListpack).
            assert_eq!(
                exec(&mut s, &mut c, "OBJECT ENCODING old"),
                "$9\r\nquicklist\r\n"
            );
            exec(&mut s, &mut c, "RPUSH new 1 2 3 4 5 6");
            assert_eq!(
                exec(&mut s, &mut c, "OBJECT ENCODING new"),
                "$9\r\nquicklist\r\n"
            );
            assert!(
                exec(&mut s, &mut c, "CONFIG SET proto-max-bulk-len 10000000000")
                    .starts_with("-ERR")
            );
            assert_eq!(
                exec(&mut s, &mut c, "CONFIG SET proto-max-bulk-len 1048576000"),
                "+OK\r\n"
            );
        });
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

    // Requirement 6: with jemalloc or mimalloc the server's global allocator is alloc-acct's
    // AccountedAllocator (declared by alloc-acct itself under its `global` feature), so INFO
    // reports real memory and the listpack's size-class queries are sound.
    #[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
    #[test]
    fn the_accounted_allocator_is_the_global_allocator() {
        assert!(alloc_acct::accounted_allocator_installed());
        let before = alloc_acct::used_bytes();
        let held = std::hint::black_box(vec![7u8; 8 << 20]);
        let after = alloc_acct::used_bytes();
        assert!(after >= before + (8 << 20), "{before} -> {after}");
        let mut s = Server::new();
        let mut c = client();
        let info = exec(&mut s, &mut c, "INFO memory");
        let used: usize = info
            .lines()
            .find_map(|l| l.strip_prefix("used_memory:"))
            .and_then(|v| v.trim().parse().ok())
            .unwrap();
        assert!(used >= 8 << 20, "used_memory {used}");
        drop(std::hint::black_box(held));
    }

    /// Per-command CPU cost without the network (run with `--ignored --nocapture`).
    #[test]
    #[ignore]
    fn bench_commands_in_process() {
        let mut s = Server::new();
        s.capture_propagation = false;
        let mut c = client();
        let n = 1_000_000;
        let data = vec![b'x'; 16];
        let key = b"mylist".to_vec();
        fn time(
            s: &mut Server,
            c: &mut Client,
            n: usize,
            name: &str,
            f: &dyn Fn(usize) -> Vec<Vec<u8>>,
        ) {
            let started = std::time::Instant::now();
            for i in 0..n {
                s.process_command(c, resp::Command(f(i)));
            }
            let ns = started.elapsed().as_nanos() as f64 / n as f64;
            println!("{name}: {ns:.0} ns/op");
        }
        time(&mut s, &mut c, n, "SET", &|i| {
            vec![
                b"SET".to_vec(),
                format!("key:{}", i % 100_000).into_bytes(),
                data.clone(),
            ]
        });
        time(&mut s, &mut c, n, "LPUSH", &|_| {
            vec![b"LPUSH".to_vec(), key.clone(), data.clone()]
        });
        time(&mut s, &mut c, n, "RPUSH", &|_| {
            vec![b"RPUSH".to_vec(), key.clone(), data.clone()]
        });
        time(&mut s, &mut c, n, "LPOP", &|_| {
            vec![b"LPOP".to_vec(), key.clone()]
        });
        time(&mut s, &mut c, n, "RPOP", &|_| {
            vec![b"RPOP".to_vec(), key.clone()]
        });
        for _ in 0..100_000 {
            s.process_command(
                &mut c,
                resp::Command(vec![b"LPUSH".to_vec(), b"big".to_vec(), data.clone()]),
            );
        }
        time(&mut s, &mut c, n / 10, "LRANGE 0 99", &|_| {
            vec![
                b"LRANGE".to_vec(),
                b"big".to_vec(),
                b"0".to_vec(),
                b"99".to_vec(),
            ]
        });
    }
}
