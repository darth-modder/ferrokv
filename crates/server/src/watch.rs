// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! WATCH / UNWATCH and the optimistic-lock check of EXEC (`multi.c`).
//!
//! Valkey flags every watching client when a key is touched. The executor cannot reach the
//! client that is running the command, so a touched key instead records a logical timestamp
//! and a client is dirty when a watched key was touched after it started watching it; the
//! result is the same as `CLIENT_DIRTY_CAS`.
use super::*;

/// A key watched by at least one client.
#[derive(Default)]
struct Watched {
    refs: usize,
    touched: u64,
}

/// A key a client watches (`watchedKey`).
pub(super) struct WatchedKey {
    db: u32,
    key: Vec<u8>,
    /// The logical time WATCH ran.
    since: u64,
    /// The key was already expired when WATCH ran.
    expired: bool,
}

#[derive(Default)]
pub(super) struct WatchState {
    keys: Vec<HashMap<Vec<u8>, Watched>>,
    clock: u64,
    watching_clients: usize,
}

impl Server {
    // port of valkey-9.1.2 multi.c:watchCommand
    pub(super) fn watch_command(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("watch");
        }
        if c.transaction.is_some() {
            return err(b"ERR WATCH inside MULTI is not allowed");
        }
        // No point in watching if the client is already dirty.
        if self.watch_is_dirty(c) {
            return simple(b"OK");
        }
        for key in &a[1..] {
            self.watch_for_key(c, key);
        }
        simple(b"OK")
    }

    // port of valkey-9.1.2 multi.c:unwatchCommand
    pub(super) fn unwatch_command(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("unwatch");
        }
        self.unwatch_all_keys(c);
        simple(b"OK")
    }

    // port of valkey-9.1.2 multi.c:watchForKey
    fn watch_for_key(&mut self, c: &mut Client, key: &[u8]) {
        if c.blocking.watched.is_empty() {
            self.blocked.watch.watching_clients += 1;
        }
        if c.blocking
            .watched
            .iter()
            .any(|w| w.db == c.db && w.key == key)
        {
            return; // Key already watched.
        }
        if self.blocked.watch.keys.is_empty() {
            self.blocked.watch.keys.resize_with(DB_COUNT, HashMap::new);
        }
        let expired = {
            let (now, loading) = (self.now_ms, self.loading);
            self.store
                .db(c.db)
                .unwrap()
                .expire(key)
                .is_some_and(|t| !loading && expiry::is_due(t, now))
        };
        self.blocked.watch.keys[c.db as usize]
            .entry(key.to_vec())
            .or_default()
            .refs += 1;
        c.blocking.watched.push(WatchedKey {
            db: c.db,
            key: key.to_vec(),
            since: self.blocked.watch.clock,
            expired,
        });
    }

    // port of valkey-9.1.2 multi.c:unwatchAllKeys
    pub(super) fn unwatch_all_keys(&mut self, c: &mut Client) {
        if c.blocking.watched.is_empty() {
            return;
        }
        for w in c.blocking.watched.drain(..) {
            let map = &mut self.blocked.watch.keys[w.db as usize];
            if let Some(entry) = map.get_mut(&w.key) {
                entry.refs -= 1;
                if entry.refs == 0 {
                    map.remove(&w.key);
                }
            }
        }
        self.blocked.watch.watching_clients -= 1;
    }

    /// `CLIENT_DIRTY_CAS`: a watched key was touched, or expired, since WATCH.
    ///
    /// port of valkey-9.1.2 multi.c:isWatchedKeyExpired
    pub(super) fn watch_is_dirty(&mut self, c: &Client) -> bool {
        let (now, loading) = (self.now_ms, self.loading);
        for w in &c.blocking.watched {
            let touched = self.blocked.watch.keys[w.db as usize]
                .get(&w.key)
                .is_some_and(|e| e.touched > w.since);
            if touched {
                return true;
            }
            if !w.expired
                && self
                    .store
                    .db(w.db)
                    .unwrap()
                    .expire(&w.key)
                    .is_some_and(|t| !loading && expiry::is_due(t, now))
            {
                return true;
            }
        }
        false
    }

    // port of valkey-9.1.2 multi.c:touchWatchedKey
    pub(super) fn touch_watched_key(&mut self, db: u32, key: &[u8]) {
        if self.blocked.watch.keys.is_empty() {
            return;
        }
        if let Some(entry) = self.blocked.watch.keys[db as usize].get_mut(key) {
            self.blocked.watch.clock += 1;
            entry.touched = self.blocked.watch.clock;
        }
    }

    // port of valkey-9.1.2 multi.c:touchAllWatchedKeysInDb
    /// Touches the watched keys of `emptied` that exist in it or in `replaced_with`.
    pub(super) fn touch_all_watched_keys_in_db(
        &mut self,
        emptied: u32,
        replaced_with: Option<u32>,
    ) {
        if self.blocked.watch.keys.is_empty() {
            return;
        }
        let watched: Vec<Vec<u8>> = self.blocked.watch.keys[emptied as usize]
            .keys()
            .cloned()
            .collect();
        for key in watched {
            let exists = self.store.db(emptied).unwrap().contains(&key)
                || replaced_with.is_some_and(|other| self.store.db(other).unwrap().contains(&key));
            if exists {
                self.touch_watched_key(emptied, &key);
            }
        }
    }

    pub(super) fn watching_clients(&self) -> usize {
        self.blocked.watch.watching_clients
    }

    pub(super) fn total_watched_keys(&self) -> usize {
        self.blocked.watch.keys.iter().map(HashMap::len).sum()
    }
}
