// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! WATCH / UNWATCH and the optimistic-lock check of EXEC (`multi.c`).
//!
//! Valkey flags every watching client when a key is touched. The executor cannot reach the
//! client that is running the command (it is out of the client table while it runs), so the
//! watch lists live here keyed by client id, and `CLIENT_DIRTY_CAS` is a set of client ids.
use super::*;
use std::collections::HashSet;

/// One client watching a key (`watchedKey`).
struct Watcher {
    client: u64,
    /// The key was already expired when WATCH ran (`wk->expired`).
    expired: bool,
}

pub(super) struct WatchState {
    /// `db->watched_keys`: per database, the clients watching each key, in WATCH order.
    keys: Vec<HashMap<Vec<u8>, Vec<Watcher>>>,
    /// `c->mstate->watched_keys`: the (db, key) pairs each watching client has, in WATCH order.
    clients: HashMap<u64, Vec<(u32, Vec<u8>)>>,
    /// Clients with `CLIENT_DIRTY_CAS`.
    dirty: HashSet<u64>,
}

impl Default for WatchState {
    fn default() -> Self {
        Self {
            keys: (0..DB_COUNT).map(|_| HashMap::new()).collect(),
            clients: HashMap::new(),
            dirty: HashSet::new(),
        }
    }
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
        if self.blocked.watch.dirty.contains(&c.id) {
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
        self.blocked.watch.dirty.remove(&c.id);
        simple(b"OK")
    }

    /// `keyIsExpired(db, key)`: logically expired, never while loading.
    fn watch_key_is_expired(&mut self, db: u32, key: &[u8]) -> bool {
        let (now, loading) = (self.now_ms, self.loading);
        self.store
            .db(db)
            .unwrap()
            .expire(key)
            .is_some_and(|t| !loading && expiry::is_due(t, now))
    }

    // port of valkey-9.1.2 multi.c:watchForKey
    fn watch_for_key(&mut self, c: &mut Client, key: &[u8]) {
        let already = self
            .blocked
            .watch
            .clients
            .get(&c.id)
            .is_some_and(|keys| keys.iter().any(|(db, k)| *db == c.db && k == key));
        if already {
            return; // Key already watched.
        }
        let expired = self.watch_key_is_expired(c.db, key);
        self.blocked.watch.keys[c.db as usize]
            .entry(key.to_vec())
            .or_default()
            .push(Watcher {
                client: c.id,
                expired,
            });
        self.blocked
            .watch
            .clients
            .entry(c.id)
            .or_default()
            .push((c.db, key.to_vec()));
    }

    // port of valkey-9.1.2 multi.c:unwatchAllKeys
    /// Unwatches every key of `c`; cleaning the dirty flag is up to the caller.
    pub(super) fn unwatch_all_keys(&mut self, c: &Client) {
        self.unwatch_client_id(c.id);
    }

    fn unwatch_client_id(&mut self, id: u64) {
        let Some(watched) = self.blocked.watch.clients.remove(&id) else {
            return;
        };
        for (db, key) in watched {
            let map = &mut self.blocked.watch.keys[db as usize];
            if let Some(list) = map.get_mut(&key) {
                list.retain(|w| w.client != id);
                // Kill the entry at all if this was the only client.
                if list.is_empty() {
                    map.remove(&key);
                }
            }
        }
    }

    // port of valkey-9.1.2 multi.c:discardTransaction (unwatchAllKeys, dirty_cas = 0)
    pub(super) fn reset_watch(&mut self, c: &Client) {
        self.unwatch_client_id(c.id);
        self.blocked.watch.dirty.remove(&c.id);
    }

    /// `CLIENT_DIRTY_CAS` as shown by CLIENT LIST (`d`).
    pub(super) fn watch_dirty_flag(&self, c: &Client) -> bool {
        self.blocked.watch.dirty.contains(&c.id)
    }

    /// The number of keys the client watches (`watch=` of CLIENT LIST).
    pub(super) fn watched_key_count(&self, c: &Client) -> usize {
        self.blocked.watch.clients.get(&c.id).map_or(0, Vec::len)
    }

    /// EXEC's check: a watched key was touched, or expired after WATCH ran.
    ///
    /// port of valkey-9.1.2 multi.c:isWatchedKeyExpired
    pub(super) fn watch_is_dirty(&mut self, c: &Client) -> bool {
        if self.blocked.watch.dirty.contains(&c.id) {
            return true;
        }
        let Some(watched) = self.blocked.watch.clients.get(&c.id).cloned() else {
            return false;
        };
        for (db, key) in watched {
            let was_expired = self.blocked.watch.keys[db as usize]
                .get(&key)
                .and_then(|list| list.iter().find(|w| w.client == c.id))
                .is_some_and(|w| w.expired);
            if was_expired {
                continue; // Was expired when WATCH was called.
            }
            if self.watch_key_is_expired(db, &key) {
                self.blocked.watch.dirty.insert(c.id);
                return true;
            }
        }
        false
    }

    // port of valkey-9.1.2 multi.c:touchWatchedKey
    pub(super) fn touch_watched_key(&mut self, db: u32, key: &[u8]) {
        let Some(list) = self.blocked.watch.keys[db as usize].get(key) else {
            return;
        };
        let snapshot: Vec<(u64, bool)> = list.iter().map(|w| (w.client, w.expired)).collect();
        for (client, expired) in snapshot {
            if expired {
                // The key was already expired when WATCH was called.
                if !self.store.db(db).unwrap().contains(key) {
                    // Already expired key is deleted, so logically no change. Clear the
                    // flag. Deleted keys are not flagged as expired.
                    if let Some(w) = self.blocked.watch.keys[db as usize]
                        .get_mut(key)
                        .and_then(|l| l.iter_mut().find(|w| w.client == client))
                    {
                        w.expired = false;
                    }
                    continue;
                }
                break;
            }
            self.blocked.watch.dirty.insert(client);
            // As the client is marked as dirty, there is no point in getting here again in
            // case that key (or others) are modified again.
            self.unwatch_client_id(client);
        }
    }

    // port of valkey-9.1.2 multi.c:touchAllWatchedKeysInDb
    /// Flags the clients watching keys of `emptied` that exist in it or in `replaced_with`.
    pub(super) fn touch_all_watched_keys_in_db(
        &mut self,
        emptied: u32,
        replaced_with: Option<u32>,
    ) {
        let watched: Vec<Vec<u8>> = self.blocked.watch.keys[emptied as usize]
            .keys()
            .cloned()
            .collect();
        for key in watched {
            let exists_in_emptied = self.store.db(emptied).unwrap().contains(&key);
            let exists_in_other =
                replaced_with.is_some_and(|other| self.store.db(other).unwrap().contains(&key));
            if !(exists_in_emptied || exists_in_other) {
                continue;
            }
            let count = self.blocked.watch.keys[emptied as usize]
                .get(&key)
                .map_or(0, Vec::len);
            for at in 0..count {
                let Some(w) = self.blocked.watch.keys[emptied as usize]
                    .get(&key)
                    .and_then(|l| l.get(at))
                else {
                    break;
                };
                let (client, expired) = (w.client, w.expired);
                let set_expired = |s: &mut Self, value: bool| {
                    if let Some(w) = s.blocked.watch.keys[emptied as usize]
                        .get_mut(&key)
                        .and_then(|l| l.get_mut(at))
                    {
                        w.expired = value;
                    }
                };
                if expired {
                    if !exists_in_other {
                        // Expired key now deleted. No logical change. Clear the flag.
                        set_expired(self, false);
                        continue;
                    } else if self.watch_key_is_expired(replaced_with.unwrap(), &key) {
                        continue; // Expired key remains expired.
                    }
                } else if !exists_in_emptied
                    && replaced_with.is_some_and(|other| self.watch_key_is_expired(other, &key))
                {
                    // Non-existing key is replaced with an expired key.
                    set_expired(self, true);
                    continue;
                }
                self.blocked.watch.dirty.insert(client);
            }
        }
    }

    pub(super) fn watching_clients(&self) -> usize {
        self.blocked.watch.clients.len()
    }

    pub(super) fn total_watched_keys(&self) -> usize {
        self.blocked.watch.keys.iter().map(HashMap::len).sum()
    }
}
