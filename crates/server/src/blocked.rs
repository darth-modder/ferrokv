// Copyright (c) 2009-2012, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
//! Blocking operations: a port of `blocked.c` (the list-blocking part) and the timeout table
//! of `timeout.c`.
//!
//! A client that runs `BLPOP` & co on empty keys is parked with its command; the executor
//! re-executes that command when a key it waits for is signalled as ready, in FIFO order per
//! key, after every command (`handleClientsBlockedOnKeys`). Timeouts are served from the event
//! loop (`blockedBeforeSleep`).
use super::list_cmds::list_key_is_list;
use super::*;
use std::collections::{BTreeSet, HashSet, VecDeque};

/// `c->bstate` of a client blocked on keys.
pub(super) struct Blocked {
    /// The blocked command, re-executed when a key is ready (`CLIENT_PENDING_COMMAND`).
    command: Vec<Vec<u8>>,
    db: u32,
    /// The distinct keys the client waits for.
    keys: Vec<Vec<u8>>,
    /// Absolute unix deadline in ms, 0 for none.
    timeout: i64,
    /// Blocked by CLIENT PAUSE (`BLOCKED_POSTPONE`), not on keys.
    postponed: bool,
}

impl Blocked {
    /// Whether this block is a CLIENT PAUSE postponement.
    #[cfg(test)]
    pub(super) fn is_postponed(&self) -> bool {
        self.postponed
    }
}

/// The blocking-related fields of a client.
#[derive(Default)]
pub(super) struct ClientBlocking {
    /// The event-loop token of the client (the key of `Server::clients`).
    pub(super) token: usize,
    /// `CLIENT_DENY_BLOCKING`: inside EXEC or an internal client, blocking commands do not block.
    pub(super) deny_blocking: bool,
    pub(super) state: Option<Blocked>,
    /// `CLIENT_UNBLOCKED`: queued in `unblocked` to process its buffered input.
    pub(super) unblocked: bool,
    /// `CLIENT_REEXECUTING_COMMAND`: the command is being retried after a key became ready.
    pub(super) reexecuting: bool,
    /// `c->bstate->timeout`, kept across re-executions.
    timeout: i64,
    /// A postponed command to run before the buffered input (`CLIENT_PENDING_COMMAND`).
    pub(super) pending: Option<Command>,
    /// `CLIENT NO-TOUCH`: shown as the `T` flag.
    pub(super) no_touch: bool,
}

impl ClientBlocking {
    pub(super) fn with_token(token: usize) -> Self {
        Self {
            token,
            ..Self::default()
        }
    }

    /// The AOF replay client (and other internal clients) never block.
    pub(super) fn for_internal_client() -> Self {
        Self {
            deny_blocking: true,
            ..Self::default()
        }
    }
}

/// The server-wide blocking tables.
pub(super) struct BlockedState {
    /// `db->blocking_keys`: per database, the client ids waiting for a key, oldest first.
    keys: Vec<HashMap<Vec<u8>, VecDeque<u64>>>,
    /// `server.ready_keys` and `db->ready_keys` (the set avoids queueing a key twice).
    ready: Vec<(u32, Vec<u8>)>,
    ready_set: HashSet<(u32, Vec<u8>)>,
    /// `server.clients_timeout_table`: (deadline ms, client id).
    timeouts: BTreeSet<(i64, u64)>,
    /// Blocked client id to its event-loop token (`server.blocked_clients` is its size).
    tokens: HashMap<u64, usize>,
    /// `server.unblocked_clients`: tokens of clients whose buffered input must be processed.
    pub(super) unblocked: VecDeque<usize>,
    /// `in_handling_blocked_clients`.
    in_handling: bool,
    /// CLIENT PAUSE: the end of the pause in unix ms (0 when not paused) and whether it
    /// pauses every command rather than only writes.
    pause_end: i64,
    pause_all: bool,
    /// Clients postponed by the pause, oldest first.
    postponed: VecDeque<u64>,
    /// WATCH bookkeeping lives here to keep the server state in one place.
    pub(super) watch: super::watch::WatchState,
}

impl Default for BlockedState {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockedState {
    /// The per-database tables are sized up front: CLIENT PAUSE postpones clients (they are in
    /// `tokens`) without ever calling `block_for_keys`, and DEBUG RELOAD scans every database.
    pub(super) fn new() -> Self {
        Self {
            keys: (0..DB_COUNT).map(|_| HashMap::new()).collect(),
            ready: Vec::new(),
            ready_set: HashSet::new(),
            timeouts: BTreeSet::new(),
            tokens: HashMap::new(),
            unblocked: VecDeque::new(),
            in_handling: false,
            pause_end: 0,
            pause_all: false,
            postponed: VecDeque::new(),
            watch: super::watch::WatchState::default(),
        }
    }

    pub(super) fn has_ready_keys(&self) -> bool {
        !self.ready.is_empty()
    }
}

/// `getTimeoutFromObjectOrReply` with `UNIT_SECONDS`: the absolute deadline in ms (0 for none).
///
/// port of valkey-9.1.2 timeout.c:getTimeoutFromObjectOrReply
pub(super) fn timeout_from_arg(arg: &[u8], now: i64) -> Result<i64, Vec<u8>> {
    let Some(value) = parse_valkey_long_double(arg) else {
        return Err(err(b"ERR timeout is not a float or out of range"));
    };
    // ftval *= 1000.0 in x87 extended precision, then ceill().
    let thousand = X87DoubleExtended::from_i128(1000).value;
    let ftval = value.mul_r(thousand, Round::NearestTiesToEven).value;
    let max = X87DoubleExtended::from_i128(i64::MAX as i128).value;
    if ftval.partial_cmp(&max) == Some(std::cmp::Ordering::Greater) {
        return Err(err(b"ERR timeout is out of range"));
    }
    let ceiled = ftval.round_to_integral(Round::TowardPositive).value;
    let tval = ceiled.to_i128(128).value;
    if tval < 0 {
        return Err(err(b"ERR timeout is negative"));
    }
    let tval = tval as i64;
    if tval > 0 {
        if tval > i64::MAX - now {
            return Err(err(b"ERR timeout is out of range"));
        }
        return Ok(tval + now);
    }
    Ok(0)
}

impl Server {
    // port of valkey-9.1.2 blocked.c:blockForKeys
    /// Parks `c` on `keys` (all in its database) with the absolute `timeout` deadline. A client
    /// that is re-executing its command keeps its original deadline.
    pub(super) fn block_for_keys(
        &mut self,
        c: &mut Client,
        args: &[Vec<u8>],
        keys: &[Vec<u8>],
        timeout: i64,
    ) {
        let timeout = if c.blocking.reexecuting {
            c.blocking.timeout
        } else {
            timeout
        };
        c.blocking.timeout = timeout;
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(keys.len());
        let mut distinct = Vec::with_capacity(keys.len());
        for key in keys {
            if !seen.insert(key.as_slice()) {
                continue;
            }
            distinct.push(key.clone());
            self.blocked.keys[c.db as usize]
                .entry(key.clone())
                .or_default()
                .push_back(c.id);
        }
        c.blocking.state = Some(Blocked {
            command: args.to_vec(),
            db: c.db,
            keys: distinct,
            timeout,
            postponed: false,
        });
        // port of valkey-9.1.2 blocked.c:blockClient (server.blocked_clients++, timeout table)
        self.blocked.tokens.insert(c.id, c.blocking.token);
        if timeout != 0 {
            self.blocked.timeouts.insert((timeout, c.id));
        }
    }

    // port of valkey-9.1.2 blocked.c:unblockClient
    // port of valkey-9.1.2 blocked.c:unblockClientWaitingData
    // port of valkey-9.1.2 blocked.c:releaseBlockedEntry
    /// Removes `c` from every key list and the timeout table, and returns its blocked state.
    /// With `queue` the client's buffered input is processed before the next sleep.
    fn unblock_client(&mut self, c: &mut Client, queue: bool) -> Option<Blocked> {
        let state = c.blocking.state.take()?;
        for key in &state.keys {
            let map = &mut self.blocked.keys[state.db as usize];
            if let Some(waiters) = map.get_mut(key) {
                if let Some(at) = waiters.iter().position(|id| *id == c.id) {
                    waiters.remove(at);
                }
                if waiters.is_empty() {
                    map.remove(key);
                }
            }
        }
        self.blocked.tokens.remove(&c.id);
        if state.postponed {
            self.blocked.postponed.retain(|id| *id != c.id);
        }
        if state.timeout != 0 {
            self.blocked.timeouts.remove(&(state.timeout, c.id));
        }
        if queue {
            self.queue_client_for_reprocessing(c);
        }
        Some(state)
    }

    // port of valkey-9.1.2 blocked.c:queueClientForReprocessing
    fn queue_client_for_reprocessing(&mut self, c: &mut Client) {
        if !c.blocking.unblocked {
            c.blocking.unblocked = true;
            self.blocked.unblocked.push_back(c.blocking.token);
        }
    }

    /// A client goes away (`freeClient`): drop its blocking state so nothing leaks.
    ///
    /// port of valkey-9.1.2 networking.c:freeClient (unblockClient when blocked)
    pub(super) fn client_disconnected(&mut self, c: &mut Client) {
        self.unblock_client(c, false);
        self.reset_watch(c);
        if c.blocking.unblocked {
            let token = c.blocking.token;
            self.blocked.unblocked.retain(|t| *t != token);
            c.blocking.unblocked = false;
        }
    }

    /// Appends a reply to the client's output, tagged with the propagation offset it waits for.
    pub(super) fn add_reply(&mut self, c: &mut Client, reply: Vec<u8>) {
        if reply.is_empty() {
            return;
        }
        if !network::can_buffer_reply(c.output.len(), reply.len(), network::OUTPUT_BUFFER_LIMIT) {
            c.close_after_reply = true;
            return;
        }
        let end = c.output.len() + reply.len();
        c.output.extend(reply);
        c.held.push((end, self.reply_tag()));
    }

    // port of valkey-9.1.2 blocked.c:updateStatsOnUnblock
    fn update_stats_on_unblock(&mut self, c: &mut Client, rejected: bool) {
        c.commands_processed += 1;
        self.total_commands += 1;
        let stat = self.stats.entry(c.last_command).or_default();
        stat.calls += 1;
        if rejected {
            stat.rejected += 1;
        }
    }

    // port of valkey-9.1.2 blocked.c:unblockClientOnTimeout
    // port of valkey-9.1.2 blocked.c:replyToBlockedClientTimedOut
    pub(super) fn unblock_client_on_timeout(&mut self, c: &mut Client) {
        if c.blocking.state.is_none() {
            return;
        }
        self.add_reply(c, null_array());
        self.update_stats_on_unblock(c, false);
        self.unblock_client(c, true);
    }

    // port of valkey-9.1.2 blocked.c:unblockClientOnError
    pub(super) fn unblock_client_on_error(&mut self, c: &mut Client, message: &str) {
        if c.blocking.state.is_none() {
            return;
        }
        let reply = format!("-{message}\r\n").into_bytes();
        self.record_error_reply(&reply);
        self.add_reply(c, reply);
        self.update_stats_on_unblock(c, true);
        self.unblock_client(c, true);
    }

    // port of valkey-9.1.2 networking.c:clientUnblockCommand
    pub(super) fn client_unblock(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        let mut unblock_error = false;
        if a.len() == 4 {
            if eq(&a[3], b"timeout") {
                unblock_error = false;
            } else if eq(&a[3], b"error") {
                unblock_error = true;
            } else {
                return err(b"ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR");
            }
        }
        let Some(id) = i64v(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        // Only clients blocked on keys are in the table; the caller is never one of them.
        // Clients postponed by CLIENT PAUSE have no timeout callback and are left alone.
        let target = u64::try_from(id)
            .ok()
            .and_then(|id| self.blocked.tokens.get(&id).copied())
            .filter(|token| {
                self.clients
                    .get(token)
                    .is_some_and(|c| c.blocking.state.as_ref().is_some_and(|s| !s.postponed))
            });
        let Some(token) = target else {
            return integer(0);
        };
        let Some(mut c) = self.clients.remove(&token) else {
            return integer(0);
        };
        if unblock_error {
            self.unblock_client_on_error(&mut c, "UNBLOCKED client unblocked via CLIENT UNBLOCK");
        } else {
            self.unblock_client_on_timeout(&mut c);
        }
        self.clients.insert(token, c);
        integer(1)
    }

    // port of valkey-9.1.2 timeout.c:handleBlockedClientsTimeout
    pub(super) fn handle_blocked_clients_timeout(&mut self) {
        self.check_pause_timeout();
        if self.blocked.timeouts.is_empty() {
            return;
        }
        let now = unix_ms();
        while let Some(&(deadline, id)) = self.blocked.timeouts.first() {
            if deadline >= now {
                break; // All the timeouts are in the future.
            }
            self.blocked.timeouts.remove(&(deadline, id));
            let Some(&token) = self.blocked.tokens.get(&id) else {
                continue;
            };
            let Some(mut c) = self.clients.remove(&token) else {
                continue;
            };
            self.unblock_client_on_timeout(&mut c);
            self.clients.insert(token, c);
        }
    }

    /// The earliest deadline in the timeout table, for the event loop's poll timeout.
    pub(super) fn next_block_deadline(&self) -> Option<i64> {
        let timeout = self.blocked.timeouts.first().map(|(deadline, _)| *deadline);
        let pause = (self.blocked.pause_end != 0).then_some(self.blocked.pause_end);
        match (timeout, pause) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    // port of valkey-9.1.2 networking.c:clientPauseCommand
    pub(super) fn client_pause(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        let mut pause_all = true;
        if a.len() == 4 {
            if eq(&a[3], b"write") {
                pause_all = false;
            } else if !eq(&a[3], b"all") {
                return err(b"ERR CLIENT PAUSE mode must be WRITE or ALL");
            }
        }
        // getTimeoutFromObjectOrReply with UNIT_MILLISECONDS.
        let Some(tval) = i64v(&a[2]) else {
            return err(b"ERR timeout is not an integer or out of range");
        };
        if tval < 0 {
            return err(b"ERR timeout is negative");
        }
        let now = self.now_ms;
        let end = if tval > 0 {
            if tval > i64::MAX - now {
                return err(b"ERR timeout is out of range");
            }
            tval + now
        } else {
            0
        };
        // port of valkey-9.1.2 networking.c:pauseClientsByClient and pauseActions: the new
        // actions replace the old ones (WRITE never weakens a pause for ALL), the higher end
        // time is kept, and an end time that is not in the future (CLIENT PAUSE 0) pauses
        // nothing: updatePausedActions clears it at once.
        self.update_paused_actions();
        self.blocked.pause_all = pause_all || self.blocked.pause_all;
        self.blocked.pause_end = self.blocked.pause_end.max(end);
        self.update_paused_actions();
        simple(b"OK")
    }

    // port of valkey-9.1.2 networking.c:clientUnpauseCommand
    pub(super) fn client_unpause(&mut self) -> Vec<u8> {
        self.unpause_actions();
        simple(b"OK")
    }

    // port of valkey-9.1.2 networking.c:unpauseActions
    fn unpause_actions(&mut self) {
        self.blocked.pause_end = 0;
        self.blocked.pause_all = false;
        self.unpause_postponed_clients();
    }

    /// The pause ran out (`checkClientPauseTimeoutAndReturnIfPaused`).
    fn check_pause_timeout(&mut self) {
        if self.blocked.pause_end != 0 && unix_ms() >= self.blocked.pause_end {
            self.unpause_actions();
        }
    }

    // port of valkey-9.1.2 networking.c:isPausedActionsWithUpdate (PAUSE_ACTION_EXPIRE, and
    // PAUSE_ACTION_EVICT, which every CLIENT PAUSE sets alongside the client actions)
    /// Whether expiry and eviction are paused: any CLIENT PAUSE, WRITE or ALL, pauses them.
    pub(super) fn expiry_paused(&mut self) -> bool {
        if self.blocked.pause_end == 0 {
            return false;
        }
        self.update_paused_actions();
        self.blocked.pause_end != 0
    }

    // port of valkey-9.1.2 networking.c:updatePausedActions
    /// A pause whose end time is not after the cached time is cleared and the postponed
    /// clients are reprocessed.
    pub(super) fn update_paused_actions(&mut self) {
        if self.blocked.pause_end != 0 && self.blocked.pause_end <= self.now_ms {
            self.unpause_actions();
        }
    }

    // port of valkey-9.1.2 networking.c:unblockPostponedClients
    fn unpause_postponed_clients(&mut self) {
        while let Some(id) = self.blocked.postponed.pop_front() {
            let Some(&token) = self.blocked.tokens.get(&id) else {
                continue;
            };
            let Some(mut c) = self.clients.remove(&token) else {
                continue;
            };
            if let Some(state) = self.unblock_client(&mut c, true) {
                c.blocking.pending = Some(Command(state.command));
            }
            self.clients.insert(token, c);
        }
    }

    /// A CLIENT PAUSE is in effect (as far as the last check of the clock knows).
    /// 1a: only `pause_applies` reads the pause state; the 1b BUSY/interrupt paths reuse this.
    #[allow(dead_code)]
    pub(super) fn blocked_pause_active(&self) -> bool {
        self.blocked.pause_end != 0
    }

    /// Whether `processCommand` must postpone this command because of CLIENT PAUSE.
    pub(super) fn pause_applies(&self, c: &Client, is_write: bool) -> bool {
        self.blocked.pause_end != 0
            && !c.replica
            && !c.blocking.deny_blocking
            && c.socket.is_some()
            && (self.blocked.pause_all || is_write)
    }

    // port of valkey-9.1.2 blocked.c:blockPostponeClient
    pub(super) fn postpone_client(&mut self, c: &mut Client, args: &[Vec<u8>]) {
        c.blocking.state = Some(Blocked {
            command: args.to_vec(),
            db: c.db,
            keys: Vec::new(),
            timeout: 0,
            postponed: true,
        });
        self.blocked.tokens.insert(c.id, c.blocking.token);
        self.blocked.postponed.push_back(c.id);
    }

    /// `paused_reason`, `paused_actions` and `paused_timeout_milliseconds` of INFO clients.
    pub(super) fn pause_info(&self) -> (&'static str, &'static str, i64) {
        if self.blocked.pause_end == 0 {
            return ("none", "none", 0);
        }
        // port of valkey-9.1.2 networking.c:getPausedActionTimeout (end - server.mstime)
        let remaining = (self.blocked.pause_end - self.now_ms).max(0);
        (
            "client_pause",
            if self.blocked.pause_all {
                "all"
            } else {
                "write"
            },
            remaining,
        )
    }

    // port of valkey-9.1.2 blocked.c:signalKeyAsReady
    /// Queues `key` when a client is blocked on it. Any key creation calls this (`dbAdd`); the
    /// type is checked when the key is served.
    pub(super) fn signal_key_as_ready(&mut self, db: u32, key: &[u8]) {
        if self.blocked.tokens.is_empty() {
            return;
        }
        if !self
            .blocked
            .keys
            .get(db as usize)
            .is_some_and(|m| m.contains_key(key))
        {
            return;
        }
        if self.blocked.ready_set.insert((db, key.to_vec())) {
            self.blocked.ready.push((db, key.to_vec()));
        }
    }

    // port of valkey-9.1.2 db.c:scanDatabaseForReadyKeys
    pub(super) fn scan_database_for_ready_keys(&mut self, db: u32) {
        if self.blocked.tokens.is_empty() {
            return;
        }
        let Some(map) = self.blocked.keys.get(db as usize) else {
            return;
        };
        let waiting: Vec<Vec<u8>> = map.keys().cloned().collect();
        for key in waiting {
            if self.store.db(db).unwrap().contains(&key) {
                self.signal_key_as_ready(db, &key);
            }
        }
    }

    // port of valkey-9.1.2 blocked.c:handleClientsBlockedOnKeys
    pub(super) fn handle_clients_blocked_on_keys(&mut self) {
        // No recursive call: it would break fairness.
        if self.blocked.in_handling || self.blocked.ready.is_empty() {
            return;
        }
        self.blocked.in_handling = true;
        // The clock moves on after the command that made the keys ready (`call` refreshes
        // the cached time at the end of a top-level command), e.g. past DEBUG SLEEP.
        self.update_cached_time();
        // Serving a client may signal new keys (BLMOVE pushes), which are handled in turn.
        while !self.blocked.ready.is_empty() {
            let list = std::mem::take(&mut self.blocked.ready);
            for (db, key) in list {
                self.blocked.ready_set.remove(&(db, key.clone()));
                self.handle_clients_blocked_on_key(db, &key);
            }
        }
        self.blocked.in_handling = false;
    }

    // port of valkey-9.1.2 blocked.c:handleClientsBlockedOnKey
    fn handle_clients_blocked_on_key(&mut self, db: u32, key: &[u8]) {
        // We serve clients in the order they blocked for this key. The ids are a snapshot, so
        // a client that blocks again while being served is not served twice.
        let Some(waiters) = self.blocked.keys.get(db as usize).and_then(|m| m.get(key)) else {
            return;
        };
        let ids: Vec<u64> = waiters.iter().copied().collect();
        for id in ids {
            let waiting = self.blocked.keys[db as usize]
                .get(key)
                .is_some_and(|q| q.front() == Some(&id) || q.contains(&id));
            if !waiting {
                continue;
            }
            // The key must exist with the type the clients block for.
            if !list_key_is_list(self, db, key) {
                continue;
            }
            self.unblock_client_on_key(id);
        }
    }

    // port of valkey-9.1.2 blocked.c:unblockClientOnKey
    fn unblock_client_on_key(&mut self, id: u64) {
        let Some(&token) = self.blocked.tokens.get(&id) else {
            return;
        };
        let Some(mut c) = self.clients.remove(&token) else {
            return;
        };
        if let Some(state) = self.unblock_client(&mut c, false) {
            c.blocking.reexecuting = true;
            let reply = self.process_command(&mut c, Command(state.command));
            c.blocking.reexecuting = false;
            self.add_reply(&mut c, reply);
            if c.blocking.state.is_none() {
                self.queue_client_for_reprocessing(&mut c);
            }
        }
        self.clients.insert(token, c);
    }

    /// `server.blocked_clients`.
    pub(super) fn blocked_clients(&self) -> usize {
        self.blocked.tokens.len()
    }

    /// `clients_in_timeout_table`.
    pub(super) fn clients_in_timeout_table(&self) -> usize {
        self.blocked.timeouts.len()
    }

    /// `total_blocking_keys`.
    pub(super) fn total_blocking_keys(&self) -> usize {
        self.blocked.keys.iter().map(HashMap::len).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeouts_are_parsed_as_long_double_seconds_rounded_up_to_ms() {
        assert_eq!(timeout_from_arg(b"0", 1000), Ok(0));
        assert_eq!(timeout_from_arg(b"1", 1000), Ok(2000));
        assert_eq!(timeout_from_arg(b"0.0001", 1000), Ok(1001));
        assert_eq!(timeout_from_arg(b"0.1", 0), Ok(100));
        assert_eq!(timeout_from_arg(b"1.5e0", 0), Ok(1500));
        // ceill(-0.1) is -0: a tiny negative timeout means "forever", like Valkey.
        assert_eq!(timeout_from_arg(b"-0.0001", 5), Ok(0));
    }

    #[test]
    fn timeout_errors_match_valkey() {
        let bad = |arg: &[u8]| String::from_utf8(timeout_from_arg(arg, 0).unwrap_err()).unwrap();
        assert_eq!(
            bad(b"abc"),
            "-ERR timeout is not a float or out of range\r\n"
        );
        assert_eq!(
            bad(b"nan"),
            "-ERR timeout is not a float or out of range\r\n"
        );
        assert_eq!(bad(b"-1"), "-ERR timeout is negative\r\n");
        assert_eq!(bad(b"-inf"), "-ERR timeout is negative\r\n");
        assert_eq!(bad(b"inf"), "-ERR timeout is out of range\r\n");
        assert_eq!(bad(b"1e30"), "-ERR timeout is out of range\r\n");
        assert_eq!(bad(b"0x7FFFFFFFFFFFFF"), "-ERR timeout is out of range\r\n");
        // deadline + now overflows
        assert!(timeout_from_arg(b"9223372036854775", i64::MAX / 2).is_err());
    }
}
