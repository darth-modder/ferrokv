// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
use super::config::{NOTIFY_GENERIC, NOTIFY_NEW, NOTIFY_STRING};
use super::*;

/// ADR §2.1 `current`: the client whose command is executing at the top level
/// (the caller for script inner calls; `client` itself in 1a). 1a carries a
/// Copy of exactly the `current`-sourced state `call` reads (db.c:lookupKey);
/// the `&mut Client` half of the split arrives in 1b-ii with the script
/// client.
#[derive(Clone, Copy)]
struct Current {
    no_touch: bool,
}

impl Current {
    fn of(client: &Client) -> Self {
        Self {
            no_touch: client.blocking.no_touch,
        }
    }
}

// Test-only capture of the notice log (2a-iii A8 / `kill_logs_notice`).
#[cfg(test)]
thread_local! {
    static NOTICE_LOG: std::cell::RefCell<Vec<String>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

#[cfg(all(test, not(feature = "snapshot-thread")))]
pub(super) fn take_notice_log() -> Vec<String> {
    NOTICE_LOG.with(|log| std::mem::take(&mut *log.borrow_mut()))
}

/// ADR-0010 (c) step 4b: brackets one command's synchronous L1 capture
/// accounting. A guard covers every early return of `call`; nested EXEC calls
/// keep the outer command's sum (only the outermost publishes).
struct L1CommandGuard;

impl L1CommandGuard {
    fn new() -> Self {
        keyspace::l1_command_begin();
        Self
    }
}

impl Drop for L1CommandGuard {
    fn drop(&mut self) {
        keyspace::l1_command_end();
    }
}

// port of valkey-9.1.2 object.c:objectComputeSize (strings)
fn object_compute_size(layout: &keyspace::ObjectLayout) -> usize {
    let mut size = jemalloc_size_class(layout.object_size);
    if layout.encoding == Encoding::Raw {
        size += layout.sds.map_or_else(
            || Sds::new_len(layout.value_len).bufsize,
            |state| state.bufsize,
        );
    }
    size
}

impl Server {
    pub(super) fn new() -> Self {
        // Starts the BIO_LAZY_FREE equivalent once per process (idempotent).
        keyspace::lazyfree::ensure_started();
        // port of valkey-9.1.2 server.c:7489-7491 (getRandomBytes +
        // hashtableSetHashFunctionSeed): a random per-process seed, so hash
        // iteration order is not attacker-predictable (HashDoS protection).
        // Seeded once (LOW-1): reseeding on every `Server::new` races with
        // tables another test thread already built, changing their hash
        // function mid-test (misses, and aborts in parallel `cargo test`).
        static SEED_ONCE: std::sync::Once = std::sync::Once::new();
        SEED_ONCE.call_once(|| {
            encodings::hashtable::hashtable_set_hash_function_seed(&{
                use std::collections::hash_map::RandomState;
                use std::hash::{BuildHasher, Hasher};
                let mut seed = [0u8; 16];
                for (i, salt) in [0x9E3779B97F4A7C15u64, 0xBF58476D1CE4E5B9u64]
                    .iter()
                    .enumerate()
                {
                    let mut h = RandomState::new().build_hasher();
                    h.write_u64(
                        *salt ^ (std::process::id() as u64).wrapping_mul(0x94D049BB133111EB),
                    );
                    seed[i * 8..(i + 1) * 8].copy_from_slice(&h.finish().to_le_bytes());
                }
                seed
            });
        });
        Self {
            store: KvStore::new(),
            clients: HashMap::new(),
            next_token: 1,
            // Valkey reserves IDs 1 and 2 for its two initial internal clients.
            next_id: 3,
            total_connections_received: 0,
            port: 0,
            started_at: Instant::now(),
            total_commands: 0,
            total_error_replies: 0,
            prev_err_count: 0,
            hits: 0,
            misses: 0,
            expired_keys: 0,
            expired_fields: 0,
            expire_cycle_cpu_milliseconds: 0,
            stats: HashMap::default(),
            error_stats: HashMap::new(),
            propagated: Vec::new(),
            capture_propagation: true,
            replica_count: 0,
            propagation_db: 0,
            last_propagated_db: None,
            pending_propagation: Vec::new(),
            execution_depth: 0,
            force_transaction: false,
            now_ms: 0,
            now_us: 0,
            fsynced_offset: 0,
            shutdown: false,
            random_counter: 0,
            last_slow_expire: Instant::now(),
            last_fast_expire: Instant::now() - Duration::from_millis(2),
            expire_db_cursor: 0,
            expire_fields_first: false,
            rehash_db_cursor: 0,
            expire_cursors: [0; DB_COUNT],
            expire_fields_cursors: [0; DB_COUNT],
            expire_stale_ratio: 0.0,
            expire_time_limit_exit: false,
            active_expire_enabled: true,
            skip_checksum_validation: false,
            config: HashMap::from([
                (b"databases".to_vec(), b"16".to_vec()),
                (b"io-threads".to_vec(), b"1".to_vec()),
                (b"hz".to_vec(), b"10".to_vec()),
                (b"proto-max-bulk-len".to_vec(), b"536870912".to_vec()),
                (b"maxmemory".to_vec(), b"0".to_vec()),
                (b"repl-ping-replica-period".to_vec(), b"10".to_vec()),
                (b"replica-read-only".to_vec(), b"yes".to_vec()),
                (b"notify-keyspace-events".to_vec(), Vec::new()),
                (b"maxmemory-policy".to_vec(), b"noeviction".to_vec()),
                (b"lazyfree-lazy-user-flush".to_vec(), b"yes".to_vec()),
                (b"lazyfree-lazy-eviction".to_vec(), b"yes".to_vec()),
                (b"lazyfree-lazy-expire".to_vec(), b"yes".to_vec()),
                (b"lazyfree-lazy-server-del".to_vec(), b"yes".to_vec()),
                (b"lazyfree-lazy-user-del".to_vec(), b"yes".to_vec()),
                (b"replica-lazy-flush".to_vec(), b"yes".to_vec()),
                (b"appendonly".to_vec(), b"no".to_vec()),
                (b"appendfsync".to_vec(), b"everysec".to_vec()),
                (b"appenddirname".to_vec(), b"appendonlydir".to_vec()),
                (b"appendfilename".to_vec(), b"appendonly.aof".to_vec()),
                (b"aof-load-truncated".to_vec(), b"yes".to_vec()),
                (b"aof-use-rdb-preamble".to_vec(), b"no".to_vec()),
                (b"dbfilename".to_vec(), b"dump.rdb".to_vec()),
                (b"dir".to_vec(), Vec::new()),
                (b"enable-protected-configs".to_vec(), b"no".to_vec()),
                (b"enable-debug-command".to_vec(), b"no".to_vec()),
                (b"rdbcompression".to_vec(), b"yes".to_vec()),
                (b"rdbchecksum".to_vec(), b"yes".to_vec()),
                (b"rdb-version-check".to_vec(), b"strict".to_vec()),
                (b"loglevel".to_vec(), b"notice".to_vec()),
                (b"snapshot-slice-us".to_vec(), b"20".to_vec()),
                (b"snapshot-clone-max-bytes".to_vec(), b"65536".to_vec()),
                (b"snapshot-clone-attach".to_vec(), b"yes".to_vec()),
                (b"snapshot-min-duty-pct".to_vec(), b"5".to_vec()),
                (b"snapshot-pump-cap-us".to_vec(), b"500".to_vec()),
                (b"snapshot-pump-max-us".to_vec(), b"1500".to_vec()),
                (b"rdb-key-save-delay".to_vec(), b"0".to_vec()),
                #[cfg(feature = "gate-g9-throttle")]
                (
                    b"snapshot-test-writer-bytes-per-sec".to_vec(),
                    b"0".to_vec(),
                ),
                (b"hash-max-listpack-entries".to_vec(), b"512".to_vec()),
                (b"hash-max-listpack-value".to_vec(), b"64".to_vec()),
                (b"set-max-intset-entries".to_vec(), b"512".to_vec()),
                (b"set-max-listpack-entries".to_vec(), b"128".to_vec()),
                (b"set-max-listpack-value".to_vec(), b"64".to_vec()),
                (b"list-max-listpack-size".to_vec(), b"-2".to_vec()),
                (b"list-compress-depth".to_vec(), b"0".to_vec()),
                (b"save".to_vec(), Vec::new()),
                (b"shutdown-on-sigint".to_vec(), b"default".to_vec()),
                (b"shutdown-on-sigterm".to_vec(), b"default".to_vec()),
                (b"zset-max-listpack-entries".to_vec(), b"128".to_vec()),
            ]),
            fixture_types: HashMap::new(),
            aof: None,
            loading: false,
            signal_during_load: false,
            snapshot: None,
            #[cfg(test)]
            snapshot_last_run_counters: None,
            clone_attach: snapshot::CLONE_ATTACH_DEFAULT,
            #[cfg(feature = "gate-negative-hooks")]
            gate_negative: gate_negative::Hooks::default(),
            #[cfg(test)]
            snapshot_test_hard_cap: None,
            #[cfg(test)]
            snapshot_test_retire_limit: None,
            #[cfg(test)]
            snapshot_test_hold_clone_pump: false,
            snapshot_dir: std::env::current_dir().unwrap_or_else(|_| ".".into()),
            snapshot_writer_cpu: None,
            snapshot_reader_cpu: None,
            snapshot_slice_us: 20,
            snapshot_min_duty_pct: 5,
            snapshot_pump_cap_us: 500,
            snapshot_pump_max_us: 1500,
            snapshot_backpressure_skipped_ticks: 0,
            snapshot_hardcap_blocked_ticks: 0,
            #[cfg(test)]
            snapshot_last_pump_budget_us: 0,
            snapshot_writer_bytes_done: 0,
            snapshot_counters: [0; 5],
            snapshot_last_start_us: 0,
            snapshot_last_attach_us: 0,
            snapshot_last_clones_attached: 0,
            snapshot_last_attached_bytes: 0,
            snapshot_last_attached_buckets: 0,
            snapshot_last_attached_entries: 0,
            snapshot_clone_done_us: 0,
            snapshot_pump_us_at_clone_done: 0,
            snapshot_traversal_done_us: 0,
            snapshot_clone_done_set: false,
            snapshot_last_run_elapsed_us: 0,
            snapshot_last_traversal_us: 0,
            snapshot_iter_pump_capture_max_us: 0,
            snapshot_iter_hist: [0; SNAPSHOT_ITER_HIST_BUCKETS],
            snapshot_eventloop_iter_max_us: 0,
            snapshot_eventloop_iters_over_10ms: 0,
            eventloop_last_iter_us: 0,
            snapshot_t_last_work_us: 0,
            eventloop_cycles: 0,
            eventloop_duration_sum_us: 0,
            eventloop_duration_cmd_sum_us: 0,
            eventloop_iter_max_us: 0,
            eventloop_iters_over_10ms: 0,
            inst_eventloop_cycles: InstMetric::new(),
            inst_eventloop_duration: InstMetric::new(),
            rdb_last_save_time: unix_ms() / 1000,
            rdb_last_bgsave_ok: true,
            rdb_last_bgsave_time_sec: -1,
            rdb_last_bgsave_error: None,
            rdb_saves: 0,
            rdb_changes_since_last_save: 0,
            rdb_last_load: rdb_load::LoadStats::default(),
            notify_flags: 0,
            caller_local: false,
            published: Vec::new(),
            capture_published: false,
            modified_key_signals: 0,
            blocked: blocked::BlockedState::new(),
        }
    }
    // port of valkey-9.1.2 server.c:updateCachedTime (called once per event-loop iteration, beforeSleep/aeMain)
    pub(super) fn update_cached_time(&mut self) {
        self.now_us = unix_us();
        self.now_ms = self.now_us / 1_000;
        keyspace::set_lru_clock((self.now_ms / 1_000) as u32);
    }

    // ADR-0010 (c) step 4b: one completed event-loop iteration. `iter_us` is
    // the active time (from the poll return to the loop tail), excluding the
    // poll wait, matching Valkey's `el_start`..`beforeSleep` window.
    pub(super) fn update_eventloop_metrics(&mut self, iter_us: u64) {
        self.eventloop_cycles = self.eventloop_cycles.saturating_add(1);
        self.eventloop_duration_sum_us = self.eventloop_duration_sum_us.saturating_add(iter_us);
        self.eventloop_iter_max_us = self.eventloop_iter_max_us.max(iter_us);
        if iter_us > 10_000 {
            self.eventloop_iters_over_10ms = self.eventloop_iters_over_10ms.saturating_add(1);
        }
        // The snapshot-scoped maxima are per run: reset at BGSAVE start, and
        // updated only while a run is active.
        if self.snapshot.is_some() {
            self.snapshot_eventloop_iter_max_us = self.snapshot_eventloop_iter_max_us.max(iter_us);
            if iter_us > 10_000 {
                self.snapshot_eventloop_iters_over_10ms =
                    self.snapshot_eventloop_iters_over_10ms.saturating_add(1);
            }
            let bucket = snapshot_iter_bucket(iter_us);
            self.snapshot_iter_hist[bucket] = self.snapshot_iter_hist[bucket].saturating_add(1);
        }
        // Exposed as the plain `T_last` for the next snapshot tick (4c).
        self.eventloop_last_iter_us = iter_us;
    }

    /// Fold this iteration's real (pump + L1 capture) nanoseconds into
    /// `snapshot_iter_pump_capture_max_us` and drain the per-iteration
    /// accumulators. Called at the event-loop tail (after expiry and rehash),
    /// so those captures land in their own iteration. `had_run` is whether a
    /// run was active when the tick ran.
    pub(super) fn record_snapshot_iter_activity(&mut self, had_run: bool) {
        let (l1_ns, pump_ns) = keyspace::take_iter_snapshot_activity();
        let activity_ns = l1_ns.saturating_add(pump_ns);
        if had_run || self.snapshot.is_some() {
            self.snapshot_iter_pump_capture_max_us = self
                .snapshot_iter_pump_capture_max_us
                .max(activity_ns / 1_000);
        }
        // ADR-0010 (c) 4b fix1b: the pump-exclusive T_last for 4c. The
        // iteration just recorded is `eventloop_last_iter_us`; subtract its
        // pump time so the O3 budget `k*T_last_work` cannot feed on the pump
        // itself. Command and L1 capture time stay in.
        self.snapshot_t_last_work_us = self.eventloop_last_iter_us.saturating_sub(pump_ns / 1_000);
    }

    /// Median iteration duration over the save window, from the power-of-two
    /// histogram (lower-bound of the median bucket; within 2× of the true
    /// median by construction).
    pub(super) fn snapshot_iter_median_us(&self) -> u64 {
        let total: u64 = self.snapshot_iter_hist.iter().sum();
        if total == 0 {
            return 0;
        }
        let target = total.div_ceil(2);
        let mut cumulative = 0u64;
        for (bucket, &count) in self.snapshot_iter_hist.iter().enumerate() {
            cumulative = cumulative.saturating_add(count);
            if cumulative >= target {
                return snapshot_iter_bucket_lower_us(bucket);
            }
        }
        0
    }

    /// Add one top-level command's execution time (`eventloop_duration_cmd_sum`).
    pub(super) fn record_command_duration(&mut self, usec: u64) {
        self.eventloop_duration_cmd_sum_us =
            self.eventloop_duration_cmd_sum_us.saturating_add(usec);
    }

    /// Valkey `serverCron`'s 100 ms instantaneous-metric sampling
    /// (`trackInstantaneousMetric` for EL_CYCLE and EL_DURATION).
    pub(crate) fn sample_instantaneous_metrics_at(&mut self, now_us: u64) {
        self.inst_eventloop_cycles
            .track(self.eventloop_cycles, now_us, 1_000_000);
        self.inst_eventloop_duration.track(
            self.eventloop_duration_sum_us,
            self.eventloop_cycles,
            1,
        );
    }

    pub(super) fn sample_instantaneous_metrics(&mut self) {
        let now = monotonic_us();
        self.sample_instantaneous_metrics_at(now);
    }

    /// Start-of-BGSAVE reset for every per-run snapshot counter (ADR-0010 (c)
    /// 4b). The "last" fields (`snapshot_last_start_us`, `snapshot_last_attach_us`,
    /// `snapshot_last_clones_attached`, `snapshot_last_attached_bytes`,
    /// `snapshot_last_attached_buckets`, `snapshot_last_attached_entries`,
    /// `snapshot_last_run_elapsed_us`,
    /// `snapshot_last_traversal_us`, the `rdb_*` fields and the event-loop
    /// totals) are intentionally untouched here: a failed start leaves the
    /// previous run's coherent last set, and a successful start overwrites
    /// them together as it completes.
    pub(super) fn reset_snapshot_run_metrics(&mut self) {
        keyspace::reset_snapshot_metrics();
        self.snapshot_clone_done_us = 0;
        self.snapshot_pump_us_at_clone_done = 0;
        self.snapshot_traversal_done_us = 0;
        self.snapshot_clone_done_set = false;
        self.snapshot_iter_pump_capture_max_us = 0;
        self.snapshot_iter_hist = [0; SNAPSHOT_ITER_HIST_BUCKETS];
        self.snapshot_eventloop_iter_max_us = 0;
        self.snapshot_eventloop_iters_over_10ms = 0;
    }

    // The typed-key side tables are empty unless a non-string fixture or native collection
    // exists; the per-command key copies for their lookups are skipped while they are.
    pub(super) fn forget_fixture(&mut self, db: u32, key: &[u8]) -> Option<&'static str> {
        if self.fixture_types.is_empty() {
            return None;
        }
        self.fixture_types.remove(&(db, key.to_vec()))
    }
    /// The type name TYPE reports for an existing key: a fixture's, or the keyspace's.
    pub(super) fn type_name(&mut self, db: u32, key: &[u8]) -> &'static str {
        if let Some(kind) = self.fixture_types.get(&(db, key.to_vec())) {
            return kind;
        }
        match self.store.db(db).unwrap().key_type(key) {
            Some(keyspace::ObjType::List) => "list",
            Some(keyspace::ObjType::Set) => "set",
            Some(keyspace::ObjType::Zset) => "zset",
            Some(keyspace::ObjType::Hash) => "hash",
            Some(keyspace::ObjType::String) => "string",
            None => "none",
        }
    }
    /// Whether `key` holds a real (non-string) value object, not a fixture.
    pub(super) fn is_object(&mut self, db: u32, key: &[u8]) -> bool {
        self.store
            .db(db)
            .unwrap()
            .key_type(key)
            .is_some_and(|t| t != keyspace::ObjType::String)
    }
    /// A fixture or a real value object: a key of a type other than string.
    pub(super) fn is_typed(&mut self, db: u32, key: &[u8]) -> bool {
        self.is_fixture(db, key) || self.is_object(db, key)
    }
    fn is_fixture(&self, db: u32, key: &[u8]) -> bool {
        !self.fixture_types.is_empty() && self.fixture_types.contains_key(&(db, key.to_vec()))
    }
    // Whether the `lazyfree-lazy-*` switch `name` is `yes`, read at each site so
    // runtime CONFIG SET changes take effect at once (Valkey's `server.*` flags).
    pub(super) fn lazyfree_enabled(&self, name: &[u8]) -> bool {
        self.config.get(name).is_some_and(|v| eq(v, b"yes"))
    }
    /// Deletes `key` through the keyspace with the async hint set for this one call
    /// (the `async` argument of Valkey's `dbGenericDelete`): when the switch allows it
    /// and the value is over `LAZYFREE_THRESHOLD`, the bio thread frees it.
    pub(super) fn db_delete(&mut self, db: u32, key: &[u8], allow_async: bool) -> bool {
        self.store.db(db).unwrap().set_allow_async(allow_async);
        let done = self.store.db(db).unwrap().delete(key);
        self.store.db(db).unwrap().set_allow_async(false);
        done
    }
    /// Overwrites a string through the keyspace with the async hint set for this one
    /// call (Valkey's `freeObjAsync` arm of `dbSetValue`, owned by `server-del`).
    /// Eight arguments because it mirrors `Db::set_string` plus the hint.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn db_set_string(
        &mut self,
        db: u32,
        key: &[u8],
        value: &[u8],
        expire: Option<i64>,
        kind: StrKind,
        sds: Option<SdsState>,
        allow_async: bool,
    ) {
        self.store.db(db).unwrap().set_allow_async(allow_async);
        self.store
            .db(db)
            .unwrap()
            .set_string(key, value, expire, kind, sds);
        self.store.db(db).unwrap().set_allow_async(false);
    }

    // True when a propagated command would be seen by the AOF, a connected replica or the
    // test capture. port of valkey-9.1.2 server.c:shouldPropagate (alsoPropagate returns before
    // copying argv when the AOF is off and there is no backlog or replica): here the argv
    // copies are not built when nobody would read them.
    fn has_propagation_consumer(&self) -> bool {
        self.aof.is_some() || self.capture_propagation || self.replica_count > 0
    }
    // One change to the dataset: the dirty counter moves by one (server.dirty++); the command is
    // only built and propagated when something would read it.
    pub(super) fn propagate_with(&mut self, build: impl FnOnce() -> Vec<Vec<u8>>) {
        self.rdb_changes_since_last_save += 1;
        self.propagate_uncounted(build);
    }
    // Propagation that leaves the dirty counter to the caller: the per-key counts of
    // multi-key commands and the DEL/UNLINK of an expired key (propagateDeletion does not
    // touch server.dirty).
    pub(super) fn propagate_uncounted(&mut self, build: impl FnOnce() -> Vec<Vec<u8>>) {
        if self.has_propagation_consumer() {
            let command = build();
            self.propagate(command);
        }
    }
    // Prefetch the buckets, then the entries, of the keys of the next buffered commands of one
    // client before they run. port of valkey-9.1.2 memory_prefetch.c (prefetchCommands:
    // the cache misses of a batch of keys overlap). Only
    // commands whose first argument is their key are looked at; a wrong guess is a harmless hint.
    pub(super) fn prefetch_pipeline(&mut self, decoder: &Decoder, db: u32) {
        const BATCH: usize = 16;
        let Some(database) = self.store.db(db) else {
            return;
        };
        let mut hashes = [0u64; BATCH];
        let mut count = 0;
        decoder.peek_commands(BATCH, |name, key| {
            if count < BATCH && prefetches_first_key(name) {
                hashes[count] = database.prefetch_bucket(key);
                count += 1;
            }
        });
        for hash in &hashes[..count] {
            database.prefetch_entry(*hash);
        }
    }
    // port of valkey-9.1.2 server.c:alsoPropagate
    fn propagate(&mut self, command: Vec<Vec<u8>>) {
        if self.execution_depth > 0 {
            self.pending_propagation
                .push((self.propagation_db, command));
        } else {
            self.feed_propagation(Some(self.propagation_db), command);
        }
    }
    // port of valkey-9.1.2 server.c:postExecutionUnitOperations
    // port of valkey-9.1.2 server.c:propagatePendingCommands
    fn begin_execution_unit(&mut self) {
        self.execution_depth += 1;
    }
    fn finish_execution_unit(&mut self) {
        self.execution_depth -= 1;
        if self.execution_depth > 0 {
            return;
        }
        let pending = std::mem::take(&mut self.pending_propagation);
        let transaction = pending.len() > 1 || (self.force_transaction && !pending.is_empty());
        self.force_transaction = false;
        if transaction {
            self.feed_propagation(None, vec![b"MULTI".to_vec()]);
        }
        for (db, command) in pending {
            self.feed_propagation(Some(db), command);
        }
        if transaction {
            self.feed_propagation(None, vec![b"EXEC".to_vec()]);
        }
    }
    // port of valkey-9.1.2 replication.c:replicationFeedReplicas
    fn feed_propagation(&mut self, db: Option<u32>, command: Vec<Vec<u8>>) {
        if let Some(aof) = &mut self.aof {
            aof.feed(db, &command);
        }
        let replicas_connected =
            self.replica_count > 0 && self.clients.values().any(|client| client.replica);
        let tag = self.reply_tag();
        let needs_select = db.is_some_and(|db| self.last_propagated_db != Some(db));
        if needs_select {
            let db = db.unwrap();
            let select = vec![b"SELECT".to_vec(), db.to_string().into_bytes()];
            if replicas_connected {
                let wire = array(&select);
                for client in self.clients.values_mut().filter(|client| client.replica) {
                    client.output.extend_from_slice(&wire);
                    client.held.push((client.output.len(), tag));
                }
            }
            if self.capture_propagation {
                self.propagated.push(select);
            }
            self.last_propagated_db = Some(db);
        }
        if replicas_connected {
            let wire = array(&command);
            for client in self.clients.values_mut().filter(|client| client.replica) {
                client.output.extend_from_slice(&wire);
                client.held.push((client.output.len(), tag));
            }
        }
        if self.capture_propagation {
            self.propagated.push(command);
        }
    }
    // port of valkey-9.1.2 expire.c:checkAlreadyExpired (no import mode or
    // primary_host in FerroKV, so only the loading term applies).
    fn check_already_expired(&self, when: i64) -> bool {
        when <= self.now_ms && !self.loading
    }
    // port of valkey-9.1.2 db.c:propagateDeletion
    pub(super) fn propagate_deletion(&mut self, key: Vec<u8>) {
        let verb = if self
            .config
            .get(b"lazyfree-lazy-expire".as_slice())
            .is_some_and(|v| eq(v, b"yes"))
        {
            b"UNLINK".to_vec()
        } else {
            b"DEL".to_vec()
        };
        self.propagate_uncounted(|| vec![verb, key]);
    }
    // port of valkey-9.1.2 aof.c:flushAppendOnlyFile
    pub(super) fn durability(&mut self) {
        if let Some(aof) = &mut self.aof {
            aof.flush(false, self.now_ms);
            self.fsynced_offset = aof.release_offset();
        }
        self.propagated.clear();
    }
    // port of valkey-9.1.2 server.c:prepareForShutdown (the synchronous half;
    // step 3 calls it from the SHUTDOWN-while-busy path too).
    pub(super) fn finish_shutdown(&mut self) {
        // M2: abort and join the snapshot writer **before** the AOF shutdown.
        // The AOF thread is independent, but aborting the snapshot first makes
        // the inventory's `after-open()==0` claim true for the AOF join and
        // its synchronous `sync_data()`: both now run with no clone open. It
        // also keeps the "nothing submits past this point" contract: every
        // snapshot-writer `discard_queued` submit happens-before the AOF
        // shutdown and the lazyfree drain below. Ordering AOF after the
        // snapshot does not change AOF semantics: the snapshot abort writes no
        // AOF, and the buffered AOF bytes are still flushed and fsynced.
        self.abort_snapshot_for_shutdown();
        if let Some(aof) = &mut self.aof {
            aof.shutdown(self.now_ms);
        }
        // Join the bio thread after the queue drains (a later `submit` would
        // respawn it, but nothing submits past this point), so no thread
        // outlives the process. Valkey does not drain here — its SHUTDOWN leaves
        // queued bio jobs behind — but an orderly drain keeps every handed-off
        // free (and its allocator accounting) complete at exit.
        //
        // The contract "nothing submits past this point" is established by the
        // order above: `abort_snapshot_for_shutdown` aborts and joins the
        // snapshot writer first, so any `discard_queued` submit from a failing
        // writer happens-before the lazyfree drain, and no detached writer
        // (`StreamHandle::drop`) is left that could submit afterwards. The
        // event loop itself runs no more commands after this.
        keyspace::lazyfree::shutdown();
    }

    /// Perform a signal-requested shutdown with `prepareForShutdown`
    /// semantics (`SHUTDOWN_NOFLAGS` unless `shutdown-on-sig*` asks
    /// otherwise) and return the process exit code. valkey-9.1.2
    /// server.c:serverCron calls `prepareForShutdown` from the cron context
    /// for exactly this reason: the handler itself only sets `shutdown_asap`.
    // port of valkey-9.1.2 server.c:prepareForShutdown
    pub(super) fn shutdown_on_signal(&mut self, sig: i32, immediate: bool) -> Option<i32> {
        let name = if sig == platform::signals::SIGINT {
            "SIGINT"
        } else {
            "SIGTERM"
        };
        // server.c:prepareForShutdown forces NOSAVE when the server is loading;
        // the loading is synchronous here, so the signal may have arrived
        // before the load finished and be consumed just after it.
        let during_load = self.loading || self.signal_during_load;
        self.signal_during_load = false;
        if during_load {
            self.log_warning("Received shutdown signal during loading, scheduling shutdown.");
        } else {
            self.log_warning(&format!("Received {name} scheduling shutdown..."));
        }
        if immediate {
            // valkey-9.1.2 server.c:sigShutdownHandler: the second SIGINT
            // exits without persisting. Abort and join the (now abort-aware)
            // writer so no temp file or torn dump is left behind, but do not
            // wait for the AOF join or drain the lazyfree queue: Valkey exits
            // from the handler, and a large queued free must not delay it.
            self.log_warning("You insist... exiting now.");
            self.abort_snapshot_for_shutdown();
            return Some(1);
        }
        platform::signals::begin_shutdown();
        let flags = self.signal_shutdown_flags(sig, during_load);
        self.log_notice("User requested shutdown...");
        if self.snapshot_active() {
            self.log_warning("There is a child saving an .rdb. Killing it!");
            self.abort_snapshot_for_shutdown();
        }
        let nosave = flags & config::SHUTDOWN_NOSAVE != 0;
        let force = flags & config::SHUTDOWN_FORCE != 0;
        let save = flags & config::SHUTDOWN_SAVE != 0 || (!nosave && self.save_points_configured());
        if save {
            self.log_notice("Saving the final RDB snapshot before exiting.");
            if self.save_rdb().is_err() {
                if platform::signals::immediate_exit_requested() {
                    self.log_warning("You insist... exiting now.");
                    self.abort_snapshot_for_shutdown();
                    return Some(1);
                }
                if !force {
                    // server.c:finishShutdown's `error:` path: log, cancel the
                    // shutdown and keep serving. Nothing irreversible (AOF
                    // shutdown, lazyfree drain) may have run before the save.
                    self.log_warning("Error trying to save the DB, can't exit.");
                    self.log_warning(
                        "Errors trying to shut down the server. Check the logs for more information.",
                    );
                    // `clear()` leaves a second-SIGINT insist for us to
                    // consume: Valkey's handler wins and exits 1 even while
                    // finishShutdown is cancelling the shutdown.
                    self.cancel_signal_shutdown();
                    if platform::signals::take_immediate_exit() {
                        self.log_warning("You insist... exiting now.");
                        self.abort_snapshot_for_shutdown();
                        return Some(1);
                    }
                    return None;
                }
                self.log_warning("Error trying to save the DB. Exit anyway.");
            } else if platform::signals::immediate_exit_requested() {
                // A second SIGINT that lands after the save completed but
                // before process::exit must still be exit 1 (Valkey exits
                // from the handler). Abort only: skip the AOF join and drain.
                self.log_warning("You insist... exiting now.");
                self.abort_snapshot_for_shutdown();
                return Some(1);
            }
        }
        self.log_warning("FerroKV is now ready to exit, bye bye...");
        self.finish_shutdown();
        // Re-check after the final cleanup: the window between save_rdb
        // returning Ok and process::exit is the racy one the review called out.
        if platform::signals::immediate_exit_requested() {
            self.log_warning("You insist... exiting now.");
            return Some(1);
        }
        Some(0)
    }

    /// Cancel a shutdown whose final save failed
    /// (valkey-9.1.2 server.c:cancelShutdown): clear the pending signal latch
    /// and keep serving. The active snapshot was already killed before the
    /// save, exactly as Valkey's `finishShutdown` kills the RDB child before
    /// `rdbSave`. A second-SIGINT insist is deliberately left in place for the
    /// caller (`signals::clear` does not consume it).
    fn cancel_signal_shutdown(&mut self) {
        self.signal_during_load = false;
        platform::signals::clear();
    }

    /// `shutdown-on-sigint`/`shutdown-on-sigterm` for `sig`; while loading (or
    /// if the signal arrived during the load), force `SHUTDOWN_NOSAVE`
    /// (server.c:prepareForShutdown).
    fn signal_shutdown_flags(&self, sig: i32, during_load: bool) -> i32 {
        let name: &[u8] = if sig == platform::signals::SIGINT {
            b"shutdown-on-sigint"
        } else {
            b"shutdown-on-sigterm"
        };
        let mut flags = self
            .config
            .get(name)
            .map_or(config::SHUTDOWN_NOFLAGS, |value| {
                config::shutdown_flags(value)
            });
        if during_load {
            flags = (flags & !config::SHUTDOWN_SAVE) | config::SHUTDOWN_NOSAVE;
        }
        flags
    }

    /// Whether the `save` config holds at least one save point
    /// (`server.saveparamslen > 0`).
    fn save_points_configured(&self) -> bool {
        self.config.get(b"save".as_slice()).is_some_and(|value| {
            config::parse_save_points(value).is_some_and(|points| !points.is_empty())
        })
    }

    /// Offset-tagged release: a reply produced now depends on every AOF byte
    // fed so far and is released when the durable offset reaches the tag.
    pub(super) fn reply_tag(&self) -> u64 {
        self.aof.as_ref().map_or(0, aof::Aof::reply_tag)
    }
    pub(super) fn save_stats(&mut self) -> SavedStats {
        SavedStats {
            total_commands: self.total_commands,
            total_error_replies: self.total_error_replies,
            prev_err_count: self.prev_err_count,
            hits: self.hits,
            misses: self.misses,
            expired_keys: self.expired_keys,
            expired_fields: self.expired_fields,
            expire_cycle_cpu_milliseconds: self.expire_cycle_cpu_milliseconds,
            stats: std::mem::take(&mut self.stats),
            error_stats: std::mem::take(&mut self.error_stats),
        }
    }
    pub(super) fn restore_stats(&mut self, saved: SavedStats) {
        self.total_commands = saved.total_commands;
        self.total_error_replies = saved.total_error_replies;
        self.prev_err_count = saved.prev_err_count;
        self.hits = saved.hits;
        self.misses = saved.misses;
        self.expired_keys = saved.expired_keys;
        self.expired_fields = saved.expired_fields;
        self.expire_cycle_cpu_milliseconds = saved.expire_cycle_cpu_milliseconds;
        self.stats = saved.stats;
        self.error_stats = saved.error_stats;
    }
    // port of valkey-9.1.2 server.c:processCommand (disk-error rejection)
    // port of valkey-9.1.2 server.c:writeCommandsDeniedByDiskError
    // port of valkey-9.1.2 server.c:writeCommandsGetDiskErrorMessage
    fn reject_if_disk_error(
        &mut self,
        client: &mut Client,
        args: &[Vec<u8>],
        command_is_write: bool,
    ) -> Option<Vec<u8>> {
        let errno = self.aof.as_mut()?.disk_error()?;
        let is_exec = eq(&args[0], b"exec");
        let mut is_write = command_is_write;
        if is_exec && client.transaction.is_some() {
            // port of valkey-9.1.2 server.c:processCommand (EXEC reads mstate.cmd_flags).
            is_write = client.mstate_flags & CMD_WRITE != 0;
            // A CAS-dirty transaction keeps its queued commands in 1a (the
            // touching client cannot reach the queued vec), so the flags
            // still describe the queue; a dirty_exec transaction was reset
            // by flagTransaction, so both sides are empty. Either way the
            // scan agrees with the flags.
            debug_assert_eq!(
                is_write,
                client.transaction.as_ref().is_some_and(|queued| {
                    queued
                        .iter()
                        .any(|c| aof::command_flags(&c.0).unwrap_or(false))
                }),
                "mstate WRITE accumulation disagrees with the loader table scan"
            );
            // A CAS-dirty EXEC is not denied by the disk error: Valkey
            // cleared the MULTI state at touch time (count = 0, flags = 0),
            // so EXEC is read-only there and falls through to the null
            // array below. 1a cannot clear at touch time, so clear the
            // EXEC's write-ness here instead.
            if self.watch_dirty_flag(client) {
                is_write = false;
            }
        }
        if !(is_write || eq(&args[0], b"ping")) {
            return None;
        }
        let message = format!(
            "MISCONF Errors writing to the AOF file: {}",
            aof::strerror_code(errno)
        );
        // rejectCommandSds: flagTransaction, and EXEC aborts the transaction.
        if client.transaction.is_some() && !is_exec {
            Self::flag_transaction_dirty(client);
        }
        if is_exec {
            client.transaction = None;
            client.mstate_flags = 0;
            client.transaction_dirty = false;
            // L-3: Valkey's execCommandAbort runs discardTransaction, which
            // unwatches. 1a delta #3 (main kept the watch here).
            self.reset_watch(client);
            return Some(err(format!(
                "EXECABORT Transaction discarded because of: {message}"
            )
            .as_bytes()));
        }
        Some(err(message.as_bytes()))
    }
    pub(super) fn expire_cycle(&mut self, slow: bool) {
        // port of valkey-9.1.2 server.c:databasesCron: no active expiry while loading
        if !self.active_expire_enabled || self.loading {
            return;
        }
        // port of valkey-9.1.2 expire.c:activeExpireCycle (isPausedActionsWithUpdate)
        if self.expiry_paused() {
            return;
        }
        if !slow && !self.expire_time_limit_exit && self.expire_stale_ratio < 0.25 {
            return;
        }
        let now = self.now_ms;
        let budget = expiry::cycle_budget(slow);
        let started = Instant::now();
        let (mut sampled, mut expired_total) = (0usize, 0usize);
        self.expire_time_limit_exit = false;
        // port of valkey-9.1.2 expire.c:activeExpireCycle (431-505): the KEYS
        // and FIELDS jobs alternate priority each call.
        let fields_first = self.expire_fields_first;
        self.expire_fields_first = !fields_first;
        if fields_first {
            let (s, e) = self.expire_cycle_fields(now, &started, &budget);
            sampled += s;
            expired_total += e;
        }
        // port of valkey-9.1.2 expire.c:activeExpireCycleJob (`int iteration =
        // 0`, expire.c:219; `iteration++`, expire.c:308): one iteration is a
        // sampling batch of up to ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP (20) keys
        // (expire.c:122, 322) and the counter is global across the DBs visited
        // by this cycle call.
        let mut iteration = 0usize;
        let mut visited_dbs = 0;
        while visited_dbs < DB_COUNT {
            let i = self.expire_db_cursor;
            let (mut db_sampled, mut db_expired, mut buckets) = (0usize, 0usize, 0usize);
            // port of valkey-9.1.2 expire.c:activeExpireCycle (expireScanData
            // `ttl_sum`/`ttl_samples` and `update_avg_ttl_times`, expire.c:130-160,
            // 337-398): accumulate the TTLs of keys not yet expired and fold a
            // sample into the DB's running avg_ttl estimate (expire.c:52-53).
            // INFO reads the estimate, so no keyspace walk is needed.
            let (mut ttl_sum, mut ttl_samples, mut update_avg_ttl_times) = (0i64, 0usize, 0usize);
            // FerroKV scans one hash bucket per loop turn, while C scans whole
            // buckets until a batch of `num` (<=20) keys or `num * 10` buckets
            // is reached (expire.c:334-349). Accumulate the bucket results into
            // that C batch and close it at 20 keys or when this DB is about to
            // exit (`!repeat`).
            let mut batch_sampled = 0usize;
            let mut batch_had_ttl = false;
            let db_done = loop {
                if started.elapsed() >= budget {
                    self.expire_time_limit_exit = true;
                    break false;
                }
                // port of valkey-9.1.2 expire.c:311-313: at the top of each
                // do-loop iteration an empty expires index clears avg_ttl and
                // stops the DB. C increments `iteration` before this check.
                if self
                    .store
                    .db(i as u32)
                    .expect("database index")
                    .expire_count()
                    == 0
                {
                    self.store
                        .db(i as u32)
                        .expect("database index")
                        .reset_avg_ttl();
                    iteration += 1;
                    // The DB is done for this visit; advance to the next one.
                    break true;
                }
                let mut expired = Vec::new();
                let sampled_before = db_sampled;
                let origin_ttl_samples = ttl_samples;
                self.expire_cursors[i] = self
                    .store
                    .db(i as u32)
                    .expect("database index")
                    .scan_expiring(self.expire_cursors[i], |_, key, deadline| {
                        db_sampled += 1;
                        if expiry::is_due(deadline, now) {
                            db_expired += 1;
                            expired.push(key.to_vec());
                        } else {
                            // Keys yet not expired feed the average (expire.c:154-158).
                            // C's `ttl_sum` is a `long long` sum, so near-`i64::MAX`
                            // deadlines wrap instead of panicking in a debug build
                            // (Opus §6.1).
                            ttl_sum = ttl_sum.wrapping_add(deadline.wrapping_sub(now));
                            ttl_samples += 1;
                        }
                    });
                buckets += 1;
                let scanned = db_sampled - sampled_before;
                batch_sampled += scanned;
                if ttl_samples > origin_ttl_samples {
                    // expire.c:354: this batch contributed ttl_samples.
                    batch_had_ttl = true;
                }
                sampled += scanned;
                expired_total += expired.len();
                self.expired_keys += expired.len() as u64;
                // port of valkey-9.1.2 db.c:deleteExpiredKeyAndPropagate in the active
                // cycle: `server.lazyfree_lazy_expire` picks sync vs async per key.
                let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-expire");
                for key in expired {
                    self.db_delete(i as u32, &key, allow_async);
                    self.forget_fixture(i as u32, &key);
                    self.propagation_db = i as u32;
                    self.key_deleted(i as u32, key, notify::EXPIRED, false);
                }
                let cursor_done = self.expire_cursors[i] == 0;
                let enough_samples = db_sampled >= 20;
                let acceptable_stale = enough_samples && db_expired * 4 <= db_sampled;
                let sample_limit = db_sampled >= 20 || buckets >= 200;
                let stop = cursor_done || acceptable_stale || sample_limit;
                // Close the current sampling batch. `stop` is FerroKV's `!repeat`,
                // so `(iteration & 0xf) == 0 || stop` is the fold point of
                // expire.c:366-394 with the same factor index:
                // `update_avg_ttl_times` counts ttl-bearing batches since the
                // previous fold and is reset only by a fold (expire.c:354, 396).
                if batch_sampled >= 20 || stop {
                    iteration += 1;
                    if batch_had_ttl {
                        update_avg_ttl_times += 1;
                    }
                    batch_sampled = 0;
                    batch_had_ttl = false;
                    if ((iteration & 0xf) == 0 || stop) && ttl_samples > 0 {
                        let sample_avg = ttl_sum / ttl_samples as i64;
                        self.store
                            .db(i as u32)
                            .expect("database index")
                            .observe_avg_ttl(sample_avg, update_avg_ttl_times);
                        update_avg_ttl_times = 0;
                        ttl_sum = 0;
                        ttl_samples = 0;
                    }
                }
                if stop {
                    break cursor_done;
                }
            };
            if self.expire_time_limit_exit {
                break;
            }
            if db_done || db_sampled >= 20 || buckets >= 200 {
                self.expire_db_cursor = (i + 1) % DB_COUNT;
                visited_dbs += 1;
            }
            if db_sampled >= 20 && db_expired * 4 > db_sampled && !db_done {
                continue;
            }
        }
        if !fields_first && !self.expire_time_limit_exit {
            let (s, e) = self.expire_cycle_fields(now, &started, &budget);
            sampled += s;
            expired_total += e;
        }
        self.expire_stale_ratio = if sampled == 0 {
            0.0
        } else {
            expired_total as f64 / sampled as f64
        };
        // port of valkey-9.1.2 expire.c:activeExpireCycle
        // (`stat_expire_cycle_time_used`): the cycle's CPU time.
        self.expire_cycle_cpu_milliseconds += started.elapsed().as_millis() as u64;
    }

    // port of valkey-9.1.2 expire.c:activeExpireCycleJob (JOB_TYPE_FIELDS) +
    // db.c:dbReclaimExpiredFields: samples the volatile-key index and reclaims
    // expired fields under the cycle budget. Runs inside an execution unit per
    // key and signals the key, like C; the snapshot clone/claim path applies
    // because reclamation goes through the normal write handle (E4).
    fn expire_cycle_fields(
        &mut self,
        now: i64,
        started: &Instant,
        budget: &Duration,
    ) -> (usize, usize) {
        // port of valkey-9.1.2 expire.c:activeExpireCycleJob (FIELDS):
        // `keys_per_loop` samples per DB, `max_entries` fields per key.
        const KEYS_PER_LOOP: usize = 20;
        const MAX_ENTRIES: usize = KEYS_PER_LOOP * 4;
        let (mut sampled, mut expired_total) = (0usize, 0usize);
        let loading = self.loading;
        for db_index in 0..DB_COUNT {
            if started.elapsed() >= *budget {
                self.expire_time_limit_exit = true;
                break;
            }
            let cursor_before = self.expire_fields_cursors[db_index];
            let (keys, next) = self
                .store
                .db(db_index as u32)
                .expect("database index")
                .sample_volatile_keys(cursor_before, KEYS_PER_LOOP);
            self.expire_fields_cursors[db_index] = next;
            if keys.is_empty() {
                continue;
            }
            // port of valkey-9.1.2 expire.c:activeExpireCycleJob
            // (`has_more_expired_entries`, expire.c:173,343-344): a key that
            // reclaimed exactly the per-key budget may hold more expired
            // fields, so the cursor holds instead of advancing past it.
            let mut has_more = false;
            for key in keys {
                if started.elapsed() >= *budget {
                    self.expire_time_limit_exit = true;
                    break;
                }
                sampled += 1;
                // E4: the write handle applies the snapshot rule (clone or
                // claim) exactly like any other write.
                let reclaimed = keyspace::hash::with_hash_now(now, || {
                    use keyspace::hash::HashWriteLookup;
                    let database = self.store.db(db_index as u32).expect("database index");
                    match database
                        .lookup_hash_write_unless_due(&key, |t| !loading && expiry::is_due(t, now))
                    {
                        HashWriteLookup::Hash(mut w) => {
                            let names = w.remove_expired(now, MAX_ENTRIES);
                            let emptied = w.is_empty();
                            let has = w.has_volatile();
                            Some((names, emptied, has))
                        }
                        HashWriteLookup::Missing
                        | HashWriteLookup::Due
                        | HashWriteLookup::WrongType => None,
                    }
                });
                let Some((names, emptied, has)) = reclaimed else {
                    // Gone, key-expired or wrong type: drop the tracking.
                    self.store
                        .db(db_index as u32)
                        .expect("database index")
                        .untrack_key_with_volatile_items(&key);
                    continue;
                };
                if names.is_empty() {
                    // Nothing due: keep the tracking (fields may expire later).
                    continue;
                }
                // port of valkey-9.1.2 expire.c:fieldExpireScanCallback: the
                // job counts keys with expired fields (never fields), so the
                // stale ratio stays a fraction.
                expired_total += 1;
                self.expired_fields += names.len() as u64;
                has_more |= names.len() == MAX_ENTRIES;
                self.store
                    .db(db_index as u32)
                    .expect("database index")
                    .update_volatile_tracking(&key, has && !emptied);
                // port of valkey-9.1.2 db.c:dbReclaimExpiredFields: one
                // batched HDEL per batch, `hexpired` (NOTIFY_EXPIRED), and
                // `del` + propagation when the hash emptied.
                self.begin_execution_unit();
                self.propagation_db = db_index as u32;
                self.propagate_fields_deletion(&key, &names);
                self.notify_keyspace_event(notify::ACTIVE_EXPIRED, &key, db_index as u32);
                if emptied {
                    let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-expire");
                    self.db_delete(db_index as u32, &key, allow_async);
                    self.forget_fixture(db_index as u32, &key);
                    self.propagate_deletion(key.clone());
                    self.notify_keyspace_event(notify::DEL, &key, db_index as u32);
                }
                self.signal_modified_key(db_index as u32, &key);
                self.finish_execution_unit();
            }
            if has_more {
                self.expire_fields_cursors[db_index] = cursor_before;
            }
        }
        (sampled, expired_total)
    }
    // port of valkey-9.1.2 server.c:lookupCommand
    // port of valkey-9.1.2 server.c:commandCheckExistence
    // port of valkey-9.1.2 server.c:commandCheckArity
    // Returns the full command name (`config|set` for subcommands). A command
    // that is not found is not counted anywhere; a bad arity is a rejected call.
    fn lookup_command(
        &mut self,
        args: &[Vec<u8>],
        last: &mut &'static str,
    ) -> Result<&'static CommandInfo, Vec<u8>> {
        *last = "";
        // Command names are short; a longer name cannot be a known command.
        let mut buffer = [0u8; 64];
        let lowered = |name: &[u8], out: &mut [u8]| -> Option<usize> {
            (name.len() <= out.len()).then(|| {
                for (slot, byte) in out.iter_mut().zip(name) {
                    *slot = byte.to_ascii_lowercase();
                }
                name.len()
            })
        };
        let base_len = lowered(&args[0], &mut buffer);
        let Some(base_info) = base_len.and_then(|len| lookup_routed(&buffer[..len])) else {
            return Err(unknown_command(args));
        };
        let info = if base_info.container && args.len() >= 2 {
            let full_len = base_info.base.len() + 1 + args[1].len();
            let mut full = [0u8; 96];
            let found = (full_len <= full.len())
                .then(|| {
                    full[..base_info.base.len()].copy_from_slice(base_info.base.as_bytes());
                    full[base_info.base.len()] = b'|';
                    let start = base_info.base.len() + 1;
                    lowered(&args[1], &mut full[start..full_len])?;
                    lookup_routed(&full[..full_len])
                })
                .flatten();
            let Some(found) = found else {
                let mut text = String::from_utf8_lossy(&args[1]).into_owned();
                text.truncate(
                    text.char_indices()
                        .nth(128)
                        .map_or(text.len(), |(at, _)| at),
                );
                return Err(err(format!(
                    "ERR unknown subcommand '{text}'. Try {} HELP.",
                    base_info.base.to_ascii_uppercase()
                )
                .as_bytes()));
            };
            found
        } else {
            base_info
        };
        // c->lastcmd is set before the arity check (server.c:processCommand).
        *last = info.full;
        let argc = args.len() as i32;
        if (info.arity > 0 && info.arity != argc) || argc < -info.arity {
            self.stats.entry(info.full).or_default().rejected += 1;
            return Err(arity(info.full));
        }
        Ok(info)
    }
    // port of valkey-9.1.2 multi.c:flagTransaction (dirty half): mark the
    // transaction aborted and reset the MULTI state (count = 0) via
    // resetClientMultiState, so EXEC pause/disk-error decisions no longer
    // see the never-to-run commands.
    // 1a delta #2 (M1): main kept the queued flags, so an EXEC after a
    // queue-time error was postponed/denied on flags Valkey clears; now it
    // fails fast with EXECABORT like Valkey.
    fn flag_transaction_dirty(client: &mut Client) {
        client.transaction_dirty = true;
        client.mstate_flags = 0;
        if let Some(queued) = client.transaction.as_mut() {
            queued.clear();
        }
    }
    pub(super) fn process_command(&mut self, client: &mut Client, command: Command) -> Vec<u8> {
        let Some(cmd) = command.0.first() else {
            return err(b"ERR empty command");
        };
        let _ = cmd;
        let args = &command.0;
        self.caller_local = client.is_local;
        let looked_up = match self.lookup_command(args, &mut client.last_command) {
            // port of valkey-9.1.2 server.c:processCommand (CMD_PROTECTED: DEBUG needs
            // enable-debug-command, checked with config.c:allowProtectedAction)
            Ok(info)
                if info.base == "debug"
                    && !self.allow_protected_action(b"enable-debug-command", self.caller_local) =>
            {
                Err(err(
                    b"ERR DEBUG command not allowed. If the enable-debug-command option is set to \"local\", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server.",
                ))
            }
            other => other,
        };
        let info = match looked_up {
            Ok(info) => info,
            Err(reply) => {
                // port of valkey-9.1.2 server.c:rejectCommand
                self.record_error_reply(&reply);
                if eq(&args[0], b"exec") && client.transaction.take().is_some() {
                    client.mstate_flags = 0;
                    client.transaction_dirty = false;
                    self.reset_watch(client);
                    return err(format!(
                        "EXECABORT Transaction discarded because of: {}",
                        String::from_utf8_lossy(&reply[1..reply.len() - 2])
                    )
                    .as_bytes());
                }
                if client.transaction.is_some() {
                    Self::flag_transaction_dirty(client);
                }
                return reply;
            }
        };
        // port of valkey-9.1.2 server.c:processCommand (getCommandFlags: EXEC reads the
        // accumulated MULTI flags with the table flags; the eval/fcall adjustments arrive
        // in 1b).
        let is_exec = info.base == "exec" && client.transaction.is_some();
        let mut combined_flags = info.flags;
        if is_exec {
            combined_flags |= client.mstate_flags;
        }
        if let Some(rejected) =
            self.reject_if_disk_error(client, args, combined_flags & CMD_WRITE != 0)
        {
            self.record_error_reply(&rejected);
            self.stats.entry(info.full).or_default().rejected += 1;
            self.total_commands += 1;
            return rejected;
        }
        // port of valkey-9.1.2 server.c:processCommand (CLIENT PAUSE postpones the command)
        let may_replicate = combined_flags & (CMD_WRITE | CMD_MAY_REPLICATE) != 0;
        if self.pause_applies(client, may_replicate) {
            self.postpone_client(client, args);
            return Vec::new();
        }
        client.commands_processed += 1;
        self.propagation_db = client.db;
        // port of valkey-9.1.2 server.c:call (cmd_time_snapshot = server.mstime, the time cached
        // by updateCachedTime once per event-loop iteration; no clock read per command)
        if self.now_ms == 0 {
            self.update_cached_time();
        }
        client.last_interaction = self.now_ms / 1000;
        // port of valkey-9.1.2 server.c:enterExecutionUnit (lrulfu_updateClockAndPolicy)
        // port of valkey-9.1.2 db.c:lookupKey: a CLIENT NO-TOUCH client's commands, except
        // TOUCH, leave the LRU/LFU word of the keys they read or write alone.
        keyspace::set_no_touch(client.blocking.no_touch && info.base != "touch");
        // port of valkey-9.1.2 multi.c:queueMultiCommand
        let name = CommandName(info.base);
        // port of valkey-9.1.2 server.c:processCommand (CMD_NO_MULTI)
        if matches!(name.as_str(), "watch" | "multi") && client.transaction.is_some() {
            Self::flag_transaction_dirty(client);
            let reply = err(format!(
                "ERR Command '{}' not allowed inside a transaction",
                info.full
            )
            .as_bytes());
            self.record_error_reply(&reply);
            self.stats.entry(info.full).or_default().rejected += 1;
            return reply;
        }
        if !matches!(name.as_str(), "multi" | "exec" | "discard") {
            if client.transaction.is_some()
                && (client.transaction_dirty || self.watch_dirty_flag(client))
            {
                // port of valkey-9.1.2 multi.c:queueMultiCommand: once
                // dirty_cas or dirty_exec is set the command is dropped (the
                // +QUEUED reply stays) and no MULTI flags accumulate. 1a
                // delta #2.
                return simple(b"QUEUED");
            }
            if let Some(queued) = client.transaction.as_mut() {
                queued.push(command);
                client.mstate_flags |= info.flags;
                return simple(b"QUEUED");
            }
        }
        // port of valkey-9.1.2 server.c:call (M6): ADR §2.1 `call(current,
        // client, …)`. 1a has one top-level client, so `current` is a Copy of
        // exactly the `current`-sourced state `call` reads (db.c:lookupKey:
        // NO-TOUCH comes from the current client plus the executing
        // command); the `&mut Client` half of the split, with its
        // `current.commands_processed += 1` for inner calls (server.c:call),
        // arrives in 1b-ii together with the script client, when caller and
        // executor are different objects (two `&mut` borrows of one client are
        // uncallable and this crate is `forbid(unsafe_code)`).
        let current = Current::of(client);
        self.call(current, client, info, args)
    }

    // port of valkey-9.1.2 server.c:call
    fn call(
        &mut self,
        current: Current,
        client: &mut Client,
        info: &'static CommandInfo,
        args: &[Vec<u8>],
    ) -> Vec<u8> {
        // ADR-0010 (c) 4b: bracket this command's synchronous L1 captures.
        // The guard runs on every return path; nested EXEC calls nest.
        let _l1 = L1CommandGuard::new();
        let saved_propagation_db = self.propagation_db;
        let saved_caller_local = self.caller_local;
        let saved_no_touch = keyspace::no_touch();
        self.propagation_db = client.db;
        self.caller_local = client.is_local;
        keyspace::set_no_touch(current.no_touch && info.base != "touch");
        self.prev_err_count = self.total_error_replies;
        self.begin_execution_unit();
        let began = Instant::now();
        let name = CommandName(info.base);
        let out = match name.as_str() {
            // port of valkey-9.1.2 server.c:pingCommand
            "ping" => {
                if args.len() == 1 {
                    simple(b"PONG")
                } else if args.len() == 2 {
                    bulk(&args[1])
                } else {
                    arity("ping")
                }
            }
            // port of valkey-9.1.2 server.c:echoCommand
            "echo" => {
                if args.len() == 2 {
                    bulk(&args[1])
                } else {
                    arity("echo")
                }
            }
            // port of valkey-9.1.2 networking.c:quitCommand
            "quit" => {
                client.close_after_reply = true;
                simple(b"OK")
            }
            // port of valkey-9.1.2 db.c:shutdownCommand
            "shutdown" => {
                self.shutdown = true;
                simple(b"OK")
            }
            "bgsave" => self.bgsave_command(args),
            // port of valkey-9.1.2 rdb.c:saveCommand
            "save" => match self.save_rdb() {
                Ok(()) => simple(b"OK"),
                Err(_) => err(b"ERR Save failed"),
            },
            // port of valkey-9.1.2 db.c:lastsaveCommand
            "lastsave" => integer(self.rdb_last_save_time),
            // port of valkey-9.1.2 replication.c:syncCommand
            "sync" | "psync" => {
                if !client.replica {
                    self.replica_count += 1;
                }
                client.replica = true;
                self.last_propagated_db = None;
                b"$0\r\n".to_vec()
            }
            // port of valkey-9.1.2 db.c:selectCommand
            "select" => match args.get(1).and_then(|v| u64v(v)) {
                Some(n) if n < 16 => {
                    client.db = n as u32;
                    simple(b"OK")
                }
                Some(_) => err(b"ERR DB index is out of range"),
                None if args.len() == 2 && i64v(&args[1]).is_some_and(|n| n < 0) => {
                    err(b"ERR DB index is out of range")
                }
                None if args.len() == 2 => err(b"ERR value is not an integer or out of range"),
                _ => arity("select"),
            },
            "watch" => self.watch_command(client, args),
            "unwatch" => self.unwatch_command(client, args),
            "multi" => self.multi_command(client, args),
            "exec" => self.exec_command(client, args),
            "discard" => self.discard_command(client, args),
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
            "hello" => self.hello(client, args),
            "config" => self.config(args),
            "info" => self.info(client.replica, args),
            "command" => self.command_info(args),
            "debug" => self.debug(client.db, args),
            "function" => self.function(args),
            "lpush" | "rpush" | "lpushx" | "rpushx" => {
                self.list_push(client.db, args, name.starts_with('l'), name.ends_with('x'))
            }
            "linsert" => self.list_insert(client.db, args),
            "llen" => self.list_len(client.db, args),
            "lindex" => self.list_index(client.db, args),
            "lset" => self.list_set(client.db, args),
            "lpop" | "rpop" => self.list_pop(client.db, args, name == "lpop"),
            "lrange" => self.list_range(client.db, args),
            "ltrim" => self.list_trim(client.db, args),
            "lpos" => self.list_pos(client.db, args),
            "lrem" => self.list_rem(client.db, args),
            "lmove" => match (
                list_cmds::list_position(&args[3]),
                list_cmds::list_position(&args[4]),
            ) {
                (Ok(from), Ok(to)) => self.list_move(client.db, args, from, to, args),
                (Err(reply), _) | (_, Err(reply)) => reply,
            },
            "rpoplpush" => self.list_move(client.db, args, false, true, args),
            "lmpop" => self.list_mpop(client.db, args),
            "sort" => self.sort(client.db, args),
            "blpop" | "brpop" => self.list_blpop(client, args, name == "blpop"),
            "blmove" => self.list_blmove(client, args),
            "brpoplpush" => self.list_brpoplpush(client, args),
            "blmpop" => self.list_blmpop(client, args),
            "sadd" => self.set_add(client.db, args, name.as_str()),
            "srem" => self.set_rem(client.db, args, name.as_str()),
            "smove" => self.set_move(client.db, args, name.as_str()),
            "sismember" => self.set_is_member(client.db, args, name.as_str()),
            "smismember" => self.set_mis_member(client.db, args, name.as_str()),
            "scard" => self.set_card(client.db, args, name.as_str()),
            "smembers" | "sinter" => self.set_inter(client.db, args, name.as_str()),
            "sintercard" => self.set_inter_card(client.db, args, name.as_str()),
            "sinterstore" => self.set_inter_store(client.db, args, name.as_str()),
            "sunion" => self.set_union(client.db, args, name.as_str()),
            "sunionstore" => self.set_union_store(client.db, args, name.as_str()),
            "sdiff" => self.set_diff(client.db, args, name.as_str()),
            "sdiffstore" => self.set_diff_store(client.db, args, name.as_str()),
            "spop" => self.set_pop(client.db, args, name.as_str()),
            "srandmember" => self.set_rand_member(client.db, args, name.as_str()),
            "sscan" => self.set_scan(client.db, args),
            "hset" | "hmset" => self.hash_set(client.db, args, name.as_str()),
            "hsetnx" => self.hash_setnx(client.db, args),
            "hget" => self.hash_get(client.db, args),
            "hmget" => self.hash_mget(client.db, args),
            "hdel" => self.hash_del(client.db, args),
            "hgetdel" => self.hash_getdel(client.db, args),
            "hlen" => self.hash_len(client.db, args),
            "hstrlen" => self.hash_strlen(client.db, args),
            "hexists" => self.hash_exists(client.db, args),
            "hkeys" => self.hash_keys(client.db, args),
            "hvals" => self.hash_vals(client.db, args),
            "hgetall" => self.hash_getall_cmd(client.db, args),
            "hscan" => self.hash_scan(client.db, args),
            "hrandfield" => self.hash_randfield(client.db, args),
            "hincrby" => self.hash_incrby(client.db, args),
            "hincrbyfloat" => self.hash_incrbyfloat(client.db, args),
            "hexpire" => self.hash_hexpire(client.db, args),
            "hpexpire" => self.hash_hpexpire(client.db, args),
            "hexpireat" => self.hash_hexpireat(client.db, args),
            "hpexpireat" => self.hash_hpexpireat(client.db, args),
            "hpersist" => self.hash_hpersist(client.db, args),
            "httl" => self.hash_httl(client.db, args),
            "hpttl" => self.hash_hpttl(client.db, args),
            "hexpiretime" => self.hash_hexpiretime(client.db, args),
            "hpexpiretime" => self.hash_hpexpiretime(client.db, args),
            "hsetex" => self.hash_setex(client.db, args),
            "hgetex" => self.hash_getex(client.db, args),
            _ => unknown_command(args),
        };
        self.propagation_db = saved_propagation_db;
        self.caller_local = saved_caller_local;
        // M-3: restoring here is intentional (the ADR §2.1 save and restore
        // behaviour). Post-EXEC globals therefore equal the EXEC-entry
        // values — never a queued command's leftovers — pinned by
        // m3_exec_restores_propagation_db_and_no_touch. The next
        // top-level process_command resets both anyway, and
        // finish_execution_unit reads the already-captured pending state, so
        // this is unobservable today.
        keyspace::set_no_touch(saved_no_touch);
        // port of valkey-9.1.2 server.c:call: a command that blocked its client is not counted
        // (calls, commands_processed, total commands); it is when it is served or times out.
        // `eventloop_duration_cmd_sum` IS sampled at this first call, exactly as
        // Valkey samples `EL_DURATION_TYPE_CMD` before returning for a blocked
        // client (server.c:3986). Valkey does NOT re-sample on the key-unblock
        // re-execution: blocked.c:757 calls `enterExecutionUnit(1, 0)` before
        // `processCommandAndResetClient`, so inside that `call` the nesting is
        // 2 and the `execution_nesting == 0` guard (server.c:3986) skips the
        // sample. FerroKV currently does re-sample there (`unblock_client_on_key`
        // runs `process_command` at depth 0, blocked.rs); that divergence is
        // tracked as FU-EL-CMD-UNBLOCK-SAMPLE.
        if client.blocking.state.is_some() {
            let elapsed_us = began.elapsed().as_micros() as u64;
            if self.execution_depth == 1 {
                self.record_command_duration(elapsed_us);
            }
            client.commands_processed -= 1;
            self.finish_execution_unit();
            return out;
        }
        self.record_error_reply(&out);
        // port of valkey-9.1.2 server.c:incrCommandStatsOnError
        let failed = self.total_error_replies > self.prev_err_count;
        self.prev_err_count = self.total_error_replies;
        if info.full == "function|flush" && out.starts_with(b"+") {
            // The scripting engine reset behind functionReset() runs one more
            // counted command in Valkey 9.1.2 (observed with the oracle).
            self.total_commands += 1;
        }
        self.total_commands += 1;
        let elapsed_us = began.elapsed().as_micros() as u64;
        // port of valkey-9.1.2 server.c:call: only a top-level execution unit
        // contributes to `eventloop_duration_cmd_sum` (execution_depth == 1
        // here; EXEC's inner calls are nested).
        if self.execution_depth == 1 {
            self.record_command_duration(elapsed_us);
        }
        let stat = self.stats.entry(info.full).or_default();
        stat.calls += 1;
        stat.usec += elapsed_us;
        if failed {
            stat.failed += 1;
        }
        self.finish_execution_unit();
        out
    }
    // port of valkey-9.1.2 multi.c:multiCommand
    fn multi_command(&mut self, client: &mut Client, args: &[Vec<u8>]) -> Vec<u8> {
        if args.len() != 1 {
            return arity("multi");
        }
        if client.transaction.is_some() {
            return err(b"ERR MULTI calls can not be nested");
        }
        client.transaction = Some(Vec::new());
        client.mstate_flags = 0;
        client.multi_state = true;
        simple(b"OK")
    }
    // port of valkey-9.1.2 multi.c:execCommand
    fn exec_command(&mut self, client: &mut Client, args: &[Vec<u8>]) -> Vec<u8> {
        if args.len() != 1 {
            return arity("exec");
        }
        let Some(queued) = client.transaction.take() else {
            return err(b"ERR EXEC without MULTI");
        };
        client.mstate_flags = 0;
        // port of valkey-9.1.2 multi.c:execCommand (CLIENT_DIRTY_EXEC)
        if std::mem::take(&mut client.transaction_dirty) {
            self.reset_watch(client);
            return err(b"EXECABORT Transaction discarded because of previous errors.");
        }
        // A watched key changed (or expired): the transaction is discarded with a null reply.
        if self.watch_is_dirty(client) {
            self.reset_watch(client);
            return null_array();
        }
        // Unwatch ASAP otherwise we'll waste CPU cycles.
        self.reset_watch(client);
        self.force_transaction = true;
        // We do not want to allow blocking commands inside multi.
        let old_deny_blocking = client.blocking.deny_blocking;
        client.blocking.deny_blocking = true;
        let mut replies = format!("*{}\r\n", queued.len()).into_bytes();
        for queued_command in queued {
            replies.extend(self.process_command(client, queued_command));
        }
        client.blocking.deny_blocking = old_deny_blocking;
        // c->cmd is restored to EXEC once the queued commands ran.
        client.last_command = "exec";
        replies
    }
    // port of valkey-9.1.2 multi.c:discardCommand
    fn discard_command(&mut self, client: &mut Client, args: &[Vec<u8>]) -> Vec<u8> {
        if args.len() != 1 {
            return arity("discard");
        }
        if client.transaction.take().is_some() {
            client.mstate_flags = 0;
            client.transaction_dirty = false;
            self.reset_watch(client);
            simple(b"OK")
        } else {
            err(b"ERR DISCARD without MULTI")
        }
    }
    // port of valkey-9.1.2 t_string.c:setCommand
    fn set(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("set");
        }
        let mut ttl = None;
        let mut pxat_option = None;
        let (mut nx, mut xx, mut get) = (false, false, false);
        let (mut keep_ttl, mut saw_expire) = (false, false);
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
                keep_ttl = true;
                ttl = self.store.db(db).and_then(|d| d.expire(&a[1]));
                i += 1
            } else if [b"ex".as_slice(), b"px", b"exat", b"pxat"]
                .iter()
                .any(|x| eq(&a[i], x))
            {
                saw_expire = true;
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
                } else if let Some(deadline) = self.now_ms.checked_add(t) {
                    deadline
                } else {
                    return err(b"ERR invalid expire time in 'set' command");
                };
                if deadline <= self.now_ms && !absolute {
                    return err(b"ERR invalid expire time in 'set' command");
                }
                if absolute && n <= 0 {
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
        if (nx && xx) || (keep_ttl && saw_expire) || (ifeq.is_some() && (nx || xx)) {
            return syntax();
        }
        let needs_old_value = get || ifeq.is_some() || nx || xx;
        let mut typed_exists = false;
        let old = if needs_old_value {
            // port of valkey-9.1.2 t_string.c:getGenericCommand (SET ... GET reads with stats)
            let current = if get {
                self.value(db, &a[1])
            } else {
                self.value_write(db, &a[1])
            };
            if (get || ifeq.is_some()) && current.is_err() {
                return wrong();
            }
            typed_exists = current.is_err();
            current.ok().flatten()
        } else {
            let expired = self
                .store
                .db(db)
                .unwrap()
                .expire(&a[1])
                .is_some_and(|deadline| expiry::is_due(deadline, self.now_ms));
            if expired {
                let _ = self.value_write(db, &a[1]);
            }
            None
        };
        let old_exists = old.is_some() || typed_exists || self.is_typed(db, &a[1]);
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
        if (nx && old_exists) || (xx && !old_exists) {
            return if get {
                old.map_or_else(null, |v| bulk(&v))
            } else {
                null()
            };
        }
        if saw_expire && ttl.is_some_and(|deadline| self.check_already_expired(deadline)) {
            if self.store.db(db).unwrap().contains(&a[1]) {
                // port of valkey-9.1.2 db.c:deleteExpiredKeyFromOverwriteAndPropagate
                // (`server.lazyfree_lazy_expire`).
                let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-expire");
                self.db_delete(db, &a[1], allow_async);
                self.forget_fixture(db, &a[1]);
                self.key_deleted(db, a[1].clone(), notify::EXPIRED, true);
            }
            return if get {
                old.map_or_else(null, |value| bulk(&value))
            } else {
                simple(b"OK")
            };
        }
        self.set_argv_value(db, &a[1], &a[2], ttl, a.len() == 3);
        self.forget_fixture(db, &a[1]);
        // port of valkey-9.1.2 t_string.c:setGenericCommand (notifications and propagation)
        let events = [notify::SET, notify::EXPIRE];
        self.key_changed(db, &a[1], &events[..1 + usize::from(saw_expire)], || {
            let mut p = vec![b"SET".to_vec(), a[1].clone(), a[2].clone()];
            if keep_ttl {
                p.push(b"KEEPTTL".to_vec());
            } else if let Some(t) = ttl {
                p.extend([
                    pxat_option.unwrap_or_else(|| b"PXAT".to_vec()),
                    t.to_string().into_bytes(),
                ])
            }
            if nx {
                p.push(b"NX".to_vec());
            } else if xx {
                p.push(b"XX".to_vec());
            } else if let Some(expected) = ifeq {
                p.extend([b"IFEQ".to_vec(), expected]);
            }
            p
        });
        if get {
            old.map_or_else(null, |v| bulk(&v))
        } else {
            simple(b"OK")
        }
    }
    // port of valkey-9.1.2 t_string.c:getCommand
    pub(super) fn get(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("get");
        }
        match self.value(db, &a[1]) {
            Ok(Some(v)) => bulk(&v),
            Ok(None) => null(),
            Err(()) => wrong(),
        }
    }
    // Port of Valkey's write-key lookup and lazy-expiry path. A typed fixture
    // without a backing key is no longer a valid key, just as lookupKeyWrite
    // returns NULL after expireIfNeeded deleted it.
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    // port of valkey-9.1.2 db.c:expireIfNeeded
    fn value(&mut self, db: u32, k: &[u8]) -> Result<Option<Vec<u8>>, ()> {
        self.lookup_key(db, k, false, false)
    }
    // port of valkey-9.1.2 db.c:lookupKeyReadWithFlags (LOOKUP_NOTOUCH: the LRU is not refreshed)
    fn value_notouch(&mut self, db: u32, k: &[u8]) -> Result<Option<Vec<u8>>, ()> {
        self.lookup_key(db, k, false, true)
    }
    // Expiry check of a key without statistics or LRU update (KEYS, SCAN, RANDOMKEY, DBSIZE)
    fn value_peek(&mut self, db: u32, k: &[u8]) -> Result<Option<Vec<u8>>, ()> {
        self.lookup_key(db, k, true, true)
    }
    // port of valkey-9.1.2 db.c:lookupKeyWrite (LOOKUP_WRITE: no hit/miss stats)
    fn value_write(&mut self, db: u32, k: &[u8]) -> Result<Option<Vec<u8>>, ()> {
        self.lookup_key(db, k, true, false)
    }
    // port of valkey-9.1.2 db.c:lookupKey
    fn lookup_key(
        &mut self,
        db: u32,
        k: &[u8],
        write: bool,
        notouch: bool,
    ) -> Result<Option<Vec<u8>>, ()> {
        // port of valkey-9.1.2 db.c:lookupKey: one table lookup finds the key, expireIfNeeded
        // runs on that result (while loading nothing expires).
        let now = self.now_ms;
        let loading = self.loading;
        let database = self.store.db(db).unwrap();
        let found = if loading {
            None
        } else {
            Some(database.lookup_unless_due(k, !notouch, |t| expiry::is_due(t, now)))
        };
        let v = match found {
            Some(keyspace::Lookup::Hit(value)) => Some(value),
            Some(keyspace::Lookup::Missing) => None,
            // A value object (a list) is a key of another type: not a string.
            Some(keyspace::Lookup::Object(_)) => {
                if !write {
                    self.hits += 1;
                }
                return Err(());
            }
            Some(keyspace::Lookup::Due) => {
                self.expire_if_needed(db, k);
                None
            }
            None => {
                // Loading: no expiry, no statistics. A value object is not a string.
                if database
                    .key_type(k)
                    .is_some_and(|t| t != keyspace::ObjType::String)
                {
                    return Err(());
                }
                if notouch {
                    database.get(k)
                } else {
                    database.get_touch(k)
                }
            }
        };
        if v.is_none() {
            self.forget_fixture(db, k);
        }
        if !write {
            if v.is_some() {
                self.hits += 1
            } else {
                self.misses += 1
            }
        }
        if self.is_fixture(db, k) {
            Err(())
        } else {
            Ok(v)
        }
    }
    // port of valkey-9.1.2 db.c:expireIfNeeded
    // port of valkey-9.1.2 db.c:deleteExpiredKeyAndPropagate
    pub(super) fn expire_if_needed(&mut self, db: u32, k: &[u8]) -> bool {
        // Don't expire anything while loading. It will be done later.
        if self.loading {
            return false;
        }
        let expired = self
            .store
            .db(db)
            .unwrap()
            .expire(k)
            .is_some_and(|t| expiry::is_due(t, self.now_ms));
        if expired {
            // port of valkey-9.1.2 db.c:expireIfNeeded (POLICY_KEEP_EXPIRED while the expire
            // action is paused): the key reads as missing but stays, nothing is propagated.
            if self.expiry_paused() {
                return true;
            }
            // port of valkey-9.1.2 db.c:deleteExpiredKeyAndPropagate
            // (`server.lazyfree_lazy_expire` picks DEL vs UNLINK and sync vs async).
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-expire");
            self.db_delete(db, k, allow_async);
            self.forget_fixture(db, k);
            self.expired_keys += 1;
            self.propagation_db = db;
            self.key_deleted(db, k.to_vec(), notify::EXPIRED, false);
        }
        expired
    }
    // port of valkey-9.1.2 t_string.c:getsetCommand
    fn getset(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("getset");
        }
        let old = match self.value(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(x) => x,
        };
        self.set_argv_value(db, &a[1], &a[2], None, true);
        // port of valkey-9.1.2 t_string.c:getsetCommand
        self.key_changed(db, &a[1], &[notify::SET], || {
            vec![b"SET".to_vec(), a[1].clone(), a[2].clone()]
        });
        old.map_or_else(null, |v| bulk(&v))
    }
    // port of valkey-9.1.2 t_string.c:mgetCommand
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
    // port of valkey-9.1.2 t_string.c:msetCommand
    fn mset(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 || a.len().is_multiple_of(2) {
            return arity("mset");
        }
        for p in a[1..].as_chunks::<2>().0 {
            self.set_argv_value(db, &p[0], &p[1], None, std::ptr::eq(&p[1], &a[a.len() - 1]));
            self.forget_fixture(db, &p[0]);
        }
        // port of valkey-9.1.2 t_string.c:msetGenericCommand
        let keys = a[1..].as_chunks::<2>().0.iter().map(|p| p[0].as_slice());
        self.keys_changed(db, keys, &[notify::SET], || a.to_vec());
        simple(b"OK")
    }
    // port of valkey-9.1.2 t_string.c:msetnxCommand
    fn msetnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 || a.len().is_multiple_of(2) {
            return arity("msetnx");
        }
        if a[1..].as_chunks::<2>().0.iter().any(|p| {
            self.is_typed(db, &p[0]) || self.value_write(db, &p[0]).ok().flatten().is_some()
        }) {
            return integer(0);
        }
        for p in a[1..].as_chunks::<2>().0 {
            self.set_argv_value(db, &p[0], &p[1], None, std::ptr::eq(&p[1], &a[a.len() - 1]));
            self.forget_fixture(db, &p[0]);
        }
        let keys = a[1..].as_chunks::<2>().0.iter().map(|p| p[0].as_slice());
        self.keys_changed(db, keys, &[notify::SET], || a.to_vec());
        integer(1)
    }
    // port of valkey-9.1.2 t_string.c:msetexCommand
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
        let mut expiry_index = None;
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
                    self.now_ms.saturating_add(raw)
                };
                expiry = Some((deadline, option));
                expiry_index = Some(pairs_end + i);
                i += 2;
            } else {
                return syntax();
            }
        }
        let pairs = &a[2..pairs_end];
        if nx
            && pairs.as_chunks::<2>().0.iter().any(|p| {
                let value = self.value_write(db, &p[0]);
                self.is_typed(db, &p[0]) || value.ok().flatten().is_some()
            })
        {
            return integer(0);
        }
        if xx
            && pairs.as_chunks::<2>().0.iter().any(|p| {
                let value = self.value_write(db, &p[0]);
                !self.is_typed(db, &p[0]) && value.ok().flatten().is_none()
            })
        {
            return integer(0);
        }
        for p in pairs.as_chunks::<2>().0 {
            // port of valkey-9.1.2 db.c:setKey
            self.expire_if_needed(db, &p[0]);
            let ttl = if let Some((deadline, _)) = expiry {
                Some(deadline)
            } else if keep {
                self.store.db(db).unwrap().expire(&p[0])
            } else {
                None
            };
            self.set_argv_value(db, &p[0], &p[1], ttl, false);
            self.forget_fixture(db, &p[0]);
        }
        let has_expiry = expiry.is_some();
        let mut propagated = a.to_vec();
        if let (Some((deadline, option)), Some(index)) = (expiry, expiry_index)
            && option != b"pxat"
        {
            // port of valkey-9.1.2 t_string.c:msetexCommand
            propagated[index] = b"PXAT".to_vec();
            propagated[index + 1] = deadline.to_string().into_bytes();
        }
        let keys = pairs.as_chunks::<2>().0.iter().map(|p| p[0].as_slice());
        let events = [notify::SET, notify::EXPIRE];
        self.keys_changed(db, keys, &events[..1 + usize::from(has_expiry)], || {
            propagated
        });
        integer(1)
    }
    // port of valkey-9.1.2 t_string.c:setnxCommand
    fn setnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("setnx");
        }
        if self.is_typed(db, &a[1]) || self.value_write(db, &a[1]).ok().flatten().is_some() {
            integer(0)
        } else {
            self.set_argv_value(db, &a[1], &a[2], None, true);
            self.forget_fixture(db, &a[1]);
            self.key_changed(db, &a[1], &[notify::SET], || a.to_vec());
            integer(1)
        }
    }
    // port of valkey-9.1.2 t_string.c:setexCommand
    fn setex(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        let n = if ms { "psetex" } else { "setex" };
        if a.len() != 4 {
            return arity(n);
        }
        let Some(t) = i64v(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        if t <= 0 {
            return err(format!("ERR invalid expire time in '{n}' command").as_bytes());
        }
        let Some(deadline) = t
            .checked_mul(if ms { 1 } else { 1000 })
            .and_then(|duration| self.now_ms.checked_add(duration))
        else {
            return err(format!("ERR invalid expire time in '{n}' command").as_bytes());
        };
        self.set_argv_value(db, &a[1], &a[3], Some(deadline), true);
        self.forget_fixture(db, &a[1]);
        self.key_changed(db, &a[1], &[notify::SET, notify::EXPIRE], || {
            vec![
                b"SET".to_vec(),
                a[1].clone(),
                a[3].clone(),
                b"PXAT".to_vec(),
                deadline.to_string().into_bytes(),
            ]
        });
        simple(b"OK")
    }
    // A value taken from a command argument: `tryObjectEncoding()` of the argv object. Large
    // arguments arrive in the query buffer itself, see `sds_model::argv_value_state`.
    fn set_argv_value(
        &mut self,
        db: u32,
        key: &[u8],
        value: &[u8],
        ttl: Option<i64>,
        last_argument: bool,
    ) {
        // Observed with the reference server: a large argument followed by more arguments of the
        // same command is copied out of the query buffer instead of adopting it.
        let sds = last_argument
            .then(|| sds_model::argv_value_state(value.len()))
            .flatten();
        // port of valkey-9.1.2 db.c:dbSetValue: the overwritten object goes through
        // `freeObjAsync` when `server.lazyfree_lazy_server_del` is set.
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_set_string(db, key, value, ttl, StrKind::Auto, sds, allow_async);
    }
    // How the object of a string key is rebuilt when it is copied to another key
    // (object.c:objectSetKeyAndExpire, object.c:dupStringObject).
    fn string_kind(&mut self, db: u32, key: &[u8]) -> StrKind {
        match self.store.db(db).unwrap().encoding(key) {
            Some(Encoding::Embstr) => StrKind::NoInt,
            Some(Encoding::Raw) => StrKind::Raw,
            _ => StrKind::Auto,
        }
    }
    // A key that is added to a database where it does not exist yet (the destination of
    // RENAME, COPY and MOVE is deleted first).
    fn place_string(
        &mut self,
        db: u32,
        key: &[u8],
        value: &[u8],
        ttl: Option<i64>,
        kind: StrKind,
        sds: Option<SdsState>,
    ) {
        // The overwrite half of RENAME/COPY/MOVE: `dbDelete` of the destination, which uses
        // `server.lazyfree_lazy_server_del`.
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_delete(db, key, allow_async);
        self.db_set_string(db, key, value, ttl, kind, sds, allow_async);
    }
    // The SDS of the value of an existing string key as `dbUnshareStringValue()` leaves it:
    // the sds of a raw value is kept, any other encoding is copied into a fresh raw sds.
    // port of valkey-9.1.2 db.c:dbUnshareStringValue
    fn unshared_sds(&mut self, db: u32, key: &[u8], len: usize) -> Sds {
        let database = self.store.db(db).unwrap();
        match (database.encoding(key), database.sds_state(key)) {
            (Some(Encoding::Raw), Some(state)) => Sds::from_state(state, len),
            _ => Sds::new_len(len),
        }
    }
    // port of valkey-9.1.2 t_string.c:appendCommand
    fn append(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("append");
        }
        let existing = match self.value_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(x) => x,
        };
        let len = match existing {
            None => {
                // The key is created from the argument (tryObjectEncoding).
                self.set_argv_value(db, &a[1], &a[2], None, true);
                a[2].len()
            }
            Some(mut v) => {
                let sds = self.unshared_sds(db, &a[1], v.len()).cat_len(a[2].len());
                v.extend(&a[2]);
                let ttl = self.store.db(db).unwrap().expire(&a[1]);
                // port of valkey-9.1.2 db.c:dbSetValue (`server-del` owns append).
                let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
                self.db_set_string(
                    db,
                    &a[1],
                    &v,
                    ttl,
                    StrKind::Raw,
                    Some(sds.state()),
                    allow_async,
                );
                v.len()
            }
        };
        self.key_changed(db, &a[1], &[(NOTIFY_STRING, "append")], || a.to_vec());
        integer(len as i64)
    }
    // port of valkey-9.1.2 t_string.c:strlenCommand
    fn strlen(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("strlen");
        }
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(v) => integer(v.map_or(0, |x| x.len()) as i64),
        }
    }
    // port of valkey-9.1.2 t_string.c:getrangeCommand
    fn getrange(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 4 {
            return arity(&String::from_utf8_lossy(&a[0]).to_ascii_lowercase());
        }
        let (Some(s), Some(e)) = (string2ll(&a[2]), string2ll(&a[3])) else {
            return err(b"ERR value is not an integer or out of range");
        };
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(None) => bulk(b""),
            Ok(Some(v)) => {
                let n = v.len() as i64;
                if n == 0 {
                    return bulk(b"");
                }
                let s = if s < 0 { (n + s).max(0) } else { s.min(n) } as usize;
                let e = if e < 0 {
                    (n + e).max(0).min(n - 1)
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
    // port of valkey-9.1.2 t_string.c:setrangeCommand
    fn setrange(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 4 {
            return arity("setrange");
        }
        let Some(p) = u64v(&a[2]) else {
            return if i64v(&a[2]).is_some() {
                err(b"ERR offset is out of range")
            } else {
                err(b"ERR value is not an integer or out of range")
            };
        };
        if p.saturating_add(a[3].len() as u64) > 536870912 {
            return err(b"ERR string exceeds maximum allowed size (512MB)");
        }
        if a[3].is_empty() {
            return match self.value_write(db, &a[1]) {
                Err(()) => wrong(),
                Ok(v) => integer(v.map_or(0, |v| v.len()) as i64),
            };
        }
        let existing = match self.value_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v,
        };
        let end = p as usize + a[3].len();
        let sds = match existing {
            None => Sds::new_len(end),
            Some(ref v) => self.unshared_sds(db, &a[1], v.len()).grow_zero(end),
        };
        let mut v = existing.unwrap_or_default();
        if v.len() < end {
            v.resize(end, 0)
        }
        v[p as usize..end].copy_from_slice(&a[3]);
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        // port of valkey-9.1.2 db.c:dbSetValue (`server-del` owns setrange).
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_set_string(
            db,
            &a[1],
            &v,
            ttl,
            StrKind::Raw,
            Some(sds.state()),
            allow_async,
        );
        self.key_changed(db, &a[1], &[(NOTIFY_STRING, "setrange")], || a.to_vec());
        integer(v.len() as i64)
    }
    // port of valkey-9.1.2 bitops.c:setbitCommand
    pub(super) fn setbit(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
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
        let existing = match self.value_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v,
        };
        let byte = (offset / 8) as usize;
        // port of valkey-9.1.2 bitops.c:lookupStringForBitCommand
        let sds = match existing {
            None => Sds::new_len(byte + 1),
            Some(ref v) => self.unshared_sds(db, &a[1], v.len()).grow_zero(byte + 1),
        };
        let mut dirty = existing.is_none();
        let mut value = existing.unwrap_or_default();
        if value.len() <= byte {
            dirty = true;
            value.resize(byte + 1, 0)
        }
        let mask = 1u8 << (7 - (offset % 8) as u8);
        let old = i64::from(value[byte] & mask != 0);
        if dirty || old != on {
            if on == 1 {
                value[byte] |= mask
            } else {
                value[byte] &= !mask
            }
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        // port of valkey-9.1.2 db.c:dbSetValue (`server-del` owns setbit).
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_set_string(
            db,
            &a[1],
            &value,
            ttl,
            StrKind::Raw,
            Some(sds.state()),
            allow_async,
        );
        if dirty || old != on {
            self.key_changed(db, &a[1], &[(NOTIFY_STRING, "setbit")], || {
                vec![b"SETBIT".to_vec(), a[1].clone(), a[2].clone(), a[3].clone()]
            });
        }
        integer(old)
    }
    // port of valkey-9.1.2 bitops.c:getbitCommand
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
    // port of valkey-9.1.2 t_string.c:delifeqCommand
    fn delifeq(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("delifeq");
        }
        match self.value_write(db, &a[1]) {
            Err(()) => wrong(),
            Ok(None) => integer(0),
            Ok(Some(v)) if v == a[2] => {
                // port of valkey-9.1.2 t_string.c:delifeqCommand (`dbSyncDelete`).
                self.store.db(db).unwrap().delete(&a[1]);
                self.key_changed(db, &a[1], &[notify::DEL], || {
                    vec![b"DEL".to_vec(), a[1].clone()]
                });
                integer(1)
            }
            Ok(Some(_)) => integer(0),
        }
    }
    // port of valkey-9.1.2 t_string.c:lcsCommand
    fn lcs(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("lcs");
        }
        let (x, y) = match (self.value(db, &a[1]), self.value(db, &a[2])) {
            (Err(_), _) | (_, Err(_)) => {
                return err(b"ERR The specified keys must contain string values");
            }
            (Ok(x), Ok(y)) => (x.unwrap_or_default(), y.unwrap_or_default()),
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
        if idx && a[3..].iter().any(|option| eq(option, b"len")) {
            return err(b"ERR If you want both the length and indexes, please just use IDX.");
        }
        let columns = y.len().saturating_add(1);
        let Some(cells) = x
            .len()
            .saturating_add(1)
            .checked_mul(columns)
            .filter(|cells| cells.saturating_mul(4) <= 512 * 1024 * 1024)
        else {
            return err(
                b"ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
            );
        };
        let mut table = vec![0u32; cells];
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
        let best = table[x.len() * columns + y.len()] as usize;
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
    // port of valkey-9.1.2 t_string.c:incrDecrCommand
    pub(super) fn incr(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        let three = n == "incrby" || n == "decrby";
        if a.len() != if three { 3 } else { 2 } {
            return arity(n);
        }
        let mut delta = if three {
            match string2ll(&a[2]) {
                Some(x) => x,
                None => return err(b"ERR value is not an integer or out of range"),
            }
        } else {
            1
        };
        if n == "decrby" && delta == i64::MIN {
            return err(b"ERR decrement would overflow");
        }
        let cur = match self.value_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(None) => 0,
            Ok(Some(v)) => match string2ll(&v) {
                Some(x) => x,
                None => return err(b"ERR value is not an integer or out of range"),
            },
        };
        if n.starts_with("decr") {
            delta = delta.saturating_neg()
        }
        let Some(x) = cur.checked_add(delta) else {
            return err(b"ERR increment or decrement would overflow");
        };
        let v = x.to_string().into_bytes();
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        // port of valkey-9.1.2 db.c:dbSetValue (`server-del` owns the INCR family).
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.store.db(db).unwrap().set_allow_async(allow_async);
        self.store.db(db).unwrap().set(&a[1], &v, ttl);
        self.store.db(db).unwrap().set_allow_async(false);
        // port of valkey-9.1.2 t_string.c:incrDecrCommand (the event is "incrby" for all four)
        self.key_changed(db, &a[1], &[(NOTIFY_STRING, "incrby")], || a.to_vec());
        integer(x)
    }
    // port of valkey-9.1.2 t_string.c:incrbyfloatCommand
    pub(super) fn incrfloat(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("incrbyfloat");
        }
        let old = match self.value_write(db, &a[1]) {
            Err(()) => return wrong(),
            Ok(v) => v.unwrap_or_else(|| b"0".to_vec()),
        };
        let (Some(x), Some(y)) = (
            parse_valkey_long_double(&old),
            parse_valkey_long_double(&a[2]),
        ) else {
            return err(b"ERR value is not a valid float");
        };
        if y.category() == Category::NaN {
            return err(b"ERR value is not a valid float");
        }
        let z = x.add_r(y, Round::NearestTiesToEven).value;
        if matches!(z.category(), Category::Infinity | Category::NaN) {
            return err(b"ERR increment would produce NaN or Infinity");
        }
        let s = format_long_double(z);
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        // port of valkey-9.1.2 db.c:dbSetValue (`server-del` owns INCRBYFLOAT).
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        self.db_set_string(
            db,
            &a[1],
            s.as_bytes(),
            ttl,
            StrKind::NoInt,
            None,
            allow_async,
        );
        self.key_changed(db, &a[1], &[(NOTIFY_STRING, "incrbyfloat")], || {
            vec![
                b"SET".to_vec(),
                a[1].clone(),
                s.as_bytes().to_vec(),
                b"KEEPTTL".to_vec(),
            ]
        });
        bulk(s.as_bytes())
    }
    // port of valkey-9.1.2 t_string.c:getdelCommand
    fn getdel(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("getdel");
        }
        match self.value(db, &a[1]) {
            Err(()) => wrong(),
            Ok(v) => {
                if v.is_some() {
                    // port of valkey-9.1.2 t_string.c:getdelCommand (`dbSyncDelete`).
                    self.store.db(db).unwrap().delete(&a[1]);
                    self.key_changed(db, &a[1], &[notify::DEL], || {
                        vec![b"DEL".to_vec(), a[1].clone()]
                    });
                }
                v.map_or_else(null, |x| bulk(&x))
            }
        }
    }
    // port of valkey-9.1.2 t_string.c:getexCommand
    pub(super) fn getex(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("getex");
        }
        let mut change = None;
        if a.len() == 3 && eq(&a[2], b"persist") {
            change = Some(None);
        } else if a.len() > 2 {
            let mut i = 2;
            while i < a.len() {
                if i + 1 >= a.len()
                    || ![b"ex".as_slice(), b"px", b"exat", b"pxat"]
                        .iter()
                        .any(|x| eq(&a[i], x))
                {
                    return syntax();
                }
                let Some(t) = i64v(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                let scale = if eq(&a[i], b"ex") || eq(&a[i], b"exat") {
                    1000
                } else {
                    1
                };
                let Some(raw) = t.checked_mul(scale) else {
                    return err(b"ERR invalid expire time in 'getex' command");
                };
                let absolute = eq(&a[i], b"exat") || eq(&a[i], b"pxat");
                if raw <= 0 {
                    return err(b"ERR invalid expire time in 'getex' command");
                }
                let deadline = if absolute {
                    raw
                } else if let Some(x) = self.now_ms.checked_add(raw) {
                    x
                } else {
                    return err(b"ERR invalid expire time in 'getex' command");
                };
                if !absolute && deadline <= self.now_ms {
                    return err(b"ERR invalid expire time in 'getex' command");
                }
                change = Some(Some(deadline));
                i += 2;
            }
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
                        self.key_changed(db, &a[1], &[notify::PERSIST], || {
                            vec![b"PERSIST".to_vec(), a[1].clone()]
                        });
                    }
                }
                Some(deadline) if self.check_already_expired(deadline) => {
                    // port of valkey-9.1.2 db.c:deleteExpiredKeyFromOverwriteAndPropagate
                    // (`server.lazyfree_lazy_expire`).
                    let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-expire");
                    self.db_delete(db, &a[1], allow_async);
                    self.expired_keys += 1;
                    self.key_deleted(db, a[1].clone(), notify::EXPIRED, true);
                }
                Some(deadline) => {
                    // The bulk reply of a raw string of at least 16 KiB references the object
                    // (min-string-size-avoid-copy-reply), so adding the expire slot copies it.
                    let database = self.store.db(db).unwrap();
                    let shared = database.encoding(&a[1]) == Some(Encoding::Raw)
                        && v.as_ref().is_some_and(|value| value.len() >= 16_384);
                    database.set_expire_shared(&a[1], Some(deadline), shared);
                    self.key_changed(db, &a[1], &[notify::EXPIRE], || {
                        vec![
                            b"PEXPIREAT".to_vec(),
                            a[1].clone(),
                            deadline.to_string().into_bytes(),
                        ]
                    });
                }
            }
        }
        v.map_or_else(null, |x| bulk(&x))
    }
    // port of valkey-9.1.2 db.c:delCommand
    // port of valkey-9.1.2 db.c:delGenericCommand: DEL uses
    // `server.lazyfree_lazy_user_del`, UNLINK is always async.
    fn del(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity(&String::from_utf8_lossy(&a[0]).to_ascii_lowercase());
        }
        let unlink = eq(&a[0], b"unlink");
        let user_async = self.lazyfree_enabled(b"lazyfree-lazy-user-del");
        let mut n = 0;
        for k in &a[1..] {
            if self.expire_if_needed(db, k) {
                continue;
            }
            if self.db_delete(db, k, unlink || user_async) {
                n += 1;
                self.forget_fixture(db, k);
                // The event fires inside the loop, so a later key's expiry comes after it.
                self.key_touched(db, k, &[notify::DEL]);
            }
        }
        if n > 0 {
            self.propagate_uncounted(|| a.to_vec());
        }
        integer(n)
    }
    // port of valkey-9.1.2 db.c:existsCommand
    fn exists(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("exists");
        }
        integer(
            a[1..]
                .iter()
                .filter(|k| match self.value_notouch(db, k) {
                    Ok(Some(_)) | Err(()) => true,
                    Ok(None) => false,
                })
                .count() as i64,
        )
    }
    // port of valkey-9.1.2 db.c:lookupKeyRead
    // port of valkey-9.1.2 db.c:typeCommand
    pub(super) fn typ(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("type");
        }
        let t = match self.value_notouch(db, &a[1]) {
            Err(()) => self.type_name(db, &a[1]),
            Ok(Some(_)) => "string",
            Ok(None) => "none",
        };
        simple(t.as_bytes())
    }
    // port of valkey-9.1.2 db.c:dbsizeCommand
    fn dbsize(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("dbsize");
        }
        let now = self.now_ms;
        let mut expired = Vec::new();
        let mut cursor = 0;
        let mut sampled = 0usize;
        // dbsizeCommand() itself deletes nothing: this models the fast expire cycle that runs
        // before the command is read, so it only exists while active expiry is enabled.
        loop {
            if !self.active_expire_enabled {
                break;
            }
            cursor = self
                .store
                .db(db)
                .unwrap()
                .scan_expiring(cursor, |_, key, deadline| {
                    if sampled >= 20 {
                        return;
                    }
                    sampled += 1;
                    if expiry::is_due(deadline, now) {
                        expired.push(key.to_vec());
                    }
                });
            if cursor == 0 || sampled >= 20 {
                break;
            }
        }
        for key in expired {
            let _ = self.value_peek(db, &key);
        }
        integer(self.store.db(db).unwrap().len() as i64)
    }
    // port of valkey-9.1.2 db.c:flushdbCommand
    pub(super) fn flush(&mut self, db: u32, n: &str, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() > 2 || (a.len() == 2 && !eq(&a[1], b"async") && !eq(&a[1], b"sync")) {
            return syntax();
        }
        let (start, end) = if n == "flushall" {
            (0, 16)
        } else {
            (db as usize, db as usize + 1)
        };
        // port of valkey-9.1.2 db.c:getFlushCommandFlags
        let asynchronous = match a.get(1) {
            Some(option) => eq(option, b"async"),
            None => self
                .config
                .get(b"lazyfree-lazy-user-flush".as_slice())
                .is_some_and(|v| eq(v, b"yes")),
        };
        // A2/Fable §3: classify the kill BEFORE any Db operation. FLUSHALL
        // affects every Db; FLUSHDB only its own.
        let (cause, affected) = if n == "flushall" {
            ("FLUSHALL", None)
        } else {
            ("FLUSHDB", Some(db))
        };
        self.kill_snapshot_for(cause, affected, n == "flushall");
        for i in start..end {
            self.touch_all_watched_keys_in_db(i as u32, None);
            if asynchronous {
                // port of valkey-9.1.2 lazyfree.c:emptyDbAsync: swap in empty tables in
                // O(1); the old ones are freed on the bio thread (`lazyfree_pending`
                // counts them until then, `lazyfreed` after).
                self.store.db(i as u32).unwrap().flush_async();
            } else {
                self.store.db(i as u32).unwrap().flush();
            }
        }
        self.fixture_types.retain(|(fixture_db, _), _| {
            (*fixture_db as usize) < start || (*fixture_db as usize) >= end
        });
        let mut propagated = vec![n.to_ascii_uppercase().into_bytes()];
        if a.len() == 2 {
            propagated.push(a[1].to_ascii_uppercase());
        }
        self.propagate_with(|| propagated);
        simple(b"OK")
    }
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    // port of valkey-9.1.2 db.c:expireIfNeeded
    // port of valkey-9.1.2 db.c:renameGenericCommand
    fn rename(&mut self, db: u32, a: &[Vec<u8>], nx: bool) -> Vec<u8> {
        let n = if nx { "renamenx" } else { "rename" };
        if a.len() != 3 {
            return arity(n);
        }
        let source_kind = self.fixture_types.get(&(db, a[1].clone())).copied();
        let mut object_source = false;
        let v = match self.value_write(db, &a[1]) {
            Err(()) if source_kind.is_some() => self.store.db(db).unwrap().get(&a[1]).unwrap(),
            Err(()) if self.is_object(db, &a[1]) => {
                object_source = true;
                Vec::new()
            }
            Err(()) => return wrong(),
            Ok(None) => return err(b"ERR no such key"),
            Ok(Some(v)) => v,
        };
        if a[1] == a[2] {
            return if nx { integer(0) } else { simple(b"OK") };
        }
        // lookupKeyWrite() of the destination also refreshes its LRU word
        let destination_exists = !matches!(self.value_write(db, &a[2]), Ok(None));
        if nx && destination_exists {
            return integer(0);
        }
        // Both frees of a rename (the destination's old value and the source entry)
        // are `dbDelete`s: `server.lazyfree_lazy_server_del` owns them.
        let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-server-del");
        if object_source {
            // The value object itself moves to the new key (no copy unless a snapshot still
            // needs the original).
            let ttl = self.store.db(db).unwrap().expire(&a[1]);
            let object = self
                .store
                .db(db)
                .unwrap()
                .take_object(&a[1])
                .expect("object");
            self.forget_fixture(db, &a[2]);
            // dbDelete(dst) before dbAdd(dst): the new key does not inherit the old entry's
            // allocation (an expire slot reserved by it).
            self.db_delete(db, &a[2], allow_async);
            self.store
                .db(db)
                .unwrap()
                .set_owned_object(&a[2], object, ttl);
            self.signal_key_as_ready(db, &a[2]);
            self.signal_modified_key(db, &a[1]);
            self.signal_modified_key(db, &a[2]);
            self.notify_keyspace_event((NOTIFY_GENERIC, "rename_from"), &a[1], db);
            self.notify_keyspace_event((NOTIFY_GENERIC, "rename_to"), &a[2], db);
            self.propagate_with(|| a.to_vec());
            return if nx { integer(1) } else { simple(b"OK") };
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        let kind = self.string_kind(db, &a[1]);
        // The value object itself moves to the new key, so its sds is kept.
        let sds = self.store.db(db).unwrap().sds_state(&a[1]);
        self.forget_fixture(db, &a[2]);
        self.place_string(db, &a[2], &v, ttl, kind, sds);
        self.db_delete(db, &a[1], allow_async);
        self.forget_fixture(db, &a[1]);
        if let Some(kind) = source_kind {
            self.fixture_types.insert((db, a[2].clone()), kind);
        }
        // port of valkey-9.1.2 db.c:renameGenericCommand
        self.signal_modified_key(db, &a[1]);
        self.signal_modified_key(db, &a[2]);
        self.notify_keyspace_event((NOTIFY_GENERIC, "rename_from"), &a[1], db);
        self.notify_keyspace_event((NOTIFY_GENERIC, "rename_to"), &a[2], db);
        self.propagate_with(|| a.to_vec());
        if nx { integer(1) } else { simple(b"OK") }
    }
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    // port of valkey-9.1.2 db.c:expireIfNeeded
    // port of valkey-9.1.2 db.c:copyCommand
    pub(super) fn copy(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 {
            return arity("copy");
        }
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
        if dest == db && a[1] == a[2] {
            return err(b"ERR source and destination objects are the same");
        }
        let source_kind = self.fixture_types.get(&(db, a[1].clone())).copied();
        let mut object_source = false;
        let v = match self.value(db, &a[1]) {
            Err(()) if source_kind.is_some() => self.store.db(db).unwrap().get(&a[1]).unwrap(),
            Err(()) if self.is_object(db, &a[1]) => {
                object_source = true;
                Vec::new()
            }
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some(v)) => v,
        };
        let destination_exists = !matches!(self.value_write(dest, &a[2]), Ok(None));
        if !replace && destination_exists {
            return integer(0);
        }
        if object_source {
            // port of valkey-9.1.2 t_list.c:listTypeDup (same encoding as the original)
            let ttl = self.store.db(db).unwrap().expire(&a[1]);
            let object = self
                .store
                .db(db)
                .unwrap()
                .dup_object(&a[1])
                .expect("object");
            self.forget_fixture(dest, &a[2]);
            // COPY ... REPLACE deletes the destination's old value (`dbDelete`).
            self.db_delete(
                dest,
                &a[2],
                self.lazyfree_enabled(b"lazyfree-lazy-server-del"),
            );
            self.store
                .db(dest)
                .unwrap()
                .set_owned_object(&a[2], object, ttl);
            self.signal_key_as_ready(dest, &a[2]);
            self.propagation_db = db;
            self.signal_modified_key(dest, &a[2]);
            // port of valkey-9.1.2 db.c:copyCommand via `dbAdd`: the new key
            // fires `new` even on REPLACE (the old value was deleted first).
            self.notify_keyspace_event((NOTIFY_NEW, "new"), &a[2], dest);
            self.notify_keyspace_event((NOTIFY_GENERIC, "copy_to"), &a[2], dest);
            self.propagate_with(|| a.to_vec());
            return integer(1);
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        let kind = self.string_kind(db, &a[1]);
        self.forget_fixture(dest, &a[2]);
        self.place_string(dest, &a[2], &v, ttl, kind, None);
        if let Some(kind) = source_kind {
            self.fixture_types.insert((dest, a[2].clone()), kind);
        }
        self.propagation_db = db;
        // port of valkey-9.1.2 db.c:copyCommand
        self.signal_modified_key(dest, &a[2]);
        // As above: `dbAdd` fires `new` even on REPLACE.
        self.notify_keyspace_event((NOTIFY_NEW, "new"), &a[2], dest);
        self.notify_keyspace_event((NOTIFY_GENERIC, "copy_to"), &a[2], dest);
        self.propagate_with(|| a.to_vec());
        integer(1)
    }
    // port of valkey-9.1.2 db.c:lookupKeyWrite
    // port of valkey-9.1.2 db.c:expireIfNeeded
    // port of valkey-9.1.2 db.c:moveCommand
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
            return err(b"ERR source and destination objects are the same");
        }
        let source_kind = self.fixture_types.get(&(db, a[1].clone())).copied();
        let mut object_source = false;
        let v = match self.value_write(db, &a[1]) {
            Err(()) if source_kind.is_some() => match self.store.db(db).unwrap().get(&a[1]) {
                Some(v) => v,
                None => return integer(0),
            },
            Err(()) if self.is_object(db, &a[1]) => {
                object_source = true;
                Vec::new()
            }
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some(v)) => v,
        };
        if !matches!(self.value_write(to as u32, &a[1]), Ok(None)) {
            return integer(0);
        }
        if object_source {
            self.propagation_db = db;
            self.signal_modified_key(db, &a[1]);
            self.signal_modified_key(to as u32, &a[1]);
            self.notify_keyspace_event((NOTIFY_GENERIC, "move_from"), &a[1], db);
            self.notify_keyspace_event((NOTIFY_GENERIC, "move_to"), &a[1], to as u32);
            self.propagate_with(|| vec![b"MOVE".to_vec(), a[1].clone(), a[2].clone()]);
            let ttl = self.store.db(db).unwrap().expire(&a[1]);
            let object = self
                .store
                .db(db)
                .unwrap()
                .take_object(&a[1])
                .expect("object");
            self.store
                .db(to as u32)
                .unwrap()
                .set_owned_object(&a[1], object, ttl);
            self.signal_key_as_ready(to as u32, &a[1]);
            return integer(1);
        }
        self.propagation_db = db;
        // port of valkey-9.1.2 db.c:moveCommand
        self.signal_modified_key(db, &a[1]);
        self.signal_modified_key(to as u32, &a[1]);
        self.notify_keyspace_event((NOTIFY_GENERIC, "move_from"), &a[1], db);
        self.notify_keyspace_event((NOTIFY_GENERIC, "move_to"), &a[1], to as u32);
        self.propagate_with(|| vec![b"MOVE".to_vec(), a[1].clone(), a[2].clone()]);
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        let kind = self.string_kind(db, &a[1]);
        let sds = self.store.db(db).unwrap().sds_state(&a[1]);
        self.place_string(to as u32, &a[1], &v, ttl, kind, sds);
        // MOVE's removal of the source entry is a `dbDelete` (`server-del`).
        self.db_delete(
            db,
            &a[1],
            self.lazyfree_enabled(b"lazyfree-lazy-server-del"),
        );
        if let Some(kind) = self.forget_fixture(db, &a[1]) {
            self.fixture_types.insert((to as u32, a[1].clone()), kind);
        }
        integer(1)
    }
    // port of valkey-9.1.2 db.c:swapdbCommand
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
            return err(b"ERR DB index is out of range");
        }
        // A2/Fable §3: `swap_dbs` aborts every Db's snapshot, so a swap while
        // a run is active is a kill regardless of which Dbs it names.
        self.kill_snapshot_for("SWAPDB", None, false);
        self.touch_all_watched_keys_in_db(x as u32, Some(y as u32));
        self.touch_all_watched_keys_in_db(y as u32, Some(x as u32));
        self.store.swap_dbs(x as u32, y as u32);
        // port of valkey-9.1.2 db.c:dbSwapDatabases (scanDatabaseForReadyKeys)
        self.scan_database_for_ready_keys(x as u32);
        self.scan_database_for_ready_keys(y as u32);
        let mut moved = Vec::new();
        self.fixture_types.retain(|(db, key), kind| {
            if *db == x as u32 || *db == y as u32 {
                moved.push((*db, key.clone(), *kind));
                false
            } else {
                true
            }
        });
        for (db, key, kind) in moved {
            let target = if db == x as u32 { y as u32 } else { x as u32 };
            self.fixture_types.insert((target, key), kind);
        }
        self.propagate_with(|| a.to_vec());
        simple(b"OK")
    }
    // port of valkey-9.1.2 expire.c:expireGenericCommand
    pub(super) fn expire(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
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
        } else if let Some(x) = self.now_ms.checked_add(raw) {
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
        // lookupKeyWrite() also refreshes the LRU word of the key
        if matches!(self.value_write(db, &a[1]), Ok(None)) {
            return integer(0);
        }
        let current_ttl = self.store.db(db).unwrap().expire(&a[1]);
        if (nx && current_ttl.is_some())
            || (xx && current_ttl.is_none())
            || (gt && current_ttl.is_none())
            || (gt && current_ttl.is_some_and(|current| deadline <= current))
            || (lt && current_ttl.is_some_and(|current| deadline >= current))
        {
            return integer(0);
        }
        if self.check_already_expired(deadline) {
            // port of valkey-9.1.2 db.c:deleteExpiredKeyFromOverwriteAndPropagate
            // (`server.lazyfree_lazy_expire`).
            let allow_async = self.lazyfree_enabled(b"lazyfree-lazy-expire");
            self.db_delete(db, &a[1], allow_async);
            self.forget_fixture(db, &a[1]);
            self.expired_keys += 1;
            self.key_deleted(db, a[1].clone(), notify::EXPIRED, true);
        } else {
            self.store.db(db).unwrap().set_expire(&a[1], Some(deadline));
            self.key_changed(db, &a[1], &[notify::EXPIRE], || {
                let mut propagated = vec![
                    b"PEXPIREAT".to_vec(),
                    a[1].clone(),
                    deadline.to_string().into_bytes(),
                ];
                propagated.extend(a[3..].iter().cloned());
                propagated
            });
        }
        integer(1)
    }
    // port of valkey-9.1.2 expire.c:expiretimeCommand
    // port of valkey-9.1.2 expire.c:pexpiretimeCommand
    fn expiretime(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        if a.len() != 2 {
            return arity(if ms { "pexpiretime" } else { "expiretime" });
        }
        self.ttl_generic(db, &a[1], ms, true)
    }
    // port of valkey-9.1.2 expire.c:ttlCommand
    // port of valkey-9.1.2 expire.c:pttlCommand
    fn ttl(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        if a.len() != 2 {
            return arity(if ms { "pttl" } else { "ttl" });
        }
        self.ttl_generic(db, &a[1], ms, false)
    }
    // port of valkey-9.1.2 expire.c:ttlGenericCommand
    fn ttl_generic(&mut self, db: u32, key: &[u8], output_ms: bool, output_abs: bool) -> Vec<u8> {
        let exists = match self.value_notouch(db, key) {
            Ok(Some(_)) | Err(()) => true,
            Ok(None) => false,
        };
        if !exists {
            return integer(-2);
        }
        let Some(expire) = self.store.db(db).unwrap().expire(key) else {
            return integer(-1);
        };
        let ttl = if output_abs {
            expire
        } else {
            expire - self.now_ms
        }
        .max(0);
        integer(if output_ms {
            ttl
        } else {
            ttl.saturating_add(500) / 1000
        })
    }
    // port of valkey-9.1.2 expire.c:persistCommand
    fn persist(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("persist");
        }
        let exists = match self.value_write(db, &a[1]) {
            Ok(Some(_)) | Err(()) => true,
            Ok(None) => false,
        };
        let had_expire = exists && self.store.db(db).unwrap().expire(&a[1]).is_some();
        if had_expire {
            self.store.db(db).unwrap().set_expire(&a[1], None);
            self.key_changed(db, &a[1], &[notify::PERSIST], || {
                vec![b"PERSIST".to_vec(), a[1].clone()]
            });
        }
        integer(i64::from(had_expire && exists))
    }
    // port of valkey-9.1.2 db.c:keysCommand
    fn keys(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("keys");
        }
        let mut found = Vec::new();
        let database = self.store.db(db).unwrap();
        let mut cursor = 0;
        loop {
            cursor = database.scan_keys(cursor, |_, k| {
                if glob(&a[1], k) {
                    found.push(k.to_vec())
                }
            });
            if cursor == 0 {
                break;
            }
        }
        // keysCommand() skips logically expired keys but never deletes them.
        let now = self.now_ms;
        let database = self.store.db(db).unwrap();
        let live = found
            .into_iter()
            .filter(|key| {
                !database
                    .expire(key)
                    .is_some_and(|deadline| expiry::is_due(deadline, now))
            })
            .collect::<Vec<_>>();
        array(&live)
    }
    // port of valkey-9.1.2 db.c:randomkeyCommand
    fn randomkey(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("randomkey");
        }
        self.random_counter = self
            .random_counter
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1);
        for attempt in 0..5 {
            let mut keys = Vec::new();
            let cursor = (self.random_counter as usize).wrapping_add(attempt);
            self.store
                .db(db)
                .unwrap()
                .scan_keys(cursor, |_, key| keys.push(key.to_vec()));
            if keys.is_empty() {
                continue;
            }
            let start = self.random_counter as usize % keys.len();
            for offset in 0..keys.len() {
                let key = &keys[(start + offset) % keys.len()];
                match self.value_peek(db, key) {
                    Ok(Some(_)) | Err(()) => return bulk(key),
                    Ok(None) if self.is_typed(db, key) => {
                        return bulk(key);
                    }
                    Ok(None) => {}
                }
            }
        }
        null()
    }
    // port of valkey-9.1.2 db.c:scanCommand
    // port of valkey-9.1.2 db.c:scanCommand
    fn scan(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("scan");
        }
        // port of valkey-9.1.2 db.c:parseScanCursorOrReply
        let Some(mut cursor) = string2ull(&a[1]) else {
            return err(b"ERR invalid cursor");
        };
        // port of valkey-9.1.2 db.c:parseScanOptionsOrReply
        let mut pattern = b"*".to_vec();
        let mut count = 10usize;
        let mut kind: Option<Vec<u8>> = None;
        let mut i = 2;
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
                i += 2
            } else if eq(&a[i], b"match") && more {
                pattern = a[i + 1].clone();
                i += 2
            } else if eq(&a[i], b"type") && more {
                if ![
                    b"string".as_slice(),
                    b"list",
                    b"set",
                    b"zset",
                    b"hash",
                    b"stream",
                ]
                .iter()
                .any(|known| eq(known, &a[i + 1]))
                {
                    return err(format!(
                        "ERR unknown type name '{}'",
                        String::from_utf8_lossy(&a[i + 1])
                    )
                    .as_bytes());
                }
                kind = Some(a[i + 1].clone());
                i += 2
            } else if eq(&a[i], b"novalues") {
                return err(b"ERR NOVALUES option can only be used in HSCAN");
            } else if eq(&a[i], b"noscores") {
                return err(b"ERR NOSCORES option can only be used in ZSCAN");
            } else {
                return syntax();
            }
        }
        let mut all = Vec::new();
        let max_scan = count.saturating_mul(10).max(1);
        for _ in 0..max_scan {
            let mut page = Vec::new();
            let next = self
                .store
                .db(db)
                .unwrap()
                .scan_keys(cursor as usize, |_, k| {
                    page.push(k.to_vec());
                });
            cursor = next as u64;
            for key in page {
                if !glob(&pattern, &key) {
                    continue;
                }
                let actual: &[u8] =
                    if let Some(fixture) = self.fixture_types.get(&(db, key.clone())) {
                        fixture.as_bytes()
                    } else {
                        match self.value_peek(db, &key) {
                            Ok(Some(_)) => b"string",
                            Ok(None) => continue,
                            Err(()) => self.type_name(db, &key).as_bytes(),
                        }
                    };
                if kind.as_ref().is_none_or(|wanted| eq(wanted, actual)) {
                    all.push(key);
                }
            }
            if cursor == 0 || all.len() >= count {
                break;
            }
        }
        scan_reply(cursor, &all)
    }
    // port of valkey-9.1.2 db.c:lookupKeyRead
    // port of valkey-9.1.2 object.c:objectCommand
    fn object(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() == 2 && eq(&a[1], b"help") {
            return include_bytes!("object_help.resp").to_vec();
        }
        if a.len() != 3 {
            return if let Some(subcommand) = a.get(1) {
                arity(&format!(
                    "object|{}",
                    String::from_utf8_lossy(subcommand).to_ascii_lowercase()
                ))
            } else {
                arity("object")
            };
        }
        let kind = self.fixture_types.get(&(db, a[2].clone())).copied();
        let exists = match self.value_notouch(db, &a[2]) {
            Err(()) => true,
            Ok(Some(_)) => true,
            Ok(None) => false,
        };
        if !exists {
            return null();
        }
        // port of valkey-9.1.2 object.c:objectCommand
        let lfu = self
            .config
            .get(b"maxmemory-policy".as_slice())
            .is_some_and(|policy| policy.ends_with(b"lfu"));
        if eq(&a[1], b"idletime") {
            if lfu {
                return err(b"ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.");
            }
            // port of valkey-9.1.2 lrulfu.c:lru_getIdleSecs
            let lru = self.store.db(db).unwrap().lru(&a[2]).unwrap_or(0);
            integer(i64::from(
                keyspace::lru_clock().wrapping_sub(lru) & 0x00ff_ffff,
            ))
        } else if eq(&a[1], b"encoding") {
            if let Some(kind) = kind {
                return bulk(match kind {
                    "list" | "set" | "hash" => b"listpack",
                    _ => b"raw",
                });
            }
            match self.store.db(db).unwrap().encoding(&a[2]) {
                None => null(),
                // port of valkey-9.1.2 object.c:strEncoding
                Some(encoding) => bulk(encoding.name().as_bytes()),
            }
        } else if eq(&a[1], b"freq") {
            err(b"ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.")
        } else if eq(&a[1], b"refcount") {
            integer(1)
        } else {
            err(format!(
                "ERR unknown subcommand '{}'. Try OBJECT HELP.",
                String::from_utf8_lossy(&a[1])
            )
            .as_bytes())
        }
    }
    // port of valkey-9.1.2 object.c:objectComputeSize
    // port of valkey-9.1.2 object.c:memoryCommand
    pub(super) fn memory(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() == 2 && eq(&a[1], b"help") {
            include_bytes!("memory_help.resp").to_vec()
        } else if a.len() == 2 && eq(&a[1], b"usage") {
            arity("memory|usage")
        } else if a.len() >= 3 && eq(&a[1], b"usage") {
            let mut samples = 5i64;
            let mut i = 3;
            while i < a.len() {
                if !eq(&a[i], b"samples") {
                    return syntax();
                }
                if i + 1 >= a.len() {
                    return syntax();
                }
                let Some(n) = i64v(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                if n < 0 {
                    return syntax();
                }
                samples = n;
                i += 2;
            }
            // samples 0 means all the nodes (memoryCommand: LLONG_MAX).
            let samples = if samples == 0 {
                usize::MAX
            } else {
                samples as usize
            };
            // port of valkey-9.1.2 object.c:memoryCommand (dbFind: no lazy expiry, no stats)
            if let Some(kind) = self.fixture_types.get(&(db, a[2].clone())).copied()
                && self.store.db(db).unwrap().get(&a[2]).is_some()
            {
                // List, set and hash sizes are deferred to P1.
                return integer(match kind {
                    "list" | "set" | "hash" => 40,
                    _ => 0,
                });
            }
            let database = self.store.db(db).unwrap();
            match database.object_layout(&a[2]) {
                None => null(),
                Some(layout) => {
                    let mut size = object_compute_size(&layout);
                    // port of valkey-9.1.2 object.c:objectComputeSize (OBJ_LIST): the sum is
                    // made in floating point together with the object header.
                    if let Ok(Some(list)) = database.list_ref(&a[2]) {
                        size = list.memory_usage(size, samples);
                    // port of valkey-9.1.2 object.c:objectComputeSize (OBJ_HASH):
                    // the sample walk validates against the command time
                    // (expired-but-unreclaimed fields are skipped), like C.
                    } else if let Ok(Some(hash)) = database.hash_ref(&a[2]) {
                        size = keyspace::hash::with_hash_now(self.now_ms, || {
                            hash.memory_usage(size, samples)
                        });
                    // port of valkey-9.1.2 object.c:objectComputeSize (OBJ_SET):
                    // the block at its size class, or the table usage plus the
                    // sampled average member size times the member count.
                    } else if let Ok(Some(set)) = database.set_ref(&a[2]) {
                        size = set.memory_usage(size, samples);
                    }
                    integer(size as i64)
                }
            }
        } else if a.len() == 2 && eq(&a[1], b"doctor") {
            let mut used = 0usize;
            for index in 0..DB_COUNT {
                let db = self.store.db(index as u32).unwrap();
                let mut total = 0usize;
                let mut cursor = 0;
                loop {
                    cursor = db.scan_keys(cursor, |db, key| {
                        total = total.saturating_add(db.get(key).map_or(0, |value| value.len()));
                    });
                    if cursor == 0 {
                        break;
                    }
                }
                used = used.saturating_add(total);
            }
            if used < 5 * 1024 * 1024 {
                bulk(b"Hi Sam, this instance is empty or is using very little memory, my issues detector can't be used in these conditions. Please, leave for your mission on Earth and fill it with some data. The new Sam and I will be back to our programming as soon as I finished rebooting.\n")
            } else {
                bulk(b"Hi Sam, I can't find any memory issue in your instance. I can only account for what occurs on this base.\n")
            }
        } else {
            err(b"ERR syntax error")
        }
    }
    // port of valkey-9.1.2 cluster.c:dumpCommand
    pub(super) fn dump(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("dump");
        }
        match self.value(db, &a[1]) {
            Err(()) if self.is_object(db, &a[1]) => {
                // port of valkey-9.1.2 cluster.c:createDumpPayload (rdbSaveObjectType and
                // rdbSaveObject, with `server.rdb_compression` as C reads it).
                let compress = self
                    .config
                    .get(b"rdbcompression".as_slice())
                    .is_some_and(|v| eq(v, b"yes"));
                let object = self.store.db(db).unwrap().object(&a[1]).expect("object");
                let mut payload = vec![0];
                let code = object.rdb_dump(&mut payload, compress);
                payload[0] = code;
                // `rdb_dump` appends the body after the type byte placeholder.
                bulk(&finish_dump_payload(payload))
            }
            Err(()) => wrong(),
            Ok(None) => null(),
            Ok(Some(v)) => bulk(&rdb_string_payload(&v)),
        }
    }
    // port of valkey-9.1.2 cluster.c:restoreCommand
    pub(super) fn restore(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 4 {
            return arity("restore");
        }
        let (mut replace, mut absttl) = (false, false);
        let mut saw_lru_policy = false;
        let mut i = 4;
        while i < a.len() {
            if eq(&a[i], b"replace") {
                replace = true;
                i += 1;
            } else if eq(&a[i], b"absttl") {
                absttl = true;
                i += 1;
            } else if eq(&a[i], b"idletime") && i + 1 < a.len() {
                if saw_lru_policy {
                    return syntax();
                }
                saw_lru_policy = true;
                let Some(idle) = string2ll(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                if idle < 0 {
                    return err(b"ERR Invalid IDLETIME value, must be >= 0");
                }
                i += 2;
            } else if eq(&a[i], b"freq") && i + 1 < a.len() {
                if saw_lru_policy {
                    return syntax();
                }
                saw_lru_policy = true;
                let Some(freq) = string2ll(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                if !(0..=255).contains(&freq) {
                    return err(b"ERR Invalid FREQ value, must be >= 0 and <= 255");
                }
                i += 2;
            } else {
                return syntax();
            }
        }
        if self.store.db(db).unwrap().contains(&a[1]) && !replace {
            return err(b"BUSYKEY Target key name already exists.");
        }
        let Some(mut ttl) = string2ll(&a[2]) else {
            return err(b"ERR value is not an integer or out of range");
        };
        if ttl < 0 {
            return err(b"ERR Invalid TTL value, must be >= 0");
        }
        if ttl > 0 && !absttl && self.now_ms.checked_add(ttl).is_none() {
            return simple(b"OK");
        }
        let payload = &a[3];
        if payload.len() < 10 {
            return err(b"ERR DUMP payload version or checksum are wrong");
        }
        let footer = payload.len() - 10;
        let version = u16::from_le_bytes([payload[footer], payload[footer + 1]]);
        let checksum = u64::from_le_bytes(payload[payload.len() - 8..].try_into().unwrap());
        // port of valkey-9.1.2 cluster.c:verifyDumpPayload (rdbIsVersionAccepted(rdbver, 0, 0))
        // (`DEBUG set-skip-checksum-validation 1` skips the CRC64 compare, not the version check)
        if !rdb_load::version_accepted(u32::from(version), false, false, self.rdb_version_relaxed())
            || (!self.skip_checksum_validation
                && keyspace::snapshot_stream::crc64(0, &payload[..payload.len() - 8]) != checksum)
        {
            return err(b"ERR DUMP payload version or checksum are wrong");
        }
        // Valkey's RDB reader can consume into the version/checksum footer when
        // a malformed string declares more bytes than the object body contains.
        let object_data = payload.as_slice();
        let mut loaded_object = None;
        let (value, fixture_type) = if matches!(
            object_data.first(),
            Some(&1 | &10 | &14 | &18 | &4 | &9 | &13 | &16 | &22 | &2 | &11 | &20)
        ) {
            // port of valkey-9.1.2 cluster.c:restoreCommand (rdbLoadObject)
            match rdb_load::load_dump_object(object_data) {
                Ok(rdb_load::Loaded::List(object))
                | Ok(rdb_load::Loaded::Hash(object))
                | Ok(rdb_load::Loaded::Set(object)) => loaded_object = Some(object),
                Err(rdb_load::LoadError::Failed(message)) => {
                    // port of valkey-9.1.2 rdb.c:rdbReportError (RESTORE context: logged at verbose)
                    self.log_verbose(&format!(
                        "Internal error in RDB reading offset 0, function at rdb.c -> {message}"
                    ));
                    return err(b"ERR Bad data format");
                }
                _ => return err(b"ERR Bad data format"),
            }
            (Vec::new(), None)
        } else if let Some(value) = rdb_load_string(object_data) {
            (value, None)
        } else {
            return err(b"ERR Bad data format");
        };
        if ttl > 0 && !absttl {
            ttl += self.now_ms;
        }
        // The previous value is deleted before the new object is added (REPLACE):
        // `dbDelete`, owned by `server.lazyfree_lazy_server_del`.
        if let Some(object) = loaded_object {
            self.forget_fixture(db, &a[1]);
            let expire = if ttl > 0 { Some(ttl) } else { None };
            self.db_delete(
                db,
                &a[1],
                self.lazyfree_enabled(b"lazyfree-lazy-server-del"),
            );
            self.store
                .db(db)
                .unwrap()
                .set_owned_object(&a[1], object, expire);
            self.signal_key_as_ready(db, &a[1]);
        } else {
            self.place_string(
                db,
                &a[1],
                &value,
                if ttl > 0 { Some(ttl) } else { None },
                StrKind::Auto,
                None,
            );
            self.forget_fixture(db, &a[1]);
            if let Some(kind) = fixture_type {
                self.fixture_types.insert((db, a[1].clone()), kind);
            }
        }
        // port of valkey-9.1.2 cluster.c:restoreCommand
        let mut propagated = a.to_vec();
        propagated[2] = ttl.to_string().into_bytes();
        if ttl > 0 && !absttl {
            propagated.push(b"ABSTTL".to_vec());
        }
        // port of valkey-9.1.2 cluster.c:restoreCommand
        self.key_changed(db, &a[1], &[(NOTIFY_GENERIC, "restore")], || propagated);
        simple(b"OK")
    }
    // port of valkey-9.1.2 networking.c:helloCommand
    // Only RESP2 is implemented: HELLO 2 answers with the server properties, HELLO 3 is
    // refused with NOPROTO, which tells a client to stay on RESP2.
    fn hello(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        let mut next = 1;
        if a.len() >= 2 {
            match string2ll(&a[1]) {
                None => return err(b"ERR Protocol version is not an integer or out of range"),
                Some(2) => next = 2,
                Some(_) => return err(b"NOPROTO unsupported protocol version"),
            }
        }
        // Options: AUTH <username> <password> (no authentication is configured, so it is
        // refused as Valkey does with a wrong password) and SETNAME <name>.
        let mut name = None;
        while next < a.len() {
            let more = a.len() - next - 1;
            if eq(&a[next], b"auth") && more >= 2 {
                return err(b"WRONGPASS invalid username-password pair or user is disabled.");
            } else if eq(&a[next], b"setname") && more >= 1 {
                if a[next + 1]
                    .iter()
                    .any(|byte| *byte <= b' ' || *byte == 0x7f)
                {
                    return err(
                        b"ERR Client names cannot contain spaces, newlines or special characters.",
                    );
                }
                name = Some(a[next + 1].clone());
                next += 2;
            } else {
                return err(format!(
                    "ERR Syntax error in HELLO option '{}'",
                    String::from_utf8_lossy(&a[next])
                )
                .as_bytes());
            }
        }
        if let Some(name) = name {
            c.name = Some(name);
        }
        let mut out = b"*14\r\n".to_vec();
        for (key, value) in [("server", "valkey"), ("version", info::VALKEY_VERSION)] {
            out.extend(bulk(key.as_bytes()));
            out.extend(bulk(value.as_bytes()));
        }
        out.extend(bulk(b"proto"));
        out.extend(integer(2));
        out.extend(bulk(b"id"));
        out.extend(integer(c.id as i64));
        for (key, value) in [("mode", "standalone"), ("role", "master")] {
            out.extend(bulk(key.as_bytes()));
            out.extend(bulk(value.as_bytes()));
        }
        out.extend(bulk(b"modules"));
        out.extend_from_slice(b"*0\r\n");
        out
    }
    // port of valkey-9.1.2 server.c:timeCommand
    fn time(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 1 {
            return arity("time");
        }
        let n = self.now_us.max(0) as u64;
        array(&[
            (n / 1_000_000).to_string().into_bytes(),
            (n % 1_000_000).to_string().into_bytes(),
        ])
    }
    // port of valkey-9.1.2 functions.c:functionFlushCommand
    // port of valkey-9.1.2 server.c:processCommand
    // port of valkey-9.1.2 functions.c:functionListCommand
    // port of valkey-9.1.2 functions.c:functionFlushCommand
    fn function(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("function");
        }
        if eq(&a[1], b"list") {
            let (mut with_code, mut library_name) = (false, false);
            let mut i = 2;
            while i < a.len() {
                if !with_code && eq(&a[i], b"withcode") {
                    with_code = true;
                } else if !library_name && eq(&a[i], b"libraryname") {
                    if i + 1 >= a.len() {
                        return err(b"ERR library name argument was not given");
                    }
                    library_name = true;
                    i += 1;
                } else {
                    return err(
                        format!("ERR Unknown argument {}", String::from_utf8_lossy(&a[i]))
                            .as_bytes(),
                    );
                }
                i += 1;
            }
            // No library can be loaded (FUNCTION LOAD is outside the supported surface).
            return array(&[]);
        }
        if eq(&a[1], b"flush") {
            if a.len() > 3 || (a.len() == 3 && !eq(&a[2], b"sync") && !eq(&a[2], b"async")) {
                if a.len() > 3 {
                    return err(
                        format!(
                            "ERR unknown subcommand or wrong number of arguments for '{}'. Try {} HELP.",
                            String::from_utf8_lossy(&a[1]),
                            String::from_utf8_lossy(&a[0]).to_ascii_uppercase()
                        )
                        .as_bytes(),
                    );
                }
                return err(b"ERR FUNCTION FLUSH only supports SYNC|ASYNC option");
            }
            self.propagate_with(|| a.to_vec());
            return simple(b"OK");
        }
        err(format!(
            "ERR unknown subcommand '{}'. Try FUNCTION HELP.",
            String::from_utf8_lossy(&a[1])
        )
        .as_bytes())
    }
    // port of valkey-9.1.2 networking.c:catClientInfoString
    // port of valkey-9.1.2 networking.c:clientCommand
    fn client(&mut self, c: &mut Client, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("client");
        }
        if a.len() == 2 && eq(&a[1], b"help") {
            include_bytes!("client_help.resp").to_vec()
        } else if eq(&a[1], b"id") && a.len() == 2 {
            integer(c.id as i64)
        } else if eq(&a[1], b"id") {
            arity("client|id")
        } else if eq(&a[1], b"setname") && a.len() == 3 {
            if a[2].iter().any(|byte| *byte <= b' ' || *byte == 0x7f) {
                return err(
                    b"ERR Client names cannot contain spaces, newlines or special characters.",
                );
            }
            c.name = Some(a[2].clone());
            simple(b"OK")
        } else if eq(&a[1], b"setname") {
            arity("client|setname")
        } else if eq(&a[1], b"getname") && a.len() == 2 {
            c.name.as_ref().map_or_else(null, |x| bulk(x))
        } else if eq(&a[1], b"getname") {
            arity("client|getname")
        // port of valkey-9.1.2 networking.c:clientSetinfoCommand
        } else if eq(&a[1], b"setinfo") && a.len() == 4 {
            if !eq(&a[2], b"lib-name") && !eq(&a[2], b"lib-ver") {
                return err(format!(
                    "ERR Unrecognized option '{}'",
                    String::from_utf8_lossy(&a[2])
                )
                .as_bytes());
            }
            if !a[3].iter().all(|byte| (b'!'..=b'~').contains(byte)) {
                return err(format!(
                    "ERR {} cannot contain spaces, newlines or special characters.",
                    String::from_utf8_lossy(&a[2])
                )
                .as_bytes());
            }
            let value = (!a[3].is_empty()).then(|| a[3].clone());
            if eq(&a[2], b"lib-name") {
                c.lib_name = value;
            } else {
                c.lib_ver = value;
            }
            simple(b"OK")
        } else if eq(&a[1], b"setinfo") {
            arity("client|setinfo")
        // port of valkey-9.1.2 networking.c:clientNoTouchCommand
        } else if eq(&a[1], b"no-touch") && a.len() == 3 {
            if eq(&a[2], b"on") {
                c.blocking.no_touch = true;
            } else if eq(&a[2], b"off") {
                c.blocking.no_touch = false;
            } else {
                return syntax();
            }
            simple(b"OK")
        } else if eq(&a[1], b"no-touch") {
            arity("client|no-touch")
        } else if eq(&a[1], b"pause") && a.len() >= 3 && a.len() <= 4 {
            self.client_pause(a)
        } else if eq(&a[1], b"pause") {
            arity("client|pause")
        } else if eq(&a[1], b"unpause") && a.len() == 2 {
            self.client_unpause()
        } else if eq(&a[1], b"unpause") {
            arity("client|unpause")
        } else if eq(&a[1], b"unblock") && a.len() >= 3 {
            self.client_unblock(a)
        } else if eq(&a[1], b"unblock") {
            arity("client|unblock")
        } else if eq(&a[1], b"list") {
            self.client_list(c, a)
        } else if eq(&a[1], b"info") && a.len() == 2 {
            let line = self.client_info_line(c);
            bulk(format!("{line}\n").as_bytes())
        } else {
            err(format!(
                "ERR unknown subcommand '{}'. Try CLIENT HELP.",
                String::from_utf8_lossy(&a[1])
            )
            .as_bytes())
        }
    }
    // port of valkey-9.1.2 networking.c:catClientInfoString
    pub(super) fn client_info_line(&self, c: &Client) -> String {
        let addr = c
            .socket
            .as_ref()
            .and_then(|socket| socket.peer_addr().ok())
            .map_or_else(|| "unknown:0".to_string(), |addr| addr.to_string());
        let laddr = c
            .socket
            .as_ref()
            .and_then(|socket| socket.local_addr().ok())
            .map_or_else(|| "unknown:0".to_string(), |addr| addr.to_string());
        let fd = client_socket_id(c);
        let name = c.name.as_deref().map_or_else(String::new, |value| {
            String::from_utf8_lossy(value).into_owned()
        });
        let lib_name = c.lib_name.as_deref().map_or_else(String::new, |value| {
            String::from_utf8_lossy(value).into_owned()
        });
        let lib_ver = c.lib_ver.as_deref().map_or_else(String::new, |value| {
            String::from_utf8_lossy(value).into_owned()
        });
        let last_command = if c.last_command.is_empty() {
            "NULL"
        } else {
            c.last_command
        };
        // port of valkey-9.1.2 networking.c:catClientInfoString (whole seconds of the cached clock)
        let now_secs = self.now_ms / 1000;
        let age = now_secs - c.connected_at;
        let idle = now_secs - c.last_interaction;
        let multi = match &c.transaction {
            Some(queued) => queued.len() as i64,
            None if c.multi_state => 0,
            None => -1,
        };
        let mut flags = String::new();
        if c.replica {
            flags.push('S');
        }
        if c.transaction.is_some() {
            flags.push('x');
        }
        if c.blocking.state.is_some() {
            flags.push('b');
        }
        if self.watch_dirty_flag(c) {
            flags.push('d');
        }
        if c.blocking.unblocked {
            flags.push('u');
        }
        if c.blocking.no_touch {
            flags.push('T');
        }
        if flags.is_empty() {
            flags.push('N');
        }
        format!(
            "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} capa= db={} sub=0 psub=0 ssub=0 multi={} watch={} qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=16384 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user=default redir=-1 resp={} lib-name={} lib-ver={} tot-net-in=0 tot-net-out=0 tot-cmds={}",
            c.id,
            addr,
            laddr,
            fd,
            name,
            age,
            idle,
            flags,
            c.db,
            multi,
            self.watched_key_count(c),
            last_command,
            c.resp,
            lib_name,
            lib_ver,
            c.commands_processed
        )
    }
    // port of valkey-9.1.2 config.c:configGetCommand
    // port of valkey-9.1.2 config.c:configSetCommand
    pub(super) fn config(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("config");
        }
        if a.len() == 2 && eq(&a[1], b"help") {
            include_bytes!("config_help.resp").to_vec()
        } else if eq(&a[1], b"resetstat") {
            self.total_connections_received = 0;
            self.total_commands = 0;
            self.hits = 0;
            self.misses = 0;
            self.expired_keys = 0;
            self.stats.clear();
            self.error_stats.clear();
            self.total_error_replies = 0;
            self.prev_err_count = 0;
            // port of valkey-9.1.2 lazyfree.c:lazyfreeResetStats
            keyspace::lazyfree::reset_stats();
            // 4c-B (FQ-12): CONFIG RESETSTAT also clears the snapshot per-run
            // engine counters (l1 captures, copy/pump maxima, the latch) and the
            // server-side per-run event-loop stats. It never touches the
            // `snapshot_last_*` fields or control state (e.g.
            // `snapshot_t_last_work_us`). A mid-save RESETSTAT therefore
            // invalidates that run's per-run counters while `CloneState.touched`
            // survives (documented in PORT-MAP).
            keyspace::reset_snapshot_metrics();
            self.snapshot_iter_pump_capture_max_us = 0;
            self.snapshot_iter_hist = [0; SNAPSHOT_ITER_HIST_BUCKETS];
            self.snapshot_eventloop_iter_max_us = 0;
            self.snapshot_eventloop_iters_over_10ms = 0;
            simple(b"OK")
        } else if eq(&a[1], b"get") {
            self.config_get(a)
        } else if eq(&a[1], b"set") {
            self.config_set(a)
        } else {
            err(format!(
                "ERR unknown subcommand '{}'. Try CONFIG HELP.",
                String::from_utf8_lossy(&a[1])
            )
            .as_bytes())
        }
    }
    pub(super) fn record_error_reply(&mut self, reply: &[u8]) {
        let Some(error) = reply.strip_prefix(b"-") else {
            return;
        };
        self.total_error_replies += 1;
        let category = error
            .split(|byte| byte.is_ascii_whitespace())
            .next()
            .filter(|category| !category.is_empty())
            .unwrap_or(b"ERR");
        *self.error_stats.entry(category.to_vec()).or_default() += 1;
    }
    // port of valkey-9.1.2 server.c:commandCommand
    fn command_info(&self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() > 1 && eq(&a[1], b"count") {
            integer(257)
        } else {
            array(&[])
        }
    }
    /// `serverLog(LL_VERBOSE, ...)`: printed when `loglevel` is `verbose` or `debug`.
    fn log_verbose(&self, message: &str) {
        let level = self.config.get(b"loglevel".as_slice());
        if level.is_some_and(|v| eq(v, b"verbose") || eq(v, b"debug")) {
            eprintln!("{}:M {}", std::process::id(), message);
        }
    }
    /// `serverLog(LL_NOTICE, ...)`: printed unless `loglevel` is `warning` or
    /// `nothing`. Test builds capture every notice for `kill_logs_notice`.
    /// The `M` after the pid is Valkey's role slot (`server.c:serverLog`), not
    /// a level letter (Opus L2).
    pub(crate) fn log_notice(&self, message: &str) {
        #[cfg(test)]
        NOTICE_LOG.with(|log| log.borrow_mut().push(message.to_string()));
        let level = self.config.get(b"loglevel".as_slice());
        if !level.is_some_and(|v| eq(v, b"warning") || eq(v, b"nothing")) {
            eprintln!("{}:M {}", std::process::id(), message);
        }
    }
    /// `serverLog(LL_WARNING, ...)`: printed unless `loglevel` is `nothing`.
    fn log_warning(&self, message: &str) {
        let level = self.config.get(b"loglevel".as_slice());
        if !level.is_some_and(|v| eq(v, b"nothing")) {
            eprintln!("{}:M {}", std::process::id(), message);
        }
    }
    // port of valkey-9.1.2 debug.c:debugCommand
    pub(super) fn debug(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        // port of valkey-9.1.2 debug.c:debugCommand (set-skip-checksum-validation): atoi
        if a.len() == 3 && eq(&a[1], b"set-skip-checksum-validation") {
            self.skip_checksum_validation = atoi(&a[2]) != 0;
            return simple(b"OK");
        }
        if a.len() == 3 && eq(&a[1], b"set-active-expire") {
            self.active_expire_enabled = i64v(&a[2]).is_some_and(|value| value != 0);
            return simple(b"OK");
        }
        if eq(&a[1], b"reload") {
            return self.debug_reload(&a[2..]);
        }
        // port of valkey-9.1.2 debug.c:debugCommand (quicklist-packed-threshold)
        if a.len() == 3 && eq(&a[1], b"quicklist-packed-threshold") {
            return match config::memtoull(&a[2]) {
                Some(size)
                    if usize::try_from(size).is_ok_and(keyspace::list::set_packed_threshold) =>
                {
                    simple(b"OK")
                }
                _ => err(b"ERR argument must be a memory value bigger than 1 and smaller than 4gb"),
            };
        }
        // port of valkey-9.1.2 debug.c:debugCommand (listpack, quicklist)
        if (a.len() == 3 && eq(&a[1], b"listpack"))
            || ((a.len() == 3 || a.len() == 4) && eq(&a[1], b"quicklist"))
        {
            let full = a.get(3).is_some_and(|f| string2ll(f).unwrap_or(0) != 0);
            let want_listpack = eq(&a[1], b"listpack");
            if !self.store.db(db).unwrap().contains(&a[2]) {
                return err(b"ERR no such key");
            }
            let Ok(Some(mut list)) = self.store.db(db).unwrap().list_write(&a[2]) else {
                return err(if want_listpack {
                    b"ERR Not a listpack encoded object.".as_slice()
                } else {
                    b"ERR Not a quicklist encoded object.".as_slice()
                });
            };
            let encoding = list.encoding();
            if (encoding == Encoding::Listpack) != want_listpack {
                return err(if want_listpack {
                    b"ERR Not a listpack encoded object.".as_slice()
                } else {
                    b"ERR Not a quicklist encoded object.".as_slice()
                });
            }
            print!("{}", list.repr(full));
            return simple(if want_listpack {
                b"Listpack structure printed on stdout"
            } else {
                b"Quicklist structure printed on stdout"
            });
        }
        // port of valkey-9.1.2 debug.c:debugCommand (object)
        if (a.len() == 3 || a.len() == 4) && eq(&a[1], b"object") {
            return self.debug_object(db, a);
        }
        if a.len() == 3 && eq(&a[1], b"sleep") {
            let seconds = std::str::from_utf8(&a[2])
                .ok()
                .and_then(|text| text.parse::<f64>().ok())
                .filter(|s| s.is_finite() && *s >= 0.0)
                .unwrap_or(0.0);
            // ADR §2.5(b): a sleeping executor must still pump open clones, in
            // ≤ 1 ms steps. Without the pump a BGSAVE whose only writer input is
            // a clone inbox stalls for the whole sleep.
            // I14 SAFETY: `debug` holds `&mut Server`, not a `Db` or a write
            // handle; `snapshot_pump_wait` takes `&mut self.store`, so no
            // keyspace write handle can be live.
            // L6: a huge DEBUG SLEEP must not panic. `Duration` itself
            // overflows above ~1.8e19 s, and `Instant::now() + Duration`
            // panics for 9.2e18 < s < 1.8e19; both become an immediate OK
            // (an unrepresentable sleep is not a meaningful command).
            let Ok(sleep) = Duration::try_from_secs_f64(seconds) else {
                return simple(b"OK");
            };
            let Some(deadline) = Instant::now().checked_add(sleep) else {
                return simple(b"OK");
            };
            loop {
                if keyspace::open_count() > 0 {
                    self.store.snapshot_pump_wait();
                }
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                std::thread::sleep((deadline - now).min(Duration::from_millis(1)));
            }
            return simple(b"OK");
        }
        if a.len() == 2 && eq(&a[1], b"digest") {
            return match self.dataset_digest() {
                Ok(digest) => simple(digest::hex(&digest).as_bytes()),
                Err(digest::NotString) => wrong(),
            };
        }
        if eq(&a[1], b"digest-value") {
            let mut out = format!("*{}\r\n", a.len() - 2).into_bytes();
            for key in &a[2..] {
                match self.digest_value(db, key) {
                    Ok(digest) => out.extend_from_slice(&simple(digest::hex(&digest).as_bytes())),
                    Err(digest::NotString) => return wrong(),
                }
            }
            return out;
        }
        err(b"ERR unknown subcommand or wrong number of arguments for DEBUG")
    }
    // port of valkey-9.1.2 debug.c:debugCommand (object)
    fn debug_object(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        let fast = a.len() == 4 && eq(&a[3], b"fast");
        let database = self.store.db(db).unwrap();
        let Some(encoding) = database.encoding(&a[2]) else {
            return err(b"ERR no such key");
        };
        let mut extra = String::new();
        let mut serialized = 0usize;
        if let Ok(Some(list)) = database.list_ref(&a[2]) {
            if let Some(info) = list.quicklist_info() {
                extra = format!(
                    " ql_nodes:{} ql_avg_node:{:.2} ql_listpack_max:{} ql_compressed:{}",
                    info.nodes,
                    info.count as f64 / info.nodes as f64,
                    info.fill,
                    i32::from(info.compressed)
                );
                if !fast {
                    extra.push_str(&format!(" ql_uncompressed_size:{}", info.uncompressed_size));
                }
            }
            if !fast && let Some(object) = database.object(&a[2]) {
                // rdbSavedObjectLen: the object as DUMP would save it (rdbcompression on).
                let mut body = Vec::new();
                object.rdb_dump(&mut body, true);
                serialized = body.len();
            }
        } else if !fast && let Some(value) = database.get(&a[2]) {
            let mut body = Vec::new();
            keyspace::snapshot_stream::rdb_raw_string_dump(&mut body, &value, true);
            serialized = body.len();
        }
        let lru = database.lru(&a[2]).unwrap_or(0);
        let mut text = format!("Value at:0x0 refcount:1 encoding:{}", encoding.name());
        if !fast {
            text.push_str(&format!(" serializedlength:{serialized}"));
        }
        text.push_str(&format!(
            " lru:{lru} lru_seconds_idle:{}{extra}",
            keyspace::lru_clock().wrapping_sub(lru) & 0x00ff_ffff
        ));
        simple(text.as_bytes())
    }
    // port of valkey-9.1.2 debug.c:debugCommand (reload)
    fn debug_reload(&mut self, options: &[Vec<u8>]) -> Vec<u8> {
        let (mut flush, mut save, mut allow_dup) = (true, true, false);
        for option in options {
            if eq(option, b"merge") {
                allow_dup = true;
            } else if eq(option, b"noflush") {
                flush = false;
            } else if eq(option, b"nosave") {
                save = false;
            } else {
                return err(
                    b"ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options.",
                );
            }
        }
        // The default behavior is to save the RDB file before loading it back.
        if save && self.save_rdb().is_err() {
            return err(b"ERR");
        }
        let path = self.rdb_path();
        let file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(_) => return err(b"ERR Error trying to load the RDB dump, check server logs."),
        };
        // Flushing kills a running BGSAVE, as `emptyData` does. The kill is
        // classified inside `load_rdb` before its flush loop (A2/Fable §3).
        let result = self.load_rdb(
            std::io::BufReader::with_capacity(1 << 20, file),
            rdb_load::LoadOptions {
                flush,
                allow_dup,
                kill_cause: "DEBUG RELOAD",
            },
        );
        match result {
            Ok(stats) => {
                self.rdb_last_load = stats;
                for i in 0..DB_COUNT as u32 {
                    self.scan_database_for_ready_keys(i);
                }
                simple(b"OK")
            }
            Err(error) => {
                let (rdb_load::LoadError::Incompatible(message)
                | rdb_load::LoadError::Failed(message)) = &error;
                eprintln!("DEBUG RELOAD: {message}");
                err(b"ERR Error trying to load the RDB dump, check server logs.")
            }
        }
    }
    // The list commands have their own handlers; unit tests reach them through
    // here (sets and hashes moved to their real types).
    #[cfg(test)]
    pub(super) fn opaque(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        match n {
            "lpush" | "rpush" if a.len() < 3 => return arity(n),
            "lpush" | "rpush" => return self.list_push(db, a, n == "lpush", false),
            "rpop" if a.len() >= 2 => return self.list_pop(db, a, false),
            "lrange" if a.len() == 4 => return self.list_range(db, a),
            _ => {}
        }
        panic!("opaque keeps only the list test shims; {n} has a real handler")
    }
}

fn client_socket_id(client: &Client) -> String {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        client
            .socket
            .as_ref()
            .map_or_else(|| "-1".to_string(), |socket| socket.as_raw_fd().to_string())
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        client.socket.as_ref().map_or_else(
            || "-1".to_string(),
            |socket| socket.as_raw_socket().to_string(),
        )
    }
}

/// Commands whose first argument is a key worth prefetching (the string, generic-key and
/// first-key collection commands the pipelined benchmarks use).
fn prefetches_first_key(name: &[u8]) -> bool {
    let mut lowered = [0u8; 12];
    let Some(slot) = lowered.get_mut(..name.len()) else {
        return false;
    };
    slot.copy_from_slice(name);
    slot.make_ascii_lowercase();
    matches!(
        &lowered[..name.len()],
        b"get"
            | b"set"
            | b"getset"
            | b"getdel"
            | b"getex"
            | b"setnx"
            | b"setex"
            | b"psetex"
            | b"append"
            | b"strlen"
            | b"incr"
            | b"decr"
            | b"incrby"
            | b"decrby"
            | b"exists"
            | b"del"
            | b"unlink"
            | b"type"
            | b"expire"
            | b"pexpire"
            | b"ttl"
            | b"pttl"
            | b"persist"
            | b"lpush"
            | b"rpush"
            | b"rpop"
            | b"lrange"
            | b"sadd"
            | b"hset"
    )
}

#[cfg(test)]
mod lazy_expiry_tests {
    use super::*;

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn server_with_expired_key() -> Server {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"expired", b"v", Some(server.now_ms - 1));
        server
    }

    fn transaction_client() -> Client {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (_accepted, _) = listener.accept().unwrap();
        Client {
            socket: Some(socket),
            decoder: Decoder::default(),
            db: 0,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id: 1,
            name: None,
            connected_at: 0,
            last_interaction: 0,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: "",
            replica: false,
            close_after_reply: false,
            transaction: None,
            transaction_dirty: false,
            multi_state: false,
            mstate_flags: 0,
            is_local: true,
            blocking: Default::default(),
        }
    }

    // The argv copies of a propagated command are only built when the AOF, a replica or the
    // test capture would read them; the data change and the reply are the same either way.
    #[test]
    fn writes_skip_propagation_work_without_a_consumer() {
        let mut quiet = Server::new();
        quiet.capture_propagation = false;
        let mut capturing = Server::new();
        let mut client = transaction_client();
        for server in [&mut quiet, &mut capturing] {
            for command in [
                args(&[b"SET", b"k", b"v"]),
                args(&[b"SET", b"k", b"w", b"EX", b"100"]),
                args(&[b"GETSET", b"k", b"x"]),
                args(&[b"DEL", b"k"]),
            ] {
                let reply = server.process_command(&mut client, Command(command));
                assert!(reply == simple(b"OK") || reply == bulk(b"w") || reply == integer(1));
            }
        }
        assert!(quiet.propagated.is_empty());
        assert!(quiet.pending_propagation.is_empty());
        assert_eq!(capturing.propagated.len(), 5);
        assert_eq!(quiet.store.db(0).unwrap().get(b"k"), None);
        quiet.replica_count = 1;
        quiet.process_command(&mut client, Command(args(&[b"SET", b"k", b"v"])));
        assert!(quiet.has_propagation_consumer());
    }

    #[test]
    fn multi_queues_a_write_until_exec_and_preserves_the_stream_wrapper() {
        let mut server = Server::new();
        let mut client = transaction_client();
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"MULTI"]))),
            simple(b"OK")
        );
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"SET", b"k", b"v"]))),
            simple(b"QUEUED")
        );
        assert_eq!(server.store.db(0).unwrap().get(b"k"), None);
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"EXEC"]))),
            b"*1\r\n+OK\r\n"
        );
        assert_eq!(server.store.db(0).unwrap().get(b"k"), Some(b"v".to_vec()));
        assert_eq!(
            server.propagated,
            vec![
                args(&[b"MULTI"]),
                args(&[b"SELECT", b"0"]),
                args(&[b"SET", b"k", b"v"]),
                args(&[b"EXEC"]),
            ]
        );
    }

    /// 4c-B RED `config_resetstat_clears_snapshot_metrics` (FQ-12, FQ-8).
    /// RESETSTAT clears the four server-side per-run event-loop fields, the
    /// engine counters (a capture, a pump step and the latch) and the five
    /// latch fields, as seen in INFO.
    #[allow(clippy::disallowed_methods)] // FUNNEL TEST: direct start-of-save attach + test delay.
    #[test]
    fn config_resetstat_clears_snapshot_metrics() {
        /// A clone-capable sink that drains at once (no writer backpressure).
        struct DrainSink;
        impl keyspace::SnapshotSink for DrainSink {
            fn record(&mut self, _record: keyspace::Record) {}
            fn supports_clones(&self) -> bool {
                true
            }
            fn record_clones(
                &mut self,
                _batch: Vec<keyspace::CloneRecord>,
            ) -> Result<(), Vec<keyspace::CloneRecord>> {
                Ok(())
            }
        }
        let mut server = Server::new();
        server.snapshot_iter_pump_capture_max_us = 111;
        server.snapshot_iter_hist = [7; SNAPSHOT_ITER_HIST_BUCKETS];
        server.snapshot_eventloop_iter_max_us = 222;
        server.snapshot_eventloop_iters_over_10ms = 3;
        // Make the engine counters non-zero: a capture (touch), a pump step and
        // a latch (a forced slow step).
        let run = keyspace::new_run();
        {
            let db = server.store.db(0).expect("db0");
            let mut h = db.hash_create(b"h");
            h.set(b"big", &vec![b'v'; 100 * 1024], -1, false);
            h.set(b"small", b"x", -1, false);
            drop(h);
            db.start_snapshot_run(Box::new(DrainSink), keyspace::DEFAULT_CLONE_MAX_BYTES, &run);
        }
        {
            let db = server.store.db(0).expect("db0");
            let mut h = db.hash_write(b"h").expect("hash").expect("exists");
            // A write while the clone is attached captures the slot (L1).
            h.set(b"small", b"y", -1, false);
        }
        encodings::hashtable::view::set_copy_step_sleep_us(2_000);
        server.store.snapshot_pump(std::time::Instant::now());
        encodings::hashtable::view::set_copy_step_sleep_us(0);
        let before = keyspace::snapshot_metrics();
        assert!(
            before.l1_capture_max_bytes > 0,
            "the touch recorded a capture"
        );
        assert!(before.pump_call_max_us > 0, "the pump was recorded");
        // The latch is written only on Linux 64-bit non-Miri (F2/4c fix3):
        // Windows cannot claim `thread_preempt`, so the production fields stay
        // zero even after a forced slow step. Assert the documented per-target
        // behaviour instead of the Linux one.
        #[cfg(all(target_os = "linux", not(miri), target_pointer_width = "64"))]
        assert!(
            before.copy_step_max_pump_wall_us > 0,
            "the latch recorded the forced step"
        );
        #[cfg(not(all(target_os = "linux", not(miri), target_pointer_width = "64")))]
        {
            assert_eq!(
                before.copy_step_max_pump_wall_us, 0,
                "off the latch cfg the wall field stays 0 (Windows cannot claim thread_preempt)"
            );
            assert_eq!(before.copy_step_max_pump_cpu_us, 0, "latch cpu stays 0");
            assert_eq!(before.copy_step_max_pump_nvcsw, 0, "latch nvcsw stays 0");
            assert_eq!(before.copy_step_max_pump_nivcsw, 0, "latch nivcsw stays 0");
            assert_eq!(
                before.copy_step_max_unpreempted_us, 0,
                "latch unpreempted stays 0"
            );
        }
        let reply = server.config(&args(&[b"CONFIG", b"RESETSTAT"]));
        assert_eq!(reply, b"+OK\r\n".to_vec());
        assert_eq!(server.snapshot_iter_pump_capture_max_us, 0);
        assert_eq!(server.snapshot_iter_hist, [0; SNAPSHOT_ITER_HIST_BUCKETS]);
        assert_eq!(server.snapshot_eventloop_iter_max_us, 0);
        assert_eq!(server.snapshot_eventloop_iters_over_10ms, 0);
        let m = keyspace::snapshot_metrics();
        assert_eq!(m.l1_capture_max_bytes, 0, "capture bytes reset");
        assert_eq!(m.l1_capture_max_entries, 0, "capture entries reset");
        assert_eq!(m.copy_step_max_us, 0, "copy-step max reset");
        assert_eq!(m.pump_call_max_us, 0, "pump call max reset");
        assert_eq!(m.copy_step_max_pump_wall_us, 0, "latch wall reset");
        assert_eq!(m.copy_step_max_pump_cpu_us, 0, "latch cpu reset");
        assert_eq!(m.copy_step_max_pump_nvcsw, 0, "latch nvcsw reset");
        assert_eq!(m.copy_step_max_pump_nivcsw, 0, "latch nivcsw reset");
        assert_eq!(m.copy_step_max_unpreempted_us, 0, "latch unpreempted reset");
        // INFO reports the same zeros (the rig reads INFO, not the atomics).
        let info = String::from_utf8_lossy(&server.info(false, &args(&[b"INFO"]))).into_owned();
        for field in [
            "snapshot_l1_capture_max_bytes:0\r\n",
            "snapshot_l1_capture_max_entries:0\r\n",
            "snapshot_copy_step_max_us:0\r\n",
            "snapshot_pump_call_max_us:0\r\n",
            "snapshot_copy_step_max_pump_wall_us:0\r\n",
            "snapshot_copy_step_max_pump_cpu_us:0\r\n",
            "snapshot_copy_step_max_pump_nvcsw:0\r\n",
            "snapshot_copy_step_max_pump_nivcsw:0\r\n",
            "snapshot_copy_step_max_unpreempted_us:0\r\n",
        ] {
            assert!(info.contains(field), "INFO persistence must carry {field}");
        }
        keyspace::abort_all();
    }

    /// 4c fix round 1 item 14 (B11): INFO `mem_allocator` reports the exact
    /// allocator string (`jemalloc-<major>.<minor>.<bugfix>`,
    /// `mimalloc-<v/100>.<(v/10)%10>.<v%10>`, or `libc`).
    #[test]
    fn info_mem_allocator_reports_the_global_allocator() {
        let mut server = Server::new();
        let info =
            String::from_utf8_lossy(&server.info(false, &args(&[b"INFO", b"memory"]))).into_owned();
        let line = info
            .lines()
            .find(|line| line.starts_with("mem_allocator:"))
            .expect("INFO memory carries mem_allocator");
        let name = line.strip_prefix("mem_allocator:").unwrap().trim();
        assert_eq!(
            name,
            alloc_acct::allocator_name(),
            "INFO matches the allocator"
        );
        #[cfg(feature = "jemalloc")]
        {
            assert!(name.starts_with("jemalloc-"), "got {name}");
            let ver = name.strip_prefix("jemalloc-").unwrap();
            let parts: Vec<&str> = ver.split('.').collect();
            assert_eq!(parts.len(), 3, "jemalloc major.minor.bugfix (got {name})");
            assert!(parts.iter().all(|p| p.parse::<u64>().is_ok()), "got {name}");
        }
        #[cfg(all(not(feature = "jemalloc"), feature = "mimalloc"))]
        {
            assert!(name.starts_with("mimalloc-"), "got {name}");
            let ver = name.strip_prefix("mimalloc-").unwrap();
            let parts: Vec<&str> = ver.split('.').collect();
            assert_eq!(parts.len(), 3, "mimalloc major.minor.bugfix (got {name})");
            assert!(parts.iter().all(|p| p.parse::<u64>().is_ok()), "got {name}");
        }
        #[cfg(not(any(feature = "jemalloc", feature = "mimalloc")))]
        assert_eq!(name, "libc", "got {name}");
    }

    #[test]
    fn default_info_reports_error_reply_counts_by_category() {
        let mut server = Server::new();
        server.record_error_reply(&err(b"ERR invalid argument"));
        server.record_error_reply(&wrong());

        let info = server.info(false, &args(&[b"INFO"]));
        let text = String::from_utf8_lossy(&info);
        assert!(text.contains("# Errorstats\r\nerrorstat_ERR:count=1\r\n"));
        assert!(text.contains("errorstat_WRONGTYPE:count=1\r\n"));

        server.config(&args(&[b"CONFIG", b"RESETSTAT"]));
        let info = String::from_utf8_lossy(&server.info(false, &args(&[b"INFO"]))).into_owned();
        assert!(info.contains("# Errorstats\r\n\r\n# Cluster"));
    }

    #[test]
    fn config_set_validates_types_atomically_and_get_dedupes_case_insensitively() {
        let mut server = Server::new();
        let set = |server: &mut Server, parts: &[&[u8]]| {
            let mut all = vec![b"CONFIG".to_vec(), b"SET".to_vec()];
            all.extend(parts.iter().map(|p| p.to_vec()));
            server.config(&all)
        };
        assert_eq!(
            set(&mut server, &[b"hz", b"abc"]),
            err(b"ERR CONFIG SET failed (possibly related to argument 'hz') - argument couldn't be parsed into an integer")
        );
        assert_eq!(
            set(&mut server, &[b"hz", b"-1"]),
            err(b"ERR CONFIG SET failed (possibly related to argument 'hz') - argument must be between 0 and 2147483647 inclusive")
        );
        assert_eq!(
            set(&mut server, &[b"hz", b"10", b"HZ", b"20"]),
            err(b"ERR CONFIG SET failed (possibly related to argument 'HZ') - duplicate parameter")
        );
        // A refused value restores the earlier ones of the same command.
        assert!(
            set(
                &mut server,
                &[b"hz", b"20", b"lazyfree-lazy-expire", b"maybe"]
            )
            .starts_with(b"-ERR")
        );
        assert_eq!(
            server.config.get(b"hz".as_slice()).map(Vec::as_slice),
            Some(b"10".as_slice())
        );
        assert_eq!(set(&mut server, &[b"hz", b"0"]), simple(b"OK"));
        assert_eq!(
            server.config.get(b"hz".as_slice()).map(Vec::as_slice),
            Some(b"1".as_slice())
        );
        assert_eq!(
            set(&mut server, &[b"notify-keyspace-events", b"KEA"]),
            simple(b"OK")
        );
        assert_eq!(
            server
                .config
                .get(b"notify-keyspace-events".as_slice())
                .map(Vec::as_slice),
            Some(b"AKE".as_slice())
        );
        assert!(
            set(&mut server, &[b"notify-keyspace-events", b"Z"])
                .starts_with(b"-ERR CONFIG SET failed")
        );
        let reply = server.config(&args(&[
            b"CONFIG",
            b"GET",
            b"HZ",
            b"hz",
            b"slave-lazy-flush",
        ]));
        assert_eq!(
            reply,
            [
                b"*4\r\n".as_slice(),
                &bulk(b"HZ"),
                &bulk(b"1"),
                &bulk(b"slave-lazy-flush"),
                &bulk(b"yes")
            ]
            .concat()
        );
    }

    #[test]
    fn debug_is_routed_but_unknown_commands_are_not() {
        let mut server = Server::new();
        assert_eq!(
            server
                .lookup_command(&args(&[b"DEBUG", b"SET-ACTIVE-EXPIRE", b"0"]), &mut "")
                .map(|info| info.full),
            Ok("debug")
        );
        assert!(
            server
                .lookup_command(&args(&[b"ZADD", b"k"]), &mut "")
                .is_err()
        );
    }

    #[test]
    fn rejected_commands_are_not_counted_as_calls() {
        let mut server = Server::new();
        assert_eq!(
            server.lookup_command(&args(&[b"GET"]), &mut ""),
            Err(arity("get"))
        );
        assert_eq!(
            server.lookup_command(&args(&[b"CONFIG", b"SET", b"hz"]), &mut ""),
            Err(arity("config|set"))
        );
        assert!(
            server
                .lookup_command(&args(&[b"CONFIG", b"BOGUS"]), &mut "")
                .is_err()
        );
        assert_eq!(
            server
                .lookup_command(&args(&[b"Config", b"Get", b"hz"]), &mut "")
                .map(|info| info.full),
            Ok("config|get")
        );
        let info = String::from_utf8_lossy(&server.info(false, &args(&[b"INFO", b"commandstats"])))
            .into_owned();
        assert!(info.contains(
            "cmdstat_get:calls=0,usec=0,usec_per_call=0.00,rejected_calls=1,failed_calls=0"
        ));
        assert!(info.contains(
            "cmdstat_config|set:calls=0,usec=0,usec_per_call=0.00,rejected_calls=1,failed_calls=0"
        ));
        assert!(!info.contains("bogus"));
        assert_eq!(server.total_commands, 0);
    }

    #[test]
    fn write_lookups_do_not_count_keyspace_hits_or_misses() {
        let mut server = Server::new();
        server.incr(0, &args(&[b"INCR", b"counter"]), "incr");
        server.append(0, &args(&[b"APPEND", b"counter", b"1"]));
        assert_eq!((server.hits, server.misses), (0, 0));
        server.get(0, &args(&[b"GET", b"counter"]));
        server.get(0, &args(&[b"GET", b"absent"]));
        assert_eq!((server.hits, server.misses), (1, 1));
    }

    #[test]
    fn info_selects_sections_case_insensitively_and_unknown_is_empty() {
        let mut server = Server::new();
        let text = |server: &mut Server, parts: &[&[u8]]| {
            let mut all = vec![b"INFO".to_vec()];
            all.extend(parts.iter().map(|p| p.to_vec()));
            let reply = String::from_utf8_lossy(&server.info(false, &all)).into_owned();
            reply.split_once("\r\n").unwrap().1.to_string()
        };
        let server_clients = text(&mut server, &[b"SERVER", b"Clients"]);
        assert!(server_clients.starts_with("# Server\r\n"));
        assert!(server_clients.contains("\r\n\r\n# Clients\r\n"));
        assert!(!server_clients.contains("# Memory"));
        assert_eq!(server.info(false, &args(&[b"INFO", b"foo"])), bulk(b""));
        assert!(text(&mut server, &[b"everything"]).contains("# Scripting Engines"));
    }

    #[test]
    fn async_flush_counts_lazyfreed_objects() {
        let _serial = keyspace::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut server = Server::new();
        let freed0 = keyspace::lazyfree::freed();
        server.store.db(0).unwrap().set(b"a", b"1", None);
        server.store.db(1).unwrap().set(b"b", b"1", None);
        server.flush(0, "flushall", &args(&[b"FLUSHALL"]));
        // Async: freed only after the bio thread runs (polled: the worker bumps
        // `freed` after it settles `pending`).
        assert!(keyspace::lazyfree::drain(std::time::Duration::from_secs(
            60
        )));
        assert!(keyspace::lazyfree::wait_for_freed(
            freed0,
            2,
            std::time::Duration::from_secs(60)
        ));
        server.store.db(0).unwrap().set(b"a", b"1", None);
        server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"]));
        assert_eq!(keyspace::lazyfree::freed() - freed0, 2);
    }

    #[test]
    fn info_stats_reports_exact_total_error_replies() {
        let mut server = Server::new();
        server.record_error_reply(&err(b"ERR invalid argument"));
        server.record_error_reply(&wrong());
        server.total_connections_received = 16;

        let stats = server.info(false, &args(&[b"INFO", b"stats"]));
        let stats = String::from_utf8_lossy(&stats);
        assert!(stats.contains("total_error_replies:2\r\n"));
        assert!(stats.contains("total_connections_received:16\r\n"));
        server.config(&args(&[b"CONFIG", b"RESETSTAT"]));
        let stats =
            String::from_utf8_lossy(&server.info(false, &args(&[b"INFO", b"stats"]))).into_owned();
        assert!(stats.contains("total_connections_received:0\r\n"));
    }

    #[test]
    fn set_conditions_treat_typed_keys_as_existing_keys() {
        let mut server = Server::new();
        server.opaque(0, &args(&[b"LPUSH", b"items", b"old"]), "lpush");

        assert_eq!(
            server.set(0, &args(&[b"SET", b"items", b"new", b"NX"])),
            null()
        );
        assert_eq!(server.typ(0, &args(&[b"TYPE", b"items"])), simple(b"list"));
        assert_eq!(
            server.set(0, &args(&[b"SET", b"items", b"new", b"XX"])),
            simple(b"OK")
        );
        assert_eq!(
            server.typ(0, &args(&[b"TYPE", b"items"])),
            simple(b"string")
        );
    }

    #[test]
    fn msetex_conditions_treat_typed_keys_as_existing_keys() {
        let mut server = Server::new();
        server.opaque(0, &args(&[b"LPUSH", b"items", b"old"]), "lpush");

        assert_eq!(
            server.msetex(0, &args(&[b"MSETEX", b"1", b"items", b"new", b"NX"])),
            integer(0)
        );
        assert_eq!(server.typ(0, &args(&[b"TYPE", b"items"])), simple(b"list"));
    }

    #[test]
    fn getset_rejects_collection_without_losing_its_type_metadata() {
        let mut server = Server::new();
        server.opaque(0, &args(&[b"LPUSH", b"items", b"old"]), "lpush");
        assert_eq!(
            server.getset(0, &args(&[b"GETSET", b"items", b"new"])),
            wrong()
        );
        assert_eq!(server.typ(0, &args(&[b"TYPE", b"items"])), simple(b"list"));
    }

    macro_rules! check_expired {
        ($server:ident, $call:expr) => {{
            let mut $server = server_with_expired_key();
            let _ = $call;
            assert!(
                $server.store.db(0).unwrap().get(b"expired").is_none(),
                "{} must lazily expire the key",
                stringify!($call)
            );
        }};
    }

    #[test]
    fn every_key_read_path_lazily_expires_the_target() {
        check_expired!(server, server.get(0, &args(&[b"GET", b"expired"])));
        check_expired!(server, server.mget(0, &args(&[b"MGET", b"expired"])));
        check_expired!(server, server.strlen(0, &args(&[b"STRLEN", b"expired"])));
        check_expired!(
            server,
            server.getrange(0, &args(&[b"GETRANGE", b"expired", b"0", b"-1"]))
        );
        check_expired!(
            server,
            server.setrange(0, &args(&[b"SETRANGE", b"expired", b"0", b""]))
        );
        check_expired!(
            server,
            server.getbit(0, &args(&[b"GETBIT", b"expired", b"0"]))
        );
        check_expired!(
            server,
            server.lcs(0, &args(&[b"LCS", b"expired", b"missing"]))
        );
        check_expired!(server, server.getdel(0, &args(&[b"GETDEL", b"expired"])));
        check_expired!(server, server.getex(0, &args(&[b"GETEX", b"expired"])));
        check_expired!(server, server.exists(0, &args(&[b"EXISTS", b"expired"])));
        check_expired!(server, server.typ(0, &args(&[b"TYPE", b"expired"])));
        check_expired!(server, server.dbsize(0, &args(&[b"DBSIZE"])));
        check_expired!(
            server,
            server.rename(0, &args(&[b"RENAME", b"expired", b"dst"]), false)
        );
        check_expired!(
            server,
            server.copy(0, &args(&[b"COPY", b"expired", b"dst"]))
        );
        check_expired!(
            server,
            server.expiretime(0, &args(&[b"EXPIRETIME", b"expired"]), false)
        );
        check_expired!(server, server.ttl(0, &args(&[b"TTL", b"expired"]), false));
        check_expired!(server, server.persist(0, &args(&[b"PERSIST", b"expired"])));
        check_expired!(server, server.randomkey(0, &args(&[b"RANDOMKEY"])));
        check_expired!(server, server.scan(0, &args(&[b"SCAN", b"0"])));
        check_expired!(
            server,
            server.object(0, &args(&[b"OBJECT", b"ENCODING", b"expired"]))
        );
        check_expired!(
            server,
            server.object(0, &args(&[b"OBJECT", b"IDLETIME", b"expired"]))
        );
        check_expired!(server, server.dump(0, &args(&[b"DUMP", b"expired"])));
    }

    #[test]
    fn rename_expired_typed_key_returns_missing_key_without_panicking() {
        let mut server = server_with_expired_key();
        server.fixture_types.insert((0, b"expired".to_vec()), "set");
        server.store.db(0).unwrap().delete(b"expired");

        assert_eq!(
            server.rename(0, &args(&[b"RENAMENX", b"expired", b"dst"]), true),
            err(b"ERR no such key")
        );
    }

    #[test]
    fn copy_expired_typed_key_returns_zero_without_panicking() {
        let mut server = server_with_expired_key();
        server
            .fixture_types
            .insert((0, b"expired".to_vec()), "hash");
        server.store.db(0).unwrap().delete(b"expired");

        assert_eq!(
            server.copy(0, &args(&[b"COPY", b"expired", b"dst", b"DB", b"5"])),
            integer(0)
        );
    }

    #[test]
    fn db_commands_preserve_fixture_types_and_expiration() {
        let mut moved = Server::new();
        moved.now_ms = 10_000;
        moved.store.db(0).unwrap().set(b"list", b"v", Some(20_000));
        moved.fixture_types.insert((0, b"list".to_vec()), "list");
        assert_eq!(
            moved.move_db(0, &args(&[b"MOVE", b"list", b"1"])),
            integer(1)
        );
        assert_eq!(moved.typ(1, &args(&[b"TYPE", b"list"])), simple(b"list"));
        assert_eq!(moved.store.db(1).unwrap().expire(b"list"), Some(20_000));

        let mut swapped = Server::new();
        swapped.store.db(0).unwrap().set(b"hash", b"v", None);
        swapped.fixture_types.insert((0, b"hash".to_vec()), "hash");
        assert_eq!(
            swapped.swapdb(&args(&[b"SWAPDB", b"0", b"1"])),
            simple(b"OK")
        );
        assert_eq!(swapped.typ(1, &args(&[b"TYPE", b"hash"])), simple(b"hash"));
    }

    #[test]
    fn flush_rejects_unknown_option_and_list_push_count_pop_returns_array() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"k", b"v", None);
        assert_eq!(
            server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"BOGUS"])),
            syntax()
        );
        server.opaque(0, &args(&[b"RPUSH", b"l", b"a", b"b"]), "rpush");
        assert_eq!(
            server.opaque(0, &args(&[b"RPOP", b"l", b"10"]), "rpop"),
            array(&[b"b".to_vec(), b"a".to_vec()])
        );
        assert_eq!(
            server.opaque(0, &args(&[b"RPOP", b"missing", b"10"]), "rpop"),
            null_array()
        );
    }

    #[test]
    fn sadd_arity_precedes_wrong_type_and_alias_arity_uses_its_name() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"k", b"v", None);
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"k"]), "sadd"),
            arity("sadd")
        );
        assert_eq!(server.del(0, &args(&[b"UNLINK"])), arity("unlink"));
        assert_eq!(
            server.getrange(0, &args(&[b"SUBSTR", b"k", b"0"])),
            arity("substr")
        );
        assert_eq!(
            server.object(0, &args(&[b"OBJECT", b"ENCODING"])),
            arity("object|encoding")
        );
    }

    #[test]
    fn type_lazily_expires_typed_keys_before_reporting_their_type() {
        let mut server = Server::new();
        server.now_ms = 100;
        server.store.db(0).unwrap().set(b"expired", b"v", Some(99));
        server
            .fixture_types
            .insert((0, b"expired".to_vec()), "list");
        assert_eq!(
            server.typ(0, &args(&[b"TYPE", b"expired"])),
            simple(b"none")
        );
    }

    #[test]
    fn propagation_forms_match_valkey_and_failed_commands_do_not_propagate() {
        let mut set = Server::new();
        set.store.db(0).unwrap().set(b"k", b"old", None);
        assert_eq!(
            set.set(0, &args(&[b"SET", b"k", b"new", b"IFEQ", b"old"])),
            simple(b"OK")
        );
        assert_eq!(
            set.propagated.last().unwrap(),
            &args(&[b"SET", b"k", b"new", b"IFEQ", b"old"])
        );

        let mut conditional_set = Server::new();
        assert_eq!(
            conditional_set.set(0, &args(&[b"SET", b"missing", b"new", b"XX"])),
            null()
        );
        assert!(conditional_set.propagated.is_empty());

        let mut msetex = Server::new();
        msetex.now_ms = 100;
        assert_eq!(
            msetex.msetex(0, &args(&[b"MSETEX", b"1", b"k", b"v", b"PXAT", b"200"])),
            integer(1)
        );
        assert_eq!(
            msetex.propagated.last().unwrap(),
            &args(&[b"MSETEX", b"1", b"k", b"v", b"PXAT", b"200"])
        );

        let mut flush = Server::new();
        assert_eq!(
            flush.flush(0, "flushdb", &args(&[b"FLUSHDB"])),
            simple(b"OK")
        );
        assert_eq!(flush.propagated.last().unwrap(), &args(&[b"FLUSHDB"]));
        assert_eq!(
            flush.flush(0, "flushdb", &args(&[b"FLUSHDB", b"SYNC"])),
            simple(b"OK")
        );
        assert_eq!(
            flush.propagated.last().unwrap(),
            &args(&[b"FLUSHDB", b"SYNC"])
        );
        assert_eq!(
            flush.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"])),
            simple(b"OK")
        );
        assert_eq!(
            flush.propagated.last().unwrap(),
            &args(&[b"FLUSHDB", b"ASYNC"])
        );

        let mut failed = Server::new();
        assert_eq!(
            failed.set_add(0, &args(&[b"SADD", b"k"]), "sadd"),
            arity("sadd")
        );
        assert!(failed.propagated.is_empty());
    }

    #[test]
    fn debug_active_expire_switch_controls_the_expiry_cycle() {
        let mut server = server_with_expired_key();
        assert_eq!(
            server.debug(0, &args(&[b"DEBUG", b"SET-ACTIVE-EXPIRE", b"0"])),
            simple(b"OK")
        );
        server.expire_cycle(true);
        assert!(server.store.db(0).unwrap().get(b"expired").is_some());
        assert_eq!(
            server.debug(0, &args(&[b"DEBUG", b"SET-ACTIVE-EXPIRE", b"1"])),
            simple(b"OK")
        );
        server.expire_cycle(true);
        assert!(server.store.db(0).unwrap().get(b"expired").is_none());
    }

    // RED (cadence): C's `iteration` counts sampling batches of up to
    // ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP keys, not hash buckets, and
    // `update_avg_ttl_times` increments once per such batch (expire.c:122,
    // 307-308, 322, 354, 366-394). A single KEYS visit samples one ~20-key
    // batch here, so the fold uses avg_ttl_factor[0] = 0.98. Counting buckets
    // instead (the pre-fix behaviour) folds with a much smaller factor.
    #[test]
    fn avg_ttl_fold_uses_one_batch_per_keys_visit() {
        let mut server = Server::new();
        server.now_ms = 1_000_000;
        let ttl = 10_000;
        for i in 0..200u32 {
            let key = format!("batch:{i}");
            server
                .store
                .db(0)
                .unwrap()
                .set(key.as_bytes(), b"v", Some(server.now_ms + ttl));
        }
        // A previous estimate below the sample makes the blend "rising"; the
        // C form and the old product-then-add form differ by one even with the
        // same factor, so this is a decisive RED on its own.
        server.store.db(0).unwrap().observe_avg_ttl(6_001, 1);

        server.expire_cycle(true);

        let expected = (ttl as f64 + (6_001 - ttl) as f64 * 0.98) as i64;
        assert_eq!(
            server.store.db(0).unwrap().avg_ttl(),
            expected,
            "one 20-key batch folds with avg_ttl_factor[0]"
        );
    }

    // Opus §6.1: C's `ttl_sum` and the `avg_ttl` blend are `long long`
    // arithmetic, so deadlines near `i64::MAX` in one sampling batch wrap
    // instead of trapping. In a debug build the old `+=`/`-` panicked here;
    // release already wrapped like C. Only the absence of a panic (and that
    // no key was expired) is asserted; the wrapped estimate is not meaningful.
    #[test]
    fn near_i64_max_pxat_batch_wraps_without_panicking() {
        let mut server = Server::new();
        server.now_ms = 1_000_000;
        let pxat = format!("{}", i64::MAX - 1);
        for i in 0..4u32 {
            let key = format!("huge:{i}");
            assert_eq!(
                server.set(
                    0,
                    &args(&[b"SET", key.as_bytes(), b"v", b"PXAT", pxat.as_bytes()])
                ),
                simple(b"OK")
            );
        }
        // A non-zero estimate makes the fold take the blend branch, so
        // `old - sample` wraps too, not just `ttl_sum`.
        server.store.db(0).unwrap().observe_avg_ttl(i64::MIN, 1);
        server.expire_cycle(true);
        assert_eq!(server.store.db(0).unwrap().expire_count(), 4);
    }

    #[test]
    fn info_default_contains_all_valkey_default_sections() {
        let mut server = Server::new();
        let reply = server.info(false, &args(&[b"INFO"]));
        let text = String::from_utf8_lossy(&reply);
        for section in [
            "# Server\r\n",
            "# Clients\r\n",
            "# Memory\r\n",
            "# Persistence\r\n",
            "# Stats\r\n",
            "# Replication\r\n",
            "# CPU\r\n",
            "# Modules\r\n",
            "# Errorstats\r\n",
            "# Cluster\r\n",
            "# Keyspace\r\n",
        ] {
            assert!(text.contains(section), "missing INFO section {section:?}");
        }
    }

    #[test]
    fn config_get_exposes_supported_lazyfree_and_readonly_appendonly() {
        let mut server = Server::new();
        assert_eq!(
            server.lookup_command(&args(&[b"CONFIG", b"GET"]), &mut ""),
            Err(arity("config|get"))
        );
        assert_eq!(
            server.config(&args(&[
                b"CONFIG",
                b"SET",
                b"lazyfree-lazy-expire",
                b"no",
                b"EXTRA"
            ])),
            syntax()
        );
        assert!(
            server
                .config(&args(&[b"CONFIG", b"GET", b"appendonly"]))
                .windows(b"appendonly".len())
                .any(|window| window == b"appendonly")
        );
        assert!(
            server
                .config(&args(&[b"CONFIG", b"SET", b"appendonly", b"yes"]))
                .starts_with(b"-ERR")
        );
        assert_eq!(
            server.config(&args(&[b"CONFIG", b"SET", b"lazyfree-lazy-expire", b"no"])),
            simple(b"OK")
        );
        assert_eq!(
            server.lookup_command(&args(&[b"CONFIG", b"SET"]), &mut ""),
            Err(arity("config|set"))
        );
        let lazyfree =
            String::from_utf8_lossy(&server.config(&args(&[b"CONFIG", b"GET", b"lazyfree-*"])))
                .into_owned();
        assert!(lazyfree.contains("lazyfree-lazy-user-del"));
    }

    #[test]
    fn client_list_reports_socket_fields_and_function_errors_match_valkey() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (_accepted, _) = listener.accept().unwrap();
        let mut client = Client {
            socket: Some(socket),
            decoder: Decoder::default(),
            db: 5,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id: 44,
            name: None,
            connected_at: 0,
            last_interaction: 0,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: "ping",
            replica: false,
            close_after_reply: false,
            transaction: None,
            transaction_dirty: false,
            multi_state: false,
            mstate_flags: 0,
            is_local: true,
            blocking: Default::default(),
        };
        let mut server = Server::new();
        let other_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let other_socket = TcpStream::connect(other_listener.local_addr().unwrap()).unwrap();
        let (_other_accepted, _) = other_listener.accept().unwrap();
        let other = Client {
            socket: Some(other_socket),
            decoder: Decoder::default(),
            db: 0,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id: 60,
            name: None,
            connected_at: 0,
            last_interaction: 0,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: "get",
            replica: false,
            close_after_reply: false,
            transaction: None,
            transaction_dirty: false,
            multi_state: false,
            mstate_flags: 0,
            is_local: true,
            blocking: Default::default(),
        };
        server.clients.insert(60, other);
        assert_eq!(
            server.client(&mut client, &args(&[b"CLIENT", b"SETNAME", b"worker"])),
            simple(b"OK")
        );
        assert_eq!(
            server.client(
                &mut client,
                &args(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"client-lib"])
            ),
            simple(b"OK")
        );
        assert_eq!(
            server.client(
                &mut client,
                &args(&[b"CLIENT", b"SETINFO", b"LIB-VER", b"1.2"])
            ),
            simple(b"OK")
        );
        let list = server.client(&mut client, &args(&[b"CLIENT", b"LIST"]));
        assert!(list.windows(b"cmd=ping".len()).any(|w| w == b"cmd=ping"));
        assert!(
            list.windows(b"lib-name=client-lib lib-ver=1.2".len())
                .any(|w| { w == b"lib-name=client-lib lib-ver=1.2" })
        );
        let first = list
            .windows(b"id=44 ".len())
            .position(|w| w == b"id=44 ")
            .unwrap();
        let second = list
            .windows(b"id=60 ".len())
            .position(|w| w == b"id=60 ")
            .unwrap();
        assert!(first < second);
        let filtered = server.client(&mut client, &args(&[b"CLIENT", b"LIST", b"ID", b"44"]));
        assert!(filtered.windows(b"id=44 ".len()).any(|w| w == b"id=44 "));
        assert!(!filtered.windows(b"id=60 ".len()).any(|w| w == b"id=60 "));
        for field in [
            b"addr=127.0.0.1:".as_slice(),
            b"laddr=127.0.0.1:",
            b"fd=",
            b"age=0 idle=0 flags=N capa= db=5",
            b"resp=2 lib-name= lib-ver=",
        ] {
            assert!(list.windows(field.len()).any(|window| window == field));
        }
        assert_eq!(
            server.client(&mut client, &args(&[b"CLIENT", b"SETNAME"])),
            arity("client|setname")
        );
        assert_eq!(
            server.client(&mut client, &args(&[b"CLIENT", b"LIST", b"TYPE", b"bogus"])),
            err(b"ERR Unknown client type 'bogus'")
        );
        assert_eq!(
            server.client(
                &mut client,
                &args(&[b"CLIENT", b"LIST", b"ADDR", b"127.0.0.1:1"])
            ),
            bulk(b"")
        );
        assert_eq!(
            server.client(
                &mut client,
                &args(&[b"CLIENT", b"LIST", b"USER", b"nobody"])
            ),
            err(b"ERR No such user 'nobody'")
        );
        assert_eq!(
            server.client(&mut client, &args(&[b"CLIENT", b"LIST", b"MAXAGE", b"1"])),
            bulk(b"")
        );
        assert_eq!(
            server.client(
                &mut client,
                &args(&[b"CLIENT", b"LIST", b"NOT-TYPE", b"normal"])
            ),
            bulk(b"")
        );
        assert_eq!(
            server.client(&mut client, &args(&[b"CLIENT", b"LIST", b"CAPA", b"x"])),
            err(b"ERR Unknown capa found in the provided filter: x")
        );
        assert_eq!(server.function(&args(&[b"FUNCTION"])), arity("function"));
        assert_eq!(
            server.function(&args(&[b"FUNCTION", b"FLUSH", b"bogus"])),
            err(b"ERR FUNCTION FLUSH only supports SYNC|ASYNC option")
        );
    }

    #[test]
    fn client_list_command_field_uses_valkey_subcommand_name() {
        let mut server = Server::new();
        let mut last = "";
        assert!(
            server
                .lookup_command(&args(&[b"CLIENT", b"LIST"]), &mut last)
                .is_ok()
        );
        assert_eq!(last, "client|list");
        assert!(
            server
                .lookup_command(&args(&[b"COMMAND", b"DOCS", b"get"]), &mut last)
                .is_ok()
        );
        assert_eq!(last, "command|docs");
        // lastcmd is set before the arity check and cleared when the command is unknown.
        assert!(
            server
                .lookup_command(&args(&[b"CLIENT", b"ID", b"x"]), &mut last)
                .is_err()
        );
        assert_eq!(last, "client|id");
        assert!(server.lookup_command(&args(&[b"NOPE"]), &mut last).is_err());
        assert!(last.is_empty());
    }

    #[test]
    fn getrange_uses_valkey_integer_grammar_and_lcs_rejects_len_idx() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"k", b"abc", None);
        assert_eq!(
            server.getrange(0, &args(&[b"GETRANGE", b"k", b"+1", b"-1"])),
            err(b"ERR value is not an integer or out of range")
        );
        server.store.db(0).unwrap().set(b"a", b"abcdef", None);
        server.store.db(0).unwrap().set(b"b", b"acdf", None);
        assert_eq!(
            server.lcs(0, &args(&[b"LCS", b"a", b"b", b"LEN", b"IDX"])),
            err(b"ERR If you want both the length and indexes, please just use IDX.")
        );
    }

    #[test]
    fn object_queries_report_fixture_objects_and_memory_usage_sizes() {
        let mut server = Server::new();
        server.opaque(0, &args(&[b"LPUSH", b"l", b"a"]), "lpush");
        server.set_add(0, &args(&[b"SADD", b"s", b"a"]), "sadd");
        server.hash_set(0, &args(&[b"HSET", b"h", b"f", b"v"]), "hset");
        assert_eq!(
            server.object(0, &args(&[b"OBJECT", b"REFCOUNT", b"l"])),
            integer(1)
        );
        assert_eq!(
            server.object(0, &args(&[b"OBJECT", b"IDLETIME", b"s"])),
            integer(0)
        );
        assert!(
            server
                .object(0, &args(&[b"OBJECT", b"ENCODING", b"h"]))
                .starts_with(b"$")
        );
        assert!(
            server
                .object(0, &args(&[b"OBJECT", b"FREQ", b"h"]))
                .starts_with(b"-ERR An LFU")
        );

        server.store.db(0).unwrap().set(b"memory", b"hello", None);
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"memory"])),
            integer(32)
        );
        server.store.db(0).unwrap().set(b"one", b"1", None);
        server.store.db(0).unwrap().set(b"mem-test", b"1", None);
        server.store.db(0).unwrap().set(b"short", b"v", None);
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"one"])),
            integer(24)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"mem-test"])),
            integer(32)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"short"])),
            integer(24)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"h"])),
            integer(40)
        );
    }

    #[test]
    fn read_modify_write_paths_expire_old_value_before_replacing_it() {
        let mut getset = server_with_expired_key();
        assert_eq!(
            getset.getset(0, &args(&[b"GETSET", b"expired", b"new"])),
            null()
        );
        assert_eq!(getset.store.db(0).unwrap().expire(b"expired"), None);

        let mut incr = server_with_expired_key();
        assert_eq!(
            incr.incr(0, &args(&[b"INCR", b"expired"]), "incr"),
            integer(1)
        );
        assert_eq!(incr.store.db(0).unwrap().expire(b"expired"), None);

        let mut incrfloat = server_with_expired_key();
        assert_eq!(
            incrfloat.incrfloat(0, &args(&[b"INCRBYFLOAT", b"expired", b"1"])),
            bulk(b"1")
        );
        assert_eq!(incrfloat.store.db(0).unwrap().expire(b"expired"), None);
    }

    #[test]
    fn lazy_and_active_expiry_propagate_unlink() {
        let mut lazy = server_with_expired_key();
        assert_eq!(lazy.get(0, &args(&[b"GET", b"expired"])), null());
        assert_eq!(
            lazy.propagated,
            vec![
                vec![b"SELECT".to_vec(), b"0".to_vec()],
                vec![b"UNLINK".to_vec(), b"expired".to_vec()],
            ]
        );

        let mut active = server_with_expired_key();
        active.expire_cycle(true);
        assert_eq!(
            active.propagated,
            vec![
                vec![b"SELECT".to_vec(), b"0".to_vec()],
                vec![b"UNLINK".to_vec(), b"expired".to_vec()]
            ]
        );
    }

    #[test]
    fn execution_unit_wraps_lazy_expiry_followed_by_a_write() {
        let mut server = server_with_expired_key();
        server.begin_execution_unit();
        assert_eq!(
            server.getset(0, &args(&[b"GETSET", b"expired", b"new"])),
            null()
        );
        server.finish_execution_unit();
        assert_eq!(
            server.propagated,
            vec![
                args(&[b"MULTI"]),
                args(&[b"SELECT", b"0"]),
                args(&[b"UNLINK", b"expired"]),
                args(&[b"SET", b"expired", b"new"]),
                args(&[b"EXEC"]),
            ]
        );
    }

    #[test]
    fn getex_uses_last_expiry_option_in_rewritten_command() {
        let mut server = Server::new();
        server.now_ms = 100;
        server.store.db(0).unwrap().set(b"k", b"v", None);
        assert_eq!(
            server.getex(0, &args(&[b"GETEX", b"k", b"EX", b"10", b"EX", b"20"])),
            bulk(b"v")
        );
        assert_eq!(
            server.propagated.last().unwrap(),
            &args(&[b"PEXPIREAT", b"k", b"20100"])
        );
    }

    #[test]
    fn msetex_keeps_pxat_option_case() {
        let mut server = Server::new();
        server.now_ms = 100;
        assert_eq!(
            server.msetex(0, &args(&[b"MSETEX", b"1", b"k", b"v", b"pxat", b"200"])),
            integer(1)
        );
        assert_eq!(
            server.propagated.last().unwrap(),
            &args(&[b"MSETEX", b"1", b"k", b"v", b"pxat", b"200"])
        );
    }

    #[test]
    fn msetex_repeated_key_expires_first_write_before_second() {
        let mut server = Server::new();
        server.now_ms = 100;
        server.begin_execution_unit();
        assert_eq!(
            server.msetex(
                0,
                &args(&[
                    b"MSETEX", b"2", b"k", b"first", b"k", b"second", b"PXAT", b"50",
                ]),
            ),
            integer(1)
        );
        server.finish_execution_unit();
        assert_eq!(
            server.propagated,
            vec![
                args(&[b"MULTI"]),
                args(&[b"SELECT", b"0"]),
                args(&[b"UNLINK", b"k"]),
                args(&[
                    b"MSETEX", b"2", b"k", b"first", b"k", b"second", b"PXAT", b"50",
                ]),
                args(&[b"EXEC"]),
            ]
        );
    }

    #[test]
    fn immediate_expire_removes_type_before_msetnx() {
        let mut server = Server::new();
        server.now_ms = 100;
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"k", b"member"]), "sadd"),
            integer(1)
        );
        assert_eq!(
            server.expire(0, &args(&[b"PEXPIREAT", b"k", b"1"]), "pexpireat"),
            integer(1)
        );
        assert_eq!(
            server.msetnx(0, &args(&[b"MSETNX", b"other", b"", b"k", b"v"])),
            integer(1)
        );
    }

    #[test]
    fn restore_appends_absttl_after_original_options() {
        let mut server = Server::new();
        server.now_ms = 100;
        let payload = rdb_string_payload(b"v");
        let input = vec![
            b"RESTORE".to_vec(),
            b"k".to_vec(),
            b"50".to_vec(),
            payload.clone(),
            b"FREQ".to_vec(),
            b"1".to_vec(),
            b"REPLACE".to_vec(),
        ];
        assert_eq!(server.restore(0, &input), simple(b"OK"));
        assert_eq!(
            server.propagated.last().unwrap(),
            &vec![
                b"RESTORE".to_vec(),
                b"k".to_vec(),
                b"150".to_vec(),
                payload,
                b"FREQ".to_vec(),
                b"1".to_vec(),
                b"REPLACE".to_vec(),
                b"ABSTTL".to_vec(),
            ]
        );
    }

    #[test]
    fn function_flush_is_propagated() {
        let mut server = Server::new();
        assert_eq!(
            server.function(&args(&[b"FUNCTION", b"FLUSH"])),
            simple(b"OK")
        );
        assert_eq!(
            server.propagated.last().unwrap(),
            &args(&[b"FUNCTION", b"FLUSH"])
        );
    }

    #[test]
    fn duplicate_sadd_does_not_propagate() {
        let mut server = Server::new();
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"k", b"member"]), "sadd"),
            integer(1)
        );
        server.propagated.clear();
        assert_eq!(
            server.set_add(0, &args(&[b"SADD", b"k", b"member"]), "sadd"),
            integer(0)
        );
        assert!(server.propagated.is_empty());
    }

    #[test]
    fn del_of_expired_key_propagates_only_the_expiry_deletion() {
        let mut server = server_with_expired_key();
        assert_eq!(server.del(0, &args(&[b"DEL", b"expired"])), integer(0));
        assert_eq!(
            server.propagated,
            vec![args(&[b"SELECT", b"0"]), args(&[b"UNLINK", b"expired"])]
        );
    }

    #[test]
    fn renamenx_expires_destination_before_testing_existence() {
        let mut server = Server::new();
        server.now_ms = 100;
        server.store.db(0).unwrap().set(b"src", b"v", None);
        server.store.db(0).unwrap().set(b"dst", b"old", Some(99));
        server.begin_execution_unit();
        assert_eq!(
            server.rename(0, &args(&[b"RENAMENX", b"src", b"dst"]), true),
            integer(1)
        );
        server.finish_execution_unit();
        assert_eq!(server.store.db(0).unwrap().get(b"dst"), Some(b"v".to_vec()));
        assert_eq!(
            server.propagated,
            vec![
                args(&[b"MULTI"]),
                args(&[b"SELECT", b"0"]),
                args(&[b"UNLINK", b"dst"]),
                args(&[b"RENAMENX", b"src", b"dst"]),
                args(&[b"EXEC"]),
            ]
        );
    }

    #[test]
    fn swapdb_preserves_both_types_for_the_same_key() {
        let mut server = Server::new();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"k", &encode_list(&[b"left".to_vec()]), None);
        server
            .store
            .db(1)
            .unwrap()
            .set(b"k", &encode_list(&[b"right".to_vec()]), None);
        server.fixture_types.insert((0, b"k".to_vec()), "list");
        server.fixture_types.insert((1, b"k".to_vec()), "set");
        assert_eq!(
            server.swapdb(&args(&[b"SWAPDB", b"0", b"1"])),
            simple(b"OK")
        );
        assert_eq!(server.fixture_types.get(&(0, b"k".to_vec())), Some(&"set"));
        assert_eq!(server.fixture_types.get(&(1, b"k".to_vec())), Some(&"list"));
    }

    #[test]
    fn fast_expiry_skips_work_when_stale_ratio_is_low() {
        let mut server = server_with_expired_key();
        server.expire_cycle(false);
        assert!(server.store.db(0).unwrap().get(b"expired").is_some());
    }

    #[test]
    fn active_expiry_resumes_from_the_selected_database() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.expire_db_cursor = 1;
        server
            .store
            .db(1)
            .unwrap()
            .set(b"expired-db1", b"v", Some(server.now_ms - 1));
        server.expire_cycle(true);
        assert!(server.store.db(1).unwrap().get(b"expired-db1").is_none());
        assert_eq!(server.propagated[0], args(&[b"SELECT", b"1"]));
    }

    #[test]
    fn filtered_scan_returns_after_bounded_bucket_work() {
        let mut server = Server::new();
        assert_eq!(
            server.scan(0, &args(&[b"SCAN", b"0", b"TYPE", b"x"])),
            err(b"ERR unknown type name 'x'")
        );
        for index in 0..10_000 {
            server
                .store
                .db(0)
                .unwrap()
                .set(format!("key-{index}").as_bytes(), b"v", None);
        }
        let response = server.scan(
            0,
            &args(&[b"SCAN", b"0", b"MATCH", b"no-match-*", b"COUNT", b"1"]),
        );
        let first_line_end = response.windows(2).position(|w| w == b"\r\n").unwrap();
        let cursor_line_end = response[first_line_end + 2..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .unwrap();
        let cursor = std::str::from_utf8(
            &response[first_line_end + 2..first_line_end + 2 + cursor_line_end],
        )
        .unwrap();
        assert_ne!(
            cursor, "0",
            "MATCH must not scan the entire keyspace in one call"
        );
    }

    #[test]
    fn string_write_propagation_uses_valkey_replay_forms() {
        let mut incr = Server::new();
        incr.incr(0, &args(&[b"INCR", b"k"]), "incr");
        assert_eq!(incr.propagated.last().unwrap(), &args(&[b"INCR", b"k"]));

        let mut incrby = Server::new();
        incrby.incr(0, &args(&[b"INCRBY", b"k", b"3"]), "incrby");
        assert_eq!(
            incrby.propagated.last().unwrap(),
            &args(&[b"INCRBY", b"k", b"3"])
        );

        let mut append = Server::new();
        append.append(0, &args(&[b"APPEND", b"k", b"v"]));
        assert_eq!(
            append.propagated.last().unwrap(),
            &args(&[b"APPEND", b"k", b"v"])
        );

        let mut incrfloat = Server::new();
        incrfloat.store.db(0).unwrap().set(b"k", b"1", Some(10_000));
        incrfloat.incrfloat(0, &args(&[b"INCRBYFLOAT", b"k", b"0.5"]));
        assert_eq!(
            incrfloat.propagated.last().unwrap(),
            &args(&[b"SET", b"k", b"1.5", b"KEEPTTL"])
        );
    }

    #[test]
    fn del_propagates_original_arguments_only_when_something_was_deleted() {
        let mut server = Server::new();
        assert_eq!(server.del(0, &args(&[b"DEL", b"missing"])), integer(0));
        assert!(server.propagated.is_empty());

        server.store.db(0).unwrap().set(b"present", b"v", None);
        assert_eq!(
            server.del(0, &args(&[b"DEL", b"present", b"missing"])),
            integer(1)
        );
        assert_eq!(
            server.propagated.last().unwrap(),
            &args(&[b"DEL", b"present", b"missing"])
        );
    }

    #[test]
    fn copy_propagation_preserves_db_and_replace_arguments() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"src", b"v", None);
        assert_eq!(
            server.copy(
                0,
                &args(&[b"COPY", b"src", b"dst", b"DB", b"5", b"REPLACE"])
            ),
            integer(1)
        );
        assert_eq!(
            server.propagated.last().unwrap(),
            &args(&[b"COPY", b"src", b"dst", b"DB", b"5", b"REPLACE"])
        );
    }

    #[test]
    fn copy_fires_new_like_dbadd_even_on_replace() {
        // port of valkey-9.1.2 db.c:copyCommand via `dbAddInternal`: the new
        // key fires `new` (before `copy_to`), even on REPLACE where the old
        // value was deleted first.
        let mut server = Server::new();
        server.capture_published = true;
        let set = |server: &mut Server, parts: &[&[u8]]| {
            let mut all = vec![b"CONFIG".to_vec(), b"SET".to_vec()];
            all.extend(parts.iter().map(|p| p.to_vec()));
            server.config(&all)
        };
        assert_eq!(
            set(&mut server, &[b"notify-keyspace-events", b"KEg$lshzxetn"]),
            simple(b"OK")
        );
        server.store.db(0).unwrap().set(b"str", b"v", None);
        server.store.db(0).unwrap().set_owned_object(
            b"obj",
            keyspace::set::new_hashtable_set(0),
            None,
        );
        assert_eq!(
            server.copy(0, &args(&[b"COPY", b"str", b"fresh"])),
            integer(1)
        );
        assert_eq!(
            server.copy(0, &args(&[b"COPY", b"obj", b"dst"])),
            integer(1)
        );
        assert_eq!(
            server.copy(0, &args(&[b"COPY", b"str", b"dst", b"REPLACE"])),
            integer(1)
        );
        let events: Vec<(&[u8], &[u8])> = server
            .published
            .iter()
            .map(|(c, m)| (c.as_slice(), m.as_slice()))
            .collect();
        assert_eq!(
            events,
            [
                (b"__keyspace@0__:fresh".as_slice(), b"new".as_slice()),
                (b"__keyevent@0__:new".as_slice(), b"fresh".as_slice()),
                (b"__keyspace@0__:fresh".as_slice(), b"copy_to".as_slice()),
                (b"__keyevent@0__:copy_to".as_slice(), b"fresh".as_slice()),
                (b"__keyspace@0__:dst".as_slice(), b"new".as_slice()),
                (b"__keyevent@0__:new".as_slice(), b"dst".as_slice()),
                (b"__keyspace@0__:dst".as_slice(), b"copy_to".as_slice()),
                (b"__keyevent@0__:copy_to".as_slice(), b"dst".as_slice()),
                (b"__keyspace@0__:dst".as_slice(), b"new".as_slice()),
                (b"__keyevent@0__:new".as_slice(), b"dst".as_slice()),
                (b"__keyspace@0__:dst".as_slice(), b"copy_to".as_slice()),
                (b"__keyevent@0__:copy_to".as_slice(), b"dst".as_slice()),
            ]
        );
    }

    #[test]
    fn set_with_past_exat_does_not_leave_a_dead_key() {
        let mut server = Server::new();
        server.now_ms = 100_000;
        assert_eq!(
            server.set(0, &args(&[b"SET", b"k", b"v", b"EXAT", b"1"])),
            simple(b"OK")
        );
        assert!(server.store.db(0).unwrap().get(b"k").is_none());
        assert!(server.propagated.is_empty());
    }

    #[test]
    fn set_rejects_zero_absolute_deadline() {
        let mut server = Server::new();
        server.now_ms = 100_000;
        assert_eq!(
            server.set(0, &args(&[b"SET", b"k", b"v", b"PXAT", b"0"])),
            err(b"ERR invalid expire time in 'set' command")
        );
    }

    #[test]
    fn getex_duplicate_expiry_options_use_the_last_deadline() {
        let mut server = Server::new();
        server.now_ms = 100_000;
        server.store.db(0).unwrap().set(b"k", b"v", None);
        assert_eq!(
            server.getex(0, &args(&[b"GETEX", b"k", b"EX", b"10", b"EX", b"20"])),
            bulk(b"v")
        );
        assert_eq!(server.store.db(0).unwrap().expire(b"k"), Some(120_000));
    }

    #[test]
    fn restore_validates_mutually_exclusive_lru_options_before_busykey() {
        let mut server = Server::new();
        let payload = rdb_string_payload(b"value");
        server.store.db(0).unwrap().set(b"k", b"existing", None);
        assert_eq!(
            server.restore(
                0,
                &args(&[
                    b"RESTORE",
                    b"k",
                    b"0",
                    &payload,
                    b"IDLETIME",
                    b"1",
                    b"FREQ",
                    b"1"
                ])
            ),
            err(b"ERR syntax error")
        );
    }

    #[test]
    fn restore_relative_ttl_overflow_expires_immediately() {
        let mut server = Server::new();
        server.now_ms = 1_000;
        let payload = rdb_string_payload(b"value");
        assert_eq!(
            server.restore(
                0,
                &args(&[b"RESTORE", b"k", b"9223372036854775807", &payload])
            ),
            simple(b"OK")
        );
        assert_eq!(server.store.db(0).unwrap().get(b"k"), None);
    }

    #[test]
    fn restore_accepts_set_dump_and_preserves_its_type() {
        let mut server = Server::new();
        let mut payload = vec![2, 1, 1, b'a'];
        payload.extend_from_slice(&80u16.to_le_bytes());
        let crc = keyspace::snapshot_stream::crc64(0, &payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(
            server.restore(0, &args(&[b"RESTORE", b"k", b"0", &payload])),
            simple(b"OK")
        );
        assert_eq!(server.typ(0, &args(&[b"TYPE", b"k"])), simple(b"set"));
        assert_eq!(server.get(0, &args(&[b"GET", b"k"])), wrong());
    }

    #[test]
    fn getrange_clamps_negative_end_before_start_to_first_byte() {
        let mut server = Server::new();
        server.store.db(0).unwrap().set(b"k", b"abc", None);
        assert_eq!(
            server.getrange(0, &args(&[b"GETRANGE", b"k", b"0", b"-4"])),
            bulk(b"a")
        );
    }

    #[test]
    fn setex_rejects_deadline_overflow() {
        let mut server = Server::new();
        server.now_ms = 1_000;
        assert_eq!(
            server.setex(
                0,
                &args(&[b"SETEX", b"k", b"9223372036854775807", b"v"]),
                false
            ),
            err(b"ERR invalid expire time in 'setex' command")
        );
        assert_eq!(
            server.setex(
                0,
                &args(&[b"PSETEX", b"p", b"9223372036854775807", b"v"]),
                true
            ),
            err(b"ERR invalid expire time in 'psetex' command")
        );
    }

    #[test]
    fn memory_usage_reports_valkey_string_classes_and_samples_options() {
        let mut server = Server::new();
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE"])),
            arity("memory|usage")
        );
        server.store.db(0).unwrap().set(b"m", b"1", None);
        server.store.db(0).unwrap().set(b"m2", b"hello", None);
        server.store.db(0).unwrap().set(b"m3", &[b'a'; 112], None);
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"m"])),
            integer(24)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"m2"])),
            integer(24)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"m3"])),
            integer(152)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"m", b"SAMPLES", b"0"])),
            integer(24)
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"m", b"SAMPLES"])),
            syntax()
        );
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"m", b"FOO"])),
            syntax()
        );
    }

    // MEDIUM #11: MEMORY USAGE samples hash fields against the command
    // time, like C's `objectComputeSize`: an expired-but-unreclaimed field
    // leaves the sample, so the reported size drops once it expires.
    #[test]
    fn memory_usage_sampling_skips_expired_hash_fields() {
        let mut server = Server::new();
        server.now_ms = 1_000_000;
        let usage = |server: &mut Server| -> i64 {
            let reply = server.memory(0, &args(&[b"MEMORY", b"USAGE", b"h", b"SAMPLES", b"0"]));
            assert!(reply.starts_with(b":") && reply.ends_with(b"\r\n"));
            std::str::from_utf8(&reply[1..reply.len() - 2])
                .unwrap()
                .parse()
                .unwrap()
        };
        server.hash_setex(
            0,
            &args(&[
                b"HSETEX",
                b"h",
                b"PX",
                b"100000000",
                b"FIELDS",
                b"1",
                b"a",
                b"v",
            ]),
        );
        server.hash_setex(
            0,
            &args(&[
                b"HSETEX",
                b"h",
                b"PX",
                b"1",
                b"FIELDS",
                b"1",
                b"b",
                &vec![b'x'; 2000],
            ]),
        );
        let before = usage(&mut server);
        server.now_ms += 100;
        let after = usage(&mut server);
        assert!(
            after < before,
            "expired field must leave the MEMORY sample: {after} < {before}"
        );
    }

    #[test]
    fn memory_usage_does_not_expire_the_key_and_follows_the_sds_growth() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"gone", b"v", Some(server.now_ms - 10));
        // memoryCommand uses dbFind(): a logically expired key still has a size.
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"gone"])),
            integer(32)
        );
        // APPEND on an embstr unshares it into a raw string whose sds grows greedily.
        server.append(0, &args(&[b"APPEND", b"a", b"aa"]));
        server.append(0, &args(&[b"APPEND", b"a", b"b"]));
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"a"])),
            integer(24 + 16)
        );
    }

    #[test]
    fn expiretime_rounds_to_the_nearest_second_like_ttl() {
        let mut server = Server::new();
        server.now_ms = 10_000;
        server
            .store
            .db(0)
            .unwrap()
            .set(b"k", b"v", Some(1_792_000_001_500));
        assert_eq!(
            server.expiretime(0, &args(&[b"EXPIRETIME", b"k"]), false),
            integer(1_792_000_002)
        );
        assert_eq!(
            server.expiretime(0, &args(&[b"PEXPIRETIME", b"k"]), true),
            integer(1_792_000_001_500)
        );
    }

    #[test]
    fn object_idletime_follows_touches_but_not_notouch_lookups() {
        let mut server = Server::new();
        keyspace::set_lru_clock(1_000);
        server.store.db(0).unwrap().set(b"k", b"v", None);
        keyspace::set_lru_clock(1_003);
        let idle = |server: &mut Server| server.object(0, &args(&[b"OBJECT", b"IDLETIME", b"k"]));
        assert_eq!(idle(&mut server), integer(3));
        // TYPE and TTL use LOOKUP_NOTOUCH.
        server.typ(0, &args(&[b"TYPE", b"k"]));
        assert_eq!(idle(&mut server), integer(3));
        // GET refreshes the LRU word.
        server.get(0, &args(&[b"GET", b"k"]));
        assert_eq!(idle(&mut server), integer(0));
        // An overwrite follows the lookup that refreshed the LRU word (db.c:dbSetValue).
        keyspace::set_lru_clock(1_010);
        server.set(0, &args(&[b"SET", b"k", b"w"]));
        assert_eq!(idle(&mut server), integer(0));
        keyspace::set_lru_clock(1_011);
        assert_eq!(idle(&mut server), integer(1));
    }

    #[test]
    fn keys_hides_expired_keys_without_deleting_them() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        server.active_expire_enabled = false;
        server
            .store
            .db(0)
            .unwrap()
            .set(b"gone", b"v", Some(server.now_ms - 10));
        server.store.db(0).unwrap().set(b"live", b"v", None);
        assert_eq!(
            server.keys(0, &args(&[b"KEYS", b"*"])),
            array(&[b"live".to_vec()])
        );
        assert!(server.propagated.is_empty());
        assert_eq!(server.dbsize(0, &args(&[b"DBSIZE"])), integer(2));
    }

    #[test]
    fn memory_doctor_accounts_for_large_key_payloads() {
        let mut server = Server::new();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"large", &vec![b'x'; 6 * 1024 * 1024], None);
        assert_eq!(
            server.memory(0, &args(&[b"MEMORY", b"DOCTOR"])),
            bulk(b"Hi Sam, I can't find any memory issue in your instance. I can only account for what occurs on this base.\n")
        );
    }

    #[test]
    fn fixture_types_follow_all_string_and_key_copy_writes() {
        let fixtures: [(&str, &[&[u8]]); 3] = [
            ("list", &[b"LPUSH", b"k", b"a\0b"]),
            ("set", &[b"SADD", b"k", b"a\0b"]),
            ("hash", &[b"HSET", b"k", b"f", b"a\0b"]),
        ];
        for (kind, seed) in fixtures {
            for operation in [
                "mset", "setex", "setnx", "msetnx", "rename", "copy", "restore",
            ] {
                let mut server = Server::new();
                match kind {
                    "list" => {
                        let _ = server.opaque(0, &args(seed), "lpush");
                    }
                    "set" => {
                        let _ = server.set_add(0, &args(seed), "sadd");
                    }
                    _ => {
                        let _ = server.hash_set(0, &args(seed), "hset");
                    }
                };
                match operation {
                    "mset" => {
                        server.mset(0, &args(&[b"MSET", b"k", b"value"]));
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"k"])),
                            simple(b"string"),
                            "{kind}"
                        );
                    }
                    "setex" => {
                        server.setex(0, &args(&[b"SETEX", b"k", b"10", b"value"]), false);
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"k"])),
                            simple(b"string"),
                            "{kind}"
                        );
                    }
                    "setnx" => {
                        assert_eq!(
                            server.setnx(0, &args(&[b"SETNX", b"k", b"value"])),
                            integer(0),
                            "{kind}"
                        );
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"k"])),
                            simple(kind.as_bytes()),
                            "{kind}"
                        );
                    }
                    "msetnx" => {
                        assert_eq!(
                            server.msetnx(0, &args(&[b"MSETNX", b"k", b"value"])),
                            integer(0),
                            "{kind}"
                        );
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"k"])),
                            simple(kind.as_bytes()),
                            "{kind}"
                        );
                    }
                    "rename" => {
                        assert_eq!(
                            server.rename(0, &args(&[b"RENAME", b"k", b"dst"]), false),
                            simple(b"OK"),
                            "{kind}"
                        );
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"dst"])),
                            simple(kind.as_bytes()),
                            "{kind}"
                        );
                    }
                    "copy" => {
                        assert_eq!(
                            server.copy(0, &args(&[b"COPY", b"k", b"dst"])),
                            integer(1),
                            "{kind}"
                        );
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"dst"])),
                            simple(kind.as_bytes()),
                            "{kind}"
                        );
                    }
                    "restore" => {
                        let payload = rdb_string_payload(b"value");
                        server.restore(0, &args(&[b"RESTORE", b"k", b"0", &payload, b"REPLACE"]));
                        assert_eq!(
                            server.typ(0, &args(&[b"TYPE", b"k"])),
                            simple(b"string"),
                            "{kind}"
                        );
                    }
                    _ => unreachable!(),
                }
            }
        }

        let mut list = Server::new();
        list.opaque(0, &args(&[b"LPUSH", b"nul-list", b"a\0b"]), "lpush");
        assert_eq!(list.typ(0, &args(&[b"TYPE", b"nul-list"])), simple(b"list"));
        assert_eq!(
            list.opaque(0, &args(&[b"LRANGE", b"nul-list", b"0", b"-1"]), "lrange"),
            array(&[b"a\0b".to_vec()])
        );
    }

    #[test]
    fn collection_writes_are_amortised_o1_and_keep_replies() {
        let mut s = Server::new();
        for i in 0..20_000u32 {
            let v = i.to_string().into_bytes();
            let n = s.opaque(0, &args(&[b"LPUSH", b"l", &v]), "lpush");
            assert_eq!(n, integer(i64::from(i) + 1));
        }
        assert_eq!(
            s.opaque(0, &args(&[b"LRANGE", b"l", b"0", b"1"]), "lrange"),
            array(&[b"19999".to_vec(), b"19998".to_vec()])
        );
        assert_eq!(
            s.set_add(0, &args(&[b"SADD", b"s", b"a", b"a", b"b"]), "sadd"),
            integer(2)
        );
        assert_eq!(
            s.hash_set(0, &args(&[b"HSET", b"h", b"f", b"1"]), "hset"),
            integer(1)
        );
        assert_eq!(
            s.hash_set(0, &args(&[b"HSET", b"h", b"f", b"2"]), "hset"),
            integer(0)
        );
        // port of valkey-9.1.2 t_list.c:pushGenericCommand (reply is the new length)
        assert_eq!(
            s.opaque(0, &args(&[b"RPUSH", b"l", b"x"]), "rpush"),
            integer(20_001)
        );
    }

    #[test]
    fn command_time_is_cached_per_iteration_not_read_per_command() {
        // port of valkey-9.1.2 server.c:call (cached mstime for the command)
        let mut s = Server::new();
        s.now_ms = 5_000;
        s.now_us = 5_000_123;
        let mut c = transaction_client();
        s.process_command(&mut c, Command(args(&[b"PING"])));
        assert_eq!(s.now_ms, 5_000);
        s.update_cached_time();
        assert!(s.now_ms > 1_000_000_000_000);
    }

    #[test]
    fn every_write_uses_its_registered_propagation_form() {
        type Case = (&'static str, Vec<&'static str>, Box<dyn Fn(&mut Server)>);
        let cases: Vec<Case> = vec![
            (
                "SET",
                vec!["SET"],
                Box::new(|s| {
                    s.set(0, &args(&[b"SET", b"k", b"v"]));
                }),
            ),
            (
                "GETSET",
                vec!["SET"],
                Box::new(|s| {
                    s.getset(0, &args(&[b"GETSET", b"k", b"v"]));
                }),
            ),
            (
                "SETBIT",
                vec!["SETBIT"],
                Box::new(|s| {
                    s.setbit(0, &args(&[b"SETBIT", b"k", b"0", b"1"]));
                }),
            ),
            (
                "MSET",
                vec!["MSET"],
                Box::new(|s| {
                    s.mset(0, &args(&[b"MSET", b"a", b"1", b"b", b"2"]));
                }),
            ),
            (
                "MSETNX",
                vec!["MSETNX"],
                Box::new(|s| {
                    s.msetnx(0, &args(&[b"MSETNX", b"a", b"1"]));
                }),
            ),
            (
                "MSETEX",
                vec!["MSETEX"],
                Box::new(|s| {
                    s.msetex(0, &args(&[b"MSETEX", b"1", b"k", b"v", b"EX", b"10"]));
                }),
            ),
            (
                "SETNX",
                vec!["SETNX"],
                Box::new(|s| {
                    s.setnx(0, &args(&[b"SETNX", b"k", b"v"]));
                }),
            ),
            (
                "SETEX",
                vec!["SET"],
                Box::new(|s| {
                    s.setex(0, &args(&[b"SETEX", b"k", b"10", b"v"]), false);
                }),
            ),
            (
                "PSETEX",
                vec!["SET"],
                Box::new(|s| {
                    s.setex(0, &args(&[b"PSETEX", b"k", b"10", b"v"]), true);
                }),
            ),
            (
                "APPEND",
                vec!["APPEND"],
                Box::new(|s| {
                    s.append(0, &args(&[b"APPEND", b"k", b"v"]));
                }),
            ),
            (
                "SETRANGE",
                vec!["SETRANGE"],
                Box::new(|s| {
                    s.setrange(0, &args(&[b"SETRANGE", b"k", b"0", b"v"]));
                }),
            ),
            (
                "INCR",
                vec!["INCR"],
                Box::new(|s| {
                    s.incr(0, &args(&[b"INCR", b"k"]), "incr");
                }),
            ),
            (
                "DECR",
                vec!["DECR"],
                Box::new(|s| {
                    s.incr(0, &args(&[b"DECR", b"k"]), "decr");
                }),
            ),
            (
                "INCRBY",
                vec!["INCRBY"],
                Box::new(|s| {
                    s.incr(0, &args(&[b"INCRBY", b"k", b"3"]), "incrby");
                }),
            ),
            (
                "DECRBY",
                vec!["DECRBY"],
                Box::new(|s| {
                    s.incr(0, &args(&[b"DECRBY", b"k", b"3"]), "decrby");
                }),
            ),
            (
                "INCRBYFLOAT",
                vec!["SET"],
                Box::new(|s| {
                    s.incrfloat(0, &args(&[b"INCRBYFLOAT", b"k", b"1.5"]));
                }),
            ),
            (
                "GETDEL",
                vec!["DEL"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.getdel(0, &args(&[b"GETDEL", b"k"]));
                }),
            ),
            (
                "GETEX PERSIST",
                vec!["PERSIST"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", Some(100_000));
                    s.getex(0, &args(&[b"GETEX", b"k", b"PERSIST"]));
                }),
            ),
            (
                "GETEX EX",
                vec!["PEXPIREAT"],
                Box::new(|s| {
                    s.now_ms = 100_000;
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.getex(0, &args(&[b"GETEX", b"k", b"EX", b"10"]));
                }),
            ),
            (
                "GETEX past",
                vec!["UNLINK"],
                Box::new(|s| {
                    s.now_ms = 100_000;
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.getex(0, &args(&[b"GETEX", b"k", b"PXAT", b"1"]));
                }),
            ),
            (
                "DELIFEQ",
                vec!["DEL"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.delifeq(0, &args(&[b"DELIFEQ", b"k", b"v"]));
                }),
            ),
            (
                "DEL",
                vec![],
                Box::new(|s| {
                    s.del(0, &args(&[b"DEL", b"k"]));
                }),
            ),
            (
                "UNLINK",
                vec![],
                Box::new(|s| {
                    s.del(0, &args(&[b"UNLINK", b"k"]));
                }),
            ),
            (
                "FLUSHDB",
                vec!["FLUSHDB"],
                Box::new(|s| {
                    s.flush(0, "flushdb", &args(&[b"FLUSHDB"]));
                }),
            ),
            (
                "FLUSHALL",
                vec!["FLUSHALL"],
                Box::new(|s| {
                    s.flush(0, "flushall", &args(&[b"FLUSHALL"]));
                }),
            ),
            (
                "RENAME",
                vec!["RENAME"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.rename(0, &args(&[b"RENAME", b"k", b"dst"]), false);
                }),
            ),
            (
                "RENAMENX",
                vec!["RENAMENX"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.rename(0, &args(&[b"RENAMENX", b"k", b"dst"]), true);
                }),
            ),
            (
                "COPY",
                vec!["COPY"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.copy(0, &args(&[b"COPY", b"k", b"dst"]));
                }),
            ),
            (
                "MOVE",
                vec!["MOVE"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.move_db(0, &args(&[b"MOVE", b"k", b"1"]));
                }),
            ),
            (
                "SWAPDB",
                vec!["SWAPDB"],
                Box::new(|s| {
                    s.swapdb(&args(&[b"SWAPDB", b"0", b"1"]));
                }),
            ),
            (
                "EXPIRE",
                vec!["PEXPIREAT"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.expire(0, &args(&[b"EXPIRE", b"k", b"10"]), "expire");
                }),
            ),
            (
                "PEXPIRE",
                vec!["PEXPIREAT"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.expire(0, &args(&[b"PEXPIRE", b"k", b"10000"]), "pexpire");
                }),
            ),
            (
                "EXPIREAT",
                vec!["PEXPIREAT"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.expire(0, &args(&[b"EXPIREAT", b"k", b"10"]), "expireat");
                }),
            ),
            (
                "PEXPIREAT",
                vec!["PEXPIREAT"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", None);
                    s.expire(0, &args(&[b"PEXPIREAT", b"k", b"10000"]), "pexpireat");
                }),
            ),
            (
                "PERSIST",
                vec!["PERSIST"],
                Box::new(|s| {
                    s.store.db(0).unwrap().set(b"k", b"v", Some(100_000));
                    s.persist(0, &args(&[b"PERSIST", b"k"]));
                }),
            ),
            (
                "RESTORE",
                vec!["RESTORE"],
                Box::new(|s| {
                    let payload = rdb_string_payload(b"v");
                    s.restore(0, &args(&[b"RESTORE", b"k", b"0", &payload]));
                }),
            ),
            (
                "SADD",
                vec!["SADD"],
                Box::new(|s| {
                    s.set_add(0, &args(&[b"SADD", b"k", b"v"]), "sadd");
                }),
            ),
            (
                "LPUSH",
                vec!["LPUSH"],
                Box::new(|s| {
                    s.opaque(0, &args(&[b"LPUSH", b"k", b"v"]), "lpush");
                }),
            ),
            (
                "RPUSH",
                vec!["RPUSH"],
                Box::new(|s| {
                    s.opaque(0, &args(&[b"RPUSH", b"k", b"v"]), "rpush");
                }),
            ),
            (
                "RPOP",
                vec!["RPOP"],
                Box::new(|s| {
                    s.opaque(0, &args(&[b"LPUSH", b"k", b"v"]), "lpush");
                    s.propagated.clear();
                    s.last_propagated_db = None;
                    s.opaque(0, &args(&[b"RPOP", b"k"]), "rpop");
                }),
            ),
            (
                "HSET",
                vec!["HSET"],
                Box::new(|s| {
                    s.hash_set(0, &args(&[b"HSET", b"k", b"f", b"v"]), "hset");
                }),
            ),
        ];

        for (name, expected_forms, run) in cases {
            let mut server = Server::new();
            run(&mut server);
            let forms = server
                .propagated
                .iter()
                .filter_map(|command| {
                    command
                        .first()
                        .filter(|verb| !eq(verb, b"select"))
                        .map(|verb| String::from_utf8_lossy(verb).to_ascii_uppercase())
                })
                .collect::<Vec<_>>();
            assert_eq!(forms, expected_forms, "propagation form for {name}");
            if !expected_forms.is_empty() {
                assert_eq!(
                    server.propagated.first().unwrap(),
                    &vec![b"SELECT".to_vec(), b"0".to_vec()],
                    "SELECT injected for {name}"
                );
            }
        }
    }
}

#[cfg(test)]
mod snapshot_kill_tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn run_bgsave_to_end(server: &mut Server) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while server.snapshot.is_some() && Instant::now() < deadline {
            server.snapshot_tick(false);
            std::thread::yield_now();
        }
        assert!(server.snapshot.is_none(), "BGSAVE did not finish");
    }

    /// E4: a volatile hash keeps its digest across BGSAVE, in both builds.
    /// The save walks the table with SKIP_VALIDATION (rdb.c:997), so the
    /// expired-but-unreclaimed field is stored; the loader skips it
    /// (itemexpiry < now); DIGEST hides it on both sides (E1).
    #[test]
    fn volatile_hash_bgsave_digest_matches_preimage() {
        use crate::notify::tests::client;
        use crate::rdb_load::LoadOptions;
        let mut server = Server::new();
        let dir =
            std::env::temp_dir().join(format!("ferrokv-volatile-bgsave-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        server.snapshot_dir = dir.clone();
        // Wall-clock expiries: the RDB loader skips against the real clock
        // (`unix_ms`, like a restarting primary), so the fixture must live
        // in real time too.
        server.now_ms = unix_ms();
        let mut c = client();
        let hsetex = |s: &mut Server, c: &mut Client, parts: &[&[u8]]| {
            s.process_command(c, Command(args(parts)))
        };
        assert_eq!(
            hsetex(
                &mut server,
                &mut c,
                &[
                    b"HSETEX", b"hv", b"EX", b"86400", b"FIELDS", b"2", b"a", b"1", b"b", b"2"
                ]
            ),
            // A new key reports 1 no matter how many fields were set.
            b":1\r\n".to_vec()
        );
        assert_eq!(
            hsetex(
                &mut server,
                &mut c,
                &[
                    b"HSETEX", b"hv", b"PX", b"1", b"FIELDS", b"1", b"dead", b"gone"
                ]
            ),
            b":1\r\n".to_vec()
        );
        // `dead` is expired-but-unreclaimed now (E1: hidden, never reclaimed
        // by the read).
        server.now_ms += 5_000;
        let pre = server.dataset_digest().unwrap();
        server.start_bgsave().unwrap();
        run_bgsave_to_end(&mut server);
        let bytes = std::fs::read(dir.join("dump.rdb")).unwrap();
        let mut loaded = Server::new();
        loaded.now_ms = server.now_ms;
        loaded
            .load_rdb(
                &bytes[..],
                LoadOptions {
                    flush: true,
                    allow_dup: false,
                    ..LoadOptions::default()
                },
            )
            .unwrap();
        assert_eq!(loaded.dataset_digest().unwrap(), pre);
        assert_eq!(
            loaded.process_command(&mut c, Command(args(&[b"HEXISTS", b"hv", b"dead"]))),
            b":0\r\n".to_vec()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// FLUSHALL, FLUSHDB and SWAPDB abort a running snapshot here; Valkey kills the child
    /// with SIGUSR1, which leaves `rdb_last_bgsave_status` (and the save counters) as they were.
    #[test]
    fn flush_or_swapdb_during_bgsave_leaves_last_bgsave_status_unchanged() {
        for command in [
            &[b"FLUSHALL".as_slice()][..],
            &[b"FLUSHDB".as_slice()][..],
            &[b"SWAPDB".as_slice(), b"0".as_slice(), b"1".as_slice()][..],
        ] {
            for previous_ok in [true, false] {
                let mut server = Server::new();
                let dir = std::env::temp_dir().join(format!(
                    "ferrokv-rdb-kill-{}-{}-{previous_ok}",
                    std::process::id(),
                    String::from_utf8_lossy(command[0])
                ));
                std::fs::create_dir_all(&dir).unwrap();
                server.snapshot_dir = dir.clone();
                server.rdb_last_bgsave_ok = previous_ok;
                server.store.db(0).unwrap().set(b"a", b"one", None);
                server.start_bgsave().unwrap();
                let reply = if command[0] == b"SWAPDB".as_slice() {
                    server.swapdb(&args(command))
                } else {
                    let name = String::from_utf8_lossy(command[0]).to_ascii_lowercase();
                    server.flush(0, &name, &args(command))
                };
                assert_eq!(reply, b"+OK\r\n".to_vec());
                run_bgsave_to_end(&mut server);
                assert_eq!(
                    server.rdb_last_bgsave_ok,
                    previous_ok,
                    "{} must not change rdb_last_bgsave_status",
                    String::from_utf8_lossy(command[0])
                );
                let status = if previous_ok { "ok" } else { "err" };
                assert!(
                    server
                        .info_persistence()
                        .contains(&format!("rdb_last_bgsave_status:{status}\r\n"))
                );
                // port of valkey-9.1.2 rdb.c:rdbSaveBackground: stat_rdb_saves counts the save
                // at BGSAVE start, so the killed save is still counted once.
                assert_eq!(server.rdb_saves, 1, "rdb_saves counts at BGSAVE start");
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    /// Control: an aborted save that no command asked for still reports an error.
    #[test]
    fn unrequested_snapshot_failure_still_sets_status_err() {
        let mut server = Server::new();
        let dir = std::env::temp_dir().join(format!("ferrokv-rdb-fail-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // The target is a directory, so the writer cannot create the RDB file there.
        std::fs::create_dir_all(dir.join("dump.rdb")).unwrap();
        server.snapshot_dir = dir.clone();
        server.store.db(0).unwrap().set(b"a", b"one", None);
        server.start_bgsave().ok();
        run_bgsave_to_end(&mut server);
        assert!(!server.rdb_last_bgsave_ok);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod lazyfree_tests {
    use super::*;

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        keyspace::lazyfree::SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn drain_bio() {
        assert!(
            keyspace::lazyfree::drain(std::time::Duration::from_secs(60)),
            "bio thread did not drain"
        );
    }

    /// Waits until the bio thread's `freed` count reaches `base + count`: the worker
    /// bumps `freed` after it drops `pending`, so a settled drain does not imply it.
    fn wait_freed(base: usize, count: usize) {
        assert!(
            keyspace::lazyfree::wait_for_freed(base, count, std::time::Duration::from_secs(60)),
            "bio thread did not free {count} objects"
        );
    }

    /// A list over the lazyfree threshold: every 9 KiB element takes its own fill--2
    /// node, so 70 of them are 70 nodes of free effort.
    fn big_list(server: &mut Server, db: u32, key: &[u8]) {
        let mut argv = vec![b"RPUSH".to_vec(), key.to_vec()];
        for i in 0..70 {
            argv.push(vec![(i % 251) as u8; 9000]);
        }
        let out = server.opaque(db, &argv, "rpush");
        assert_eq!(out, integer(70), "RPUSH must store 70 elements");
    }

    fn set_config(server: &mut Server, name: &[u8], value: &[u8]) {
        let out = server.config(&args(&[b"CONFIG", b"SET", name, value]));
        assert_eq!(out, b"+OK\r\n".to_vec(), "CONFIG SET must apply at runtime");
    }

    fn info_field(server: &mut Server, section: &[u8], field: &str) -> String {
        let reply = server.info(false, &args(&[b"INFO", section]));
        let text = String::from_utf8_lossy(&reply).into_owned();
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| {
                panic!(
                    "{field} missing in INFO {}",
                    String::from_utf8_lossy(section)
                )
            })
            .to_string()
    }

    /// `sync_freed` proves what ran on the executor (unlike `pending`, it cannot race
    /// the bio thread): 0 means the delete freed nothing here.
    #[test]
    fn del_routing_follows_user_del_and_unlink_is_always_async() {
        let _serial = serial();
        let mut server = Server::new();
        big_list(&mut server, 0, b"big");
        // Default `lazyfree-lazy-user-del yes`: DEL frees on the bio thread.
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(server.del(0, &args(&[b"DEL", b"big"])), integer(1));
        assert!(server.store.db(0).unwrap().get(b"big").is_none());
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        wait_freed(freed0, 1);
        // `no`: DEL frees on the executor.
        big_list(&mut server, 0, b"big");
        set_config(&mut server, b"lazyfree-lazy-user-del", b"no");
        let sync0 = keyspace::lazyfree::sync_freed();
        assert_eq!(server.del(0, &args(&[b"DEL", b"big"])), integer(1));
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 1);
        // UNLINK is always async, even with `user-del no`.
        big_list(&mut server, 0, b"big");
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(server.del(0, &args(&[b"UNLINK", b"big"])), integer(1));
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        wait_freed(freed0, 1);
        // Small values stay synchronous whatever the switches say.
        server.store.db(0).unwrap().set(b"s", b"v", None);
        let sync0 = keyspace::lazyfree::sync_freed();
        assert_eq!(server.del(0, &args(&[b"UNLINK", b"s"])), integer(1));
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 1);
    }

    #[test]
    fn overwrite_routing_follows_server_del() {
        let _serial = serial();
        let mut server = Server::new();
        big_list(&mut server, 0, b"big");
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(
            server.set(0, &args(&[b"SET", b"big", b"small"])),
            simple(b"OK")
        );
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        wait_freed(freed0, 1);
        // `server-del no`: the overwrite frees on the executor.
        assert_eq!(server.del(0, &args(&[b"DEL", b"big"])), integer(1));
        big_list(&mut server, 0, b"big");
        set_config(&mut server, b"lazyfree-lazy-server-del", b"no");
        let sync0 = keyspace::lazyfree::sync_freed();
        assert_eq!(
            server.set(0, &args(&[b"SET", b"big", b"small"])),
            simple(b"OK")
        );
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 1);
    }

    #[test]
    fn expire_routing_follows_lazy_expire() {
        let _serial = serial();
        let mut server = Server::new();
        server.now_ms = unix_ms();
        big_list(&mut server, 0, b"big");
        server
            .store
            .db(0)
            .unwrap()
            .set_expire(b"big", Some(server.now_ms - 1));
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        // Lazy expiry through a read (GET) with the default `lazyfree-lazy-expire yes`.
        assert_eq!(server.get(0, &args(&[b"GET", b"big"])), null());
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        wait_freed(freed0, 1);
        // `expire no`: the same lazy expiry frees on the executor.
        big_list(&mut server, 0, b"big");
        server
            .store
            .db(0)
            .unwrap()
            .set_expire(b"big", Some(server.now_ms - 1));
        set_config(&mut server, b"lazyfree-lazy-expire", b"no");
        let sync0 = keyspace::lazyfree::sync_freed();
        assert_eq!(server.get(0, &args(&[b"GET", b"big"])), null());
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 1);
    }

    #[test]
    fn flush_routing_follows_user_flush_and_explicit_option() {
        let _serial = serial();
        let mut server = Server::new();
        // Default (`user-flush yes`): FLUSHALL with no option is async.
        big_list(&mut server, 0, b"a");
        server.store.db(1).unwrap().set(b"b", b"v", None);
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(
            server.flush(0, "flushall", &args(&[b"FLUSHALL"])),
            simple(b"OK")
        );
        assert_eq!(server.store.db(0).unwrap().len(), 0);
        assert_eq!(server.store.db(1).unwrap().len(), 0);
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        wait_freed(freed0, 2);
        // SYNC is sync whatever the config says.
        big_list(&mut server, 0, b"a");
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(
            server.flush(0, "flushall", &args(&[b"FLUSHALL", b"SYNC"])),
            simple(b"OK")
        );
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 1);
        assert_eq!(keyspace::lazyfree::freed(), freed0);
        // `user-flush no`: the default is sync, ASYNC still async. FLUSHDB too.
        set_config(&mut server, b"lazyfree-lazy-user-flush", b"no");
        big_list(&mut server, 0, b"a");
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(
            server.flush(0, "flushdb", &args(&[b"FLUSHDB"])),
            simple(b"OK")
        );
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 1);
        assert_eq!(keyspace::lazyfree::freed(), freed0);
        big_list(&mut server, 0, b"a");
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(
            server.flush(0, "flushdb", &args(&[b"FLUSHDB", b"ASYNC"])),
            simple(b"OK")
        );
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        wait_freed(freed0, 1);
    }

    // Requirement: with a size-class allocator the server's global allocator is
    // alloc-acct's `AccountedAllocator`, so `used_memory` counts the pending free until
    // the bio thread releases it, then drops. (Without jemalloc/mimalloc there is no
    // accounting; the freed counter is the observable there.)
    #[cfg(any(feature = "jemalloc", feature = "mimalloc"))]
    #[test]
    fn lazyfree_used_memory_drops_after_bio_free() {
        let _serial = serial();
        let mut server = Server::new();
        big_list(&mut server, 0, b"big");
        let used0 = alloc_acct::used_bytes();
        assert!(used0 > 600_000, "the list must be accounted, got {used0}");
        assert_eq!(server.del(0, &args(&[b"DEL", b"big"])), integer(1));
        drain_bio();
        wait_freed(keyspace::lazyfree::freed().saturating_sub(1), 1);
        assert!(
            alloc_acct::used_bytes() + 400_000 < used0,
            "used_memory must drop once the bio thread frees the ~630 KiB list"
        );
    }

    #[test]
    fn info_reports_pending_and_freed_and_resetstat_clears() {
        let _serial = serial();
        let mut server = Server::new();
        // The freed count is cumulative and process-global: reset it first.
        assert_eq!(
            server.config(&args(&[b"CONFIG", b"RESETSTAT"])),
            simple(b"OK")
        );
        big_list(&mut server, 0, b"big");
        let (sync0, freed0) = (
            keyspace::lazyfree::sync_freed(),
            keyspace::lazyfree::freed(),
        );
        assert_eq!(server.del(0, &args(&[b"UNLINK", b"big"])), integer(1));
        assert_eq!(keyspace::lazyfree::sync_freed() - sync0, 0);
        drain_bio();
        // Poll the counter (the worker bumps it after settling `pending`).
        wait_freed(freed0, 1);
        assert_eq!(
            info_field(&mut server, b"memory", "lazyfree_pending_objects"),
            "0"
        );
        assert_eq!(info_field(&mut server, b"memory", "lazyfreed_objects"), "1");
        assert_eq!(
            server.config(&args(&[b"CONFIG", b"RESETSTAT"])),
            simple(b"OK")
        );
        assert_eq!(info_field(&mut server, b"memory", "lazyfreed_objects"), "0");
    }
}

#[cfg(test)]
mod lua_1a_tests {
    use super::*;
    use crate::command_flags::{CMD_WRITE, COMMAND_FLAGS};
    use crate::command_table::{COMMAND_ARITY, COMMAND_NAMES};

    fn args(parts: &[&[u8]]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.to_vec()).collect()
    }

    fn test_client(id: u64, local: bool) -> Client {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (_accepted, _) = listener.accept().unwrap();
        Client {
            socket: Some(socket),
            decoder: Decoder::default(),
            db: 0,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id,
            name: None,
            connected_at: 0,
            last_interaction: 0,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: "",
            replica: false,
            close_after_reply: false,
            transaction: None,
            transaction_dirty: false,
            multi_state: false,
            mstate_flags: 0,
            is_local: local,
            blocking: crate::blocked::ClientBlocking::with_token(id as usize),
        }
    }

    /// Drive one command through a client registered in `server.clients`.
    fn run(server: &mut Server, id: usize, parts: &[&[u8]]) -> Vec<u8> {
        let mut client = server.clients.remove(&id).expect("test client");
        let out = server.process_command(&mut client, Command(args(parts)));
        server.clients.insert(id, client);
        out
    }

    fn register(server: &mut Server, id: usize, local: bool) {
        server.clients.insert(id, test_client(id as u64, local));
    }

    // ROUTED = the dispatch bases (COMMAND_NAMES plus DEBUG) and their subcommands.
    #[test]
    fn routed_matches_dispatch_for_every_table_entry() {
        for (full, base, _, _) in COMMAND_FLAGS {
            let routed_base = *base == "debug" || COMMAND_NAMES.contains(base);
            let expected = routed_base && (*full == *base || full.starts_with(&format!("{base}|")));
            assert_eq!(
                lookup_routed(full.as_bytes()).is_some(),
                expected,
                "ROUTED for {full}"
            );
        }
        // Dispatch bases route; the scripting verbs and the unrouted types do not.
        for base in COMMAND_NAMES.iter().chain(std::iter::once(&"debug")) {
            assert!(lookup_routed(base.as_bytes()).is_some());
        }
        for known_unrouted in [
            "eval",
            "evalsha",
            "eval_ro",
            "evalsha_ro",
            "script",
            "zadd",
            "cluster",
            "subscribe",
            "acl",
            "xadd",
            "sort_ro",
            "wait",
        ] {
            assert!(
                lookup_routed(known_unrouted.as_bytes()).is_none(),
                "{known_unrouted} must not route"
            );
            let mut server = Server::new();
            let mut client = test_client(1, true);
            let reply = server.process_command(
                &mut client,
                Command(args(&[known_unrouted.as_bytes(), b"x"])),
            );
            assert!(
                reply.starts_with(b"-ERR unknown command"),
                "{known_unrouted}: {reply:?}"
            );
        }
    }

    // M3: iterate the dispatcher's own table, so a routed command missing
    // from the generated table cannot slip through with flags = 0.
    #[test]
    fn write_flag_matches_is_write_for_every_routed_command() {
        use crate::command_flags::lookup_valkey;
        for (full, arity) in COMMAND_ARITY {
            let Some((_, valkey_arity, flags)) = lookup_valkey(full.as_bytes()) else {
                panic!("routed command {full} missing from the generated table");
            };
            let info = lookup_routed(full.as_bytes()).expect("routed");
            assert_eq!((flags & CMD_WRITE) != 0, info.is_write, "WRITE for {full}");
            assert_eq!(valkey_arity, info.arity, "arity for {full}");
            assert_eq!(*arity, info.arity, "COMMAND_ARITY for {full}");
        }
        // Reverse check: every generated entry that routes agrees too.
        for (full, _, arity, flags) in COMMAND_FLAGS {
            let Some(info) = lookup_routed(full.as_bytes()) else {
                continue;
            };
            assert_eq!((*flags & CMD_WRITE) != 0, info.is_write, "WRITE for {full}");
            assert_eq!(*arity, info.arity, "arity for {full}");
        }
    }

    /// ADR-0010 (c) 4b: `eventloop_duration_cmd_sum` counts top-level command
    /// execution time (Valkey `durationAddSample(EL_DURATION_TYPE_CMD)`).
    /// Guard-removed (the `record_command_duration` call in `call`), the sum
    /// stays at its pre-command value.
    #[test]
    fn command_execution_records_eventloop_duration() {
        let mut server = Server::new();
        server
            .config
            .insert(b"enable-debug-command".to_vec(), b"local".to_vec());
        let mut client = test_client(1, true);
        let before = server.eventloop_duration_cmd_sum_us;
        let sleep = &[
            b"DEBUG".as_slice(),
            b"SLEEP".as_slice(),
            b"0.005".as_slice(),
        ];
        assert_eq!(
            server.process_command(&mut client, Command(args(sleep))),
            simple(b"OK")
        );
        assert!(
            server.eventloop_duration_cmd_sum_us >= before + 4_000,
            "a 5 ms command adds about 5000 us: before={before} after={}",
            server.eventloop_duration_cmd_sum_us
        );
    }

    /// ADR-0010 (c) 4b: a blocked command still samples
    /// `eventloop_duration_cmd_sum` once at its first call, exactly as Valkey
    /// samples `EL_DURATION_TYPE_CMD` before returning for a blocked client.
    /// Guard-removed (the blocked branch's `record_command_duration`), the sum
    /// stays at its pre-command value.
    #[test]
    fn blocked_command_contributes_to_eventloop_duration() {
        let mut server = Server::new();
        let mut client = test_client(1, true);
        let before = server.eventloop_duration_cmd_sum_us;
        let mut command = vec![b"BLPOP".to_vec()];
        for i in 0..64 {
            command.push(format!("k{i:03}").into_bytes());
        }
        command.push(b"0".to_vec());
        let reply = server.process_command(&mut client, Command(command));
        assert!(
            reply.is_empty(),
            "a blocked BLPOP sends no reply: {reply:?}"
        );
        assert!(
            client.blocking.state.is_some(),
            "BLPOP on empty keys blocks the client"
        );
        assert!(
            server.eventloop_duration_cmd_sum_us > before,
            "a blocked command adds its first-call duration: before={before} after={}",
            server.eventloop_duration_cmd_sum_us
        );
    }

    // caller_local is read at the top of process_command: the DEBUG protection
    // follows the client of the current command, not the previous one.
    #[test]
    fn debug_protection_follows_each_client() {
        let mut server = Server::new();
        server
            .config
            .insert(b"enable-debug-command".to_vec(), b"local".to_vec());
        let mut local = test_client(1, true);
        let mut remote = test_client(2, false);
        let sleep = &[b"DEBUG".as_slice(), b"SLEEP".as_slice(), b"0".as_slice()];
        assert_eq!(
            server.process_command(&mut local, Command(args(sleep))),
            simple(b"OK")
        );
        let denied = server.process_command(&mut remote, Command(args(sleep)));
        assert!(denied.starts_with(b"-ERR DEBUG command not allowed"));
        assert_eq!(
            server.process_command(&mut local, Command(args(sleep))),
            simple(b"OK")
        );
    }

    // MULTI; SELECT 1; SET k v; EXEC propagates the whole unit with the SELECT.
    #[test]
    fn multi_select_set_exec_propagates() {
        let mut server = Server::new();
        let mut client = test_client(1, true);
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"MULTI"]))),
            simple(b"OK")
        );
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"SELECT", b"1"]))),
            simple(b"QUEUED")
        );
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"SET", b"k", b"v"]))),
            simple(b"QUEUED")
        );
        assert_eq!(
            server.process_command(&mut client, Command(args(&[b"EXEC"]))),
            b"*2\r\n+OK\r\n+OK\r\n"
        );
        assert_eq!(server.store.db(1).unwrap().get(b"k"), Some(b"v".to_vec()));
        assert_eq!(
            server.propagated,
            vec![
                args(&[b"MULTI"]),
                args(&[b"SELECT", b"1"]),
                args(&[b"SET", b"k", b"v"]),
                args(&[b"EXEC"]),
            ]
        );
    }

    // The declared 1a deltas: with a queued WRITE under CLIENT PAUSE WRITE,
    // EXEC is postponed instead of running. That covers M8
    // (MULTI; FUNCTION FLUSH; EXEC) and its widening (H2): every FUNCTION
    // write subcommand (FLUSH, LOAD, DELETE, RESTORE) postpones, like Valkey.
    #[test]
    fn m8_h2_exec_postponed_under_write_pause_with_queued_function_writes() {
        // (subcommand argv, expected EXEC element after the unpause)
        let f = b"FUNCTION".as_slice();
        for (argv, element) in [
            (vec![f, b"FLUSH".as_slice()], b"+OK\r\n".as_slice()),
            (
                vec![f, b"LOAD".as_slice(), b"code".as_slice()],
                b"-ERR unknown subcommand 'LOAD'. Try FUNCTION HELP.\r\n".as_slice(),
            ),
            (
                vec![f, b"DELETE".as_slice(), b"lib".as_slice()],
                b"-ERR unknown subcommand 'DELETE'. Try FUNCTION HELP.\r\n".as_slice(),
            ),
            (
                vec![f, b"RESTORE".as_slice(), b"dump".as_slice()],
                b"-ERR unknown subcommand 'RESTORE'. Try FUNCTION HELP.\r\n".as_slice(),
            ),
        ] {
            let mut server = Server::new();
            server.update_cached_time();
            register(&mut server, 7, true);
            register(&mut server, 8, true);
            assert_eq!(run(&mut server, 7, &[b"MULTI"]), simple(b"OK"));
            assert_eq!(run(&mut server, 7, &argv), simple(b"QUEUED"));
            {
                let client = server.clients.get(&7).unwrap();
                assert_ne!(client.mstate_flags & CMD_WRITE, 0, "{argv:?}");
            }
            // The pause comes from outside the MULTI: CLIENT PAUSE inside MULTI queues.
            assert_eq!(
                run(&mut server, 8, &[b"CLIENT", b"PAUSE", b"100000", b"WRITE"]),
                simple(b"OK")
            );
            assert!(run(&mut server, 7, &[b"EXEC"]).is_empty(), "{argv:?}");
            {
                let client = server.clients.get(&7).unwrap();
                assert!(
                    client
                        .blocking
                        .state
                        .as_ref()
                        .is_some_and(|s| s.is_postponed())
                );
            }
            // A MULTI with no write still runs under the write pause (negative control).
            assert_eq!(run(&mut server, 8, &[b"MULTI"]), simple(b"OK"));
            assert_eq!(run(&mut server, 8, &[b"PING"]), simple(b"QUEUED"));
            assert_eq!(run(&mut server, 8, &[b"EXEC"]), b"*1\r\n+PONG\r\n");
            // Unpausing runs the postponed EXEC to completion.
            assert_eq!(run(&mut server, 8, &[b"CLIENT", b"UNPAUSE"]), simple(b"OK"));
            let pending = server.clients.get_mut(&7).unwrap().blocking.pending.take();
            let mut client = server.clients.remove(&7).unwrap();
            let out = server.process_command(&mut client, pending.expect("postponed EXEC"));
            server.clients.insert(7, client);
            let mut expected = b"*1\r\n".to_vec();
            expected.extend_from_slice(element);
            assert_eq!(out, expected, "{argv:?}");
        }
    }

    // Delta #2 (M1): an EXEC after a queue-time error is not postponed by the
    // pre-error queued flags; like Valkey it fails fast with EXECABORT.
    #[test]
    fn m1_exec_after_queue_error_not_postponed_by_cleared_flags() {
        let mut server = Server::new();
        server.update_cached_time();
        register(&mut server, 7, true);
        register(&mut server, 8, true);
        assert_eq!(run(&mut server, 7, &[b"MULTI"]), simple(b"OK"));
        assert_eq!(
            run(&mut server, 7, &[b"SET", b"k", b"v"]),
            simple(b"QUEUED")
        );
        assert!(run(&mut server, 7, &[b"BOGUSCMD"])[..].starts_with(b"-ERR unknown command"));
        {
            let client = server.clients.get(&7).unwrap();
            assert!(client.transaction_dirty);
            assert_eq!(client.mstate_flags, 0);
            assert!(client.transaction.as_ref().is_some_and(Vec::is_empty));
        }
        assert_eq!(
            run(&mut server, 8, &[b"CLIENT", b"PAUSE", b"100000", b"WRITE"]),
            simple(b"OK")
        );
        let out = run(&mut server, 7, &[b"EXEC"]);
        assert!(
            out[..].starts_with(b"-EXECABORT Transaction discarded because of previous errors."),
            "{out:?}"
        );
        assert!(run(&mut server, 8, &[b"CLIENT", b"UNPAUSE"]) == simple(b"OK"));
    }

    // M-1: flagTransaction resets the MULTI state (count = 0), so CLIENT
    // LIST shows multi=0 after a queue-time error. A CAS-dirty transaction
    // keeps what was queued before the touch, so it shows that count.
    #[test]
    fn m1_client_list_multi_cleared_by_queue_error_kept_by_cas_dirty() {
        let mut server = Server::new();
        server.update_cached_time();
        register(&mut server, 7, true);
        register(&mut server, 8, true);
        assert_eq!(run(&mut server, 7, &[b"MULTI"]), simple(b"OK"));
        assert_eq!(
            run(&mut server, 7, &[b"SET", b"k", b"v"]),
            simple(b"QUEUED")
        );
        assert!(run(&mut server, 7, &[b"BOGUSCMD"])[..].starts_with(b"-ERR unknown command"));
        {
            let client = server.clients.get(&7).unwrap();
            assert!(client.transaction_dirty);
            assert!(client.transaction.as_ref().is_some_and(Vec::is_empty));
        }
        let raw = run(&mut server, 8, &[b"CLIENT", b"LIST"]);
        let line = String::from_utf8_lossy(&raw)
            .lines()
            .find(|l| l.contains("id=7 "))
            .expect("client 7 listed")
            .to_owned();
        assert!(line.contains("multi=0 "), "{line}");
        assert_eq!(run(&mut server, 7, &[b"DISCARD"]), simple(b"OK"));
        assert_eq!(run(&mut server, 7, &[b"WATCH", b"k"]), simple(b"OK"));
        assert_eq!(run(&mut server, 7, &[b"MULTI"]), simple(b"OK"));
        assert_eq!(
            run(&mut server, 7, &[b"SET", b"x", b"v"]),
            simple(b"QUEUED")
        );
        assert_eq!(run(&mut server, 8, &[b"SET", b"k", b"v2"]), simple(b"OK"));
        assert!(server.watch_dirty_flag(server.clients.get(&7).unwrap()));
        {
            let client = server.clients.get(&7).unwrap();
            assert_eq!(client.transaction.as_ref().map(Vec::len), Some(1));
        }
        let raw = run(&mut server, 8, &[b"CLIENT", b"LIST"]);
        let line = String::from_utf8_lossy(&raw)
            .lines()
            .find(|l| l.contains("id=7 "))
            .expect("client 7 listed")
            .to_owned();
        assert!(line.contains("multi=1 "), "{line}");
        assert_eq!(run(&mut server, 7, &[b"EXEC"]), b"*-1\r\n".to_vec());
    }

    // Delta #2 (H-2): a CAS-dirty transaction drops queued commands like
    // Valkey's queueMultiCommand (dirty_cas), so no WRITE accumulates and a
    // later EXEC is not postponed by the dropped write.
    #[test]
    fn h2_cas_dirty_transaction_drops_queued_writes() {
        let mut server = Server::new();
        server.update_cached_time();
        register(&mut server, 7, true);
        register(&mut server, 8, true);
        assert_eq!(run(&mut server, 7, &[b"WATCH", b"k"]), simple(b"OK"));
        assert_eq!(run(&mut server, 8, &[b"SET", b"k", b"v"]), simple(b"OK"));
        assert!(server.watch_dirty_flag(server.clients.get(&7).unwrap()));
        assert_eq!(run(&mut server, 7, &[b"MULTI"]), simple(b"OK"));
        assert_eq!(
            run(&mut server, 7, &[b"SET", b"x", b"v"]),
            simple(b"QUEUED")
        );
        {
            let client = server.clients.get(&7).unwrap();
            assert_eq!(client.mstate_flags, 0);
            assert!(client.transaction.as_ref().is_some_and(Vec::is_empty));
        }
        assert_eq!(
            run(&mut server, 8, &[b"CLIENT", b"PAUSE", b"100000", b"WRITE"]),
            simple(b"OK")
        );
        // No WRITE accumulated, so EXEC runs now and reports the dirty CAS.
        assert_eq!(run(&mut server, 7, &[b"EXEC"]), b"*-1\r\n".to_vec());
        assert!(run(&mut server, 8, &[b"CLIENT", b"UNPAUSE"]) == simple(b"OK"));
    }

    // M-3: `call` restores propagation_db/no_touch on return (the ADR §2.1
    // save and restore behaviour), so a queued SELECT or CLIENT NO-TOUCH does
    // not leak mid-command globals past EXEC. Pinned as intentional: the next
    // top-level process_command resets both, and finish_execution_unit reads
    // the already-captured pending state, so this is unobservable today.
    #[test]
    fn m3_exec_restores_propagation_db_and_no_touch() {
        let mut server = Server::new();
        server.update_cached_time();
        register(&mut server, 7, true);
        assert_eq!(run(&mut server, 7, &[b"MULTI"]), simple(b"OK"));
        assert_eq!(run(&mut server, 7, &[b"SELECT", b"1"]), simple(b"QUEUED"));
        assert_eq!(
            run(&mut server, 7, &[b"CLIENT", b"NO-TOUCH", b"ON"]),
            simple(b"QUEUED")
        );
        assert_eq!(
            run(&mut server, 7, &[b"EXEC"]),
            b"*2\r\n+OK\r\n+OK\r\n".to_vec()
        );
        // The queued commands took effect on the client, but the globals
        // hold the EXEC-entry values: EXEC itself runs inside `call`, whose
        // epilogue restores what EXEC's process_command entry set (db 0,
        // no_touch off) over whatever the queued commands left. That is the
        // ADR §2.1 save/restore behaviour, pinned here as intentional.
        assert_eq!(server.propagation_db, 0);
        assert!(!keyspace::no_touch());
        let client = server.clients.get(&7).unwrap();
        assert_eq!(client.db, 1);
        assert!(client.blocking.no_touch);
        // A write through the re-selected, NO-TOUCH client still works after
        // EXEC, and the next top-level command sets the globals afresh.
        assert_eq!(run(&mut server, 7, &[b"SET", b"k", b"v"]), simple(b"OK"));
        assert_eq!(server.propagation_db, 1);
    }
}

#[cfg(test)]
mod debug_sleep_overflow_tests {
    use super::*;

    /// L6: a huge DEBUG SLEEP must not panic in `Instant::now() + Duration`
    /// (the 9.2e18 < s < 1.8e19 window) or in `Duration::from_secs_f64`
    /// (above ~1.8e19). An unrepresentable sleep returns OK immediately.
    #[test]
    fn debug_sleep_with_an_unrepresentable_duration_returns_ok_instead_of_panicking() {
        let mut server = Server::new();
        // Both exceed Duration::MAX (~1.8e19 s), so they are unrepresentable on
        // every platform. 1e19 s fits a Windows `Instant` (u64 seconds) but not a
        // Linux one (i64 seconds): with it the Windows run slept for hours.
        for text in ["1e20", "1e300"] {
            let reply = server.debug(
                0,
                &[
                    b"DEBUG".to_vec(),
                    b"SLEEP".to_vec(),
                    text.as_bytes().to_vec(),
                ],
            );
            assert_eq!(
                reply,
                b"+OK\r\n".to_vec(),
                "DEBUG SLEEP {text} must not panic"
            );
        }
    }
}
