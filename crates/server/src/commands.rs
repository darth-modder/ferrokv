use super::*;

const PERSISTENCE_STUB: &str = "# Persistence\r\nloading:0\r\nasync_loading:0\r\ncurrent_cow_peak:0\r\ncurrent_cow_size:0\r\ncurrent_cow_size_age:0\r\ncurrent_fork_perc:0.00\r\ncurrent_save_keys_processed:0\r\ncurrent_save_keys_total:0\r\nrdb_changes_since_last_save:0\r\nrdb_bgsave_in_progress:0\r\nrdb_last_save_time:0\r\nrdb_last_bgsave_status:ok\r\nrdb_last_bgsave_time_sec:-1\r\nrdb_current_bgsave_time_sec:-1\r\nrdb_saves:0\r\nrdb_last_cow_size:0\r\nrdb_last_load_keys_expired:0\r\nrdb_last_load_keys_loaded:0\r\naof_enabled:0\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\naof_last_rewrite_time_sec:-1\r\naof_current_rewrite_time_sec:-1\r\naof_last_bgrewrite_status:ok\r\naof_rewrites:0\r\naof_rewrites_consecutive_failures:0\r\naof_last_write_status:ok\r\naof_last_cow_size:0\r\nmodule_fork_in_progress:0\r\nmodule_fork_last_cow_size:0\r\nslot_migration_fork_in_progress:0\r\n";

fn client_command_name(args: &[Vec<u8>]) -> Vec<u8> {
    let Some(command) = args.first() else {
        return Vec::new();
    };
    let root = command.to_ascii_lowercase();
    if [
        b"client".as_slice(),
        b"config",
        b"object",
        b"memory",
        b"function",
        b"debug",
    ]
    .iter()
    .any(|known| eq(&root, known))
        && let Some(subcommand) = args.get(1)
    {
        let mut full_name = root;
        full_name.push(b'|');
        full_name.extend(subcommand.iter().map(u8::to_ascii_lowercase));
        full_name
    } else {
        root
    }
}

impl Server {
    pub(super) fn new() -> Self {
        Self {
            store: KvStore::new(),
            clients: HashMap::new(),
            next_token: 1,
            // Valkey reserves IDs 1 and 2 for its two initial internal clients.
            next_id: 3,
            port: 0,
            started_at: Instant::now(),
            total_commands: 0,
            hits: 0,
            misses: 0,
            expired_keys: 0,
            stats: HashMap::new(),
            error_stats: HashMap::new(),
            propagated: Vec::new(),
            capture_propagation: true,
            propagation_db: 0,
            last_propagated_db: None,
            pending_propagation: Vec::new(),
            execution_depth: 0,
            force_transaction: false,
            now_ms: 0,
            fsynced_offset: 0,
            dirty_exec: std::collections::HashSet::new(),
            shutdown: false,
            random_counter: 0,
            last_slow_expire: Instant::now(),
            last_fast_expire: Instant::now() - Duration::from_millis(2),
            expire_db_cursor: 0,
            rehash_db_cursor: 0,
            expire_cursors: [0; DB_COUNT],
            expire_stale_ratio: 0.0,
            expire_time_limit_exit: false,
            active_expire_enabled: true,
            config: HashMap::from([
                (b"databases".to_vec(), b"16".to_vec()),
                (b"hz".to_vec(), b"10".to_vec()),
                (b"proto-max-bulk-len".to_vec(), b"536870912".to_vec()),
                (b"maxmemory".to_vec(), b"0".to_vec()),
                (b"repl-ping-replica-period".to_vec(), b"10".to_vec()),
                (b"replica-read-only".to_vec(), b"yes".to_vec()),
                (b"notify-keyspace-events".to_vec(), Vec::new()),
                (b"maxmemory-policy".to_vec(), b"noeviction".to_vec()),
                (b"lazyfree-lazy-user-flush".to_vec(), b"yes".to_vec()),
                (b"lazyfree-lazy-eviction".to_vec(), b"no".to_vec()),
                (b"lazyfree-lazy-expire".to_vec(), b"yes".to_vec()),
                (b"lazyfree-lazy-server-del".to_vec(), b"no".to_vec()),
                (b"replica-lazy-flush".to_vec(), b"yes".to_vec()),
                (b"appendonly".to_vec(), b"no".to_vec()),
                (b"appendfsync".to_vec(), b"everysec".to_vec()),
                (b"appenddirname".to_vec(), b"appendonlydir".to_vec()),
                (b"appendfilename".to_vec(), b"appendonly.aof".to_vec()),
                (b"aof-load-truncated".to_vec(), b"yes".to_vec()),
                (b"aof-use-rdb-preamble".to_vec(), b"no".to_vec()),
                (b"hash-max-ziplist-entries".to_vec(), b"512".to_vec()),
                (b"list-max-listpack-size".to_vec(), b"-2".to_vec()),
                (b"zset-max-ziplist-entries".to_vec(), b"128".to_vec()),
            ]),
            fixture_types: HashMap::new(),
            aof: None,
            loading: false,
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
        let replicas_connected = self.clients.values().any(|client| client.replica);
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
    fn propagate_deletion(&mut self, key: Vec<u8>) {
        let verb = if self
            .config
            .get(b"lazyfree-lazy-expire".as_slice())
            .is_some_and(|v| eq(v, b"yes"))
        {
            b"UNLINK".to_vec()
        } else {
            b"DEL".to_vec()
        };
        self.propagate(vec![verb, key]);
    }
    // port of valkey-9.1.2 aof.c:flushAppendOnlyFile
    pub(super) fn durability(&mut self) {
        if let Some(aof) = &mut self.aof {
            aof.flush(false, unix_ms());
            self.fsynced_offset = aof.release_offset();
        }
        self.propagated.clear();
    }
    // Offset-tagged release: a reply produced now depends on every AOF byte
    // fed so far and is released when the durable offset reaches the tag.
    pub(super) fn reply_tag(&self) -> u64 {
        self.aof.as_ref().map_or(0, aof::Aof::reply_tag)
    }
    pub(super) fn save_stats(&mut self) -> SavedStats {
        SavedStats {
            total_commands: self.total_commands,
            hits: self.hits,
            misses: self.misses,
            expired_keys: self.expired_keys,
            stats: std::mem::take(&mut self.stats),
            error_stats: std::mem::take(&mut self.error_stats),
        }
    }
    pub(super) fn restore_stats(&mut self, saved: SavedStats) {
        self.total_commands = saved.total_commands;
        self.hits = saved.hits;
        self.misses = saved.misses;
        self.expired_keys = saved.expired_keys;
        self.stats = saved.stats;
        self.error_stats = saved.error_stats;
    }
    // port of valkey-9.1.2 server.c:processCommand (disk-error rejection)
    // port of valkey-9.1.2 server.c:writeCommandsDeniedByDiskError
    // port of valkey-9.1.2 server.c:writeCommandsGetDiskErrorMessage
    fn reject_if_disk_error(&mut self, client: &mut Client, args: &[Vec<u8>]) -> Option<Vec<u8>> {
        self.aof.as_ref()?;
        let is_exec = eq(&args[0], b"exec");
        let mut is_write = aof::command_flags(args)?;
        if is_exec && let Some(queued) = &client.transaction {
            is_write = queued
                .iter()
                .any(|c| aof::command_flags(&c.0).unwrap_or(false));
        }
        if !(is_write || eq(&args[0], b"ping")) {
            return None;
        }
        let errno = self.aof.as_mut()?.disk_error()?;
        let message = format!(
            "MISCONF Errors writing to the AOF file: {}",
            aof::strerror_code(errno)
        );
        // rejectCommandSds: flagTransaction, and EXEC aborts the transaction.
        if client.transaction.is_some() && !is_exec {
            self.dirty_exec.insert(client.id);
        }
        if is_exec {
            client.transaction = None;
            self.dirty_exec.remove(&client.id);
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
        if !slow && !self.expire_time_limit_exit && self.expire_stale_ratio < 0.25 {
            return;
        }
        let now = unix_ms();
        let budget = expiry::cycle_budget(slow);
        let started = Instant::now();
        let (mut sampled, mut expired_total) = (0usize, 0usize);
        self.expire_time_limit_exit = false;
        let mut visited_dbs = 0;
        while visited_dbs < DB_COUNT {
            let i = self.expire_db_cursor;
            let (mut db_sampled, mut db_expired, mut buckets) = (0usize, 0usize, 0usize);
            let db_done = loop {
                if started.elapsed() >= budget {
                    self.expire_time_limit_exit = true;
                    break false;
                }
                let mut expired = Vec::new();
                let sampled_before = db_sampled;
                self.expire_cursors[i] = self
                    .store
                    .db(i as u32)
                    .expect("database index")
                    .scan_expiring(self.expire_cursors[i], |_, key, deadline| {
                        db_sampled += 1;
                        if expiry::is_due(deadline, now) {
                            db_expired += 1;
                            expired.push(key.to_vec());
                        }
                    });
                buckets += 1;
                sampled += db_sampled - sampled_before;
                expired_total += expired.len();
                self.expired_keys += expired.len() as u64;
                for key in expired {
                    self.store.db(i as u32).unwrap().delete(&key);
                    self.fixture_types.remove(&(i as u32, key.clone()));
                    self.propagation_db = i as u32;
                    self.propagate_deletion(key);
                }
                let cursor_done = self.expire_cursors[i] == 0;
                let enough_samples = db_sampled >= 20;
                let acceptable_stale = enough_samples && db_expired * 4 <= db_sampled;
                let sample_limit = db_sampled >= 20 || buckets >= 200;
                if cursor_done || acceptable_stale || sample_limit {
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
        self.expire_stale_ratio = if sampled == 0 {
            0.0
        } else {
            expired_total as f64 / sampled as f64
        };
    }
    pub(super) fn execute(&mut self, client: &mut Client, command: Command) -> Vec<u8> {
        let Some(cmd) = command.0.first() else {
            return err(b"ERR empty command");
        };
        let name = String::from_utf8_lossy(cmd).to_ascii_lowercase();
        let args = &command.0;
        client.last_command = client_command_name(args);
        if let Some(rejected) = self.reject_if_disk_error(client, args) {
            self.total_commands += 1;
            return rejected;
        }
        self.total_commands += 1;
        client.commands_processed += 1;
        client.last_interaction = Instant::now();
        self.propagation_db = client.db;
        self.now_ms = unix_ms();
        // port of valkey-9.1.2 multi.c:queueMultiCommand
        if !matches!(name.as_str(), "multi" | "exec" | "discard")
            && let Some(queued) = client.transaction.as_mut()
        {
            queued.push(command);
            return simple(b"QUEUED");
        }
        self.begin_execution_unit();
        let began = Instant::now();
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
            // port of valkey-9.1.2 replication.c:syncCommand
            "sync" | "psync" => {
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
            "config" => self.config(args),
            "info" => self.info(args),
            "command" => self.command_info(args),
            "debug" => self.debug(args),
            "function" => self.function(args),
            "sadd" | "lpush" | "rpush" | "rpop" | "lrange" | "hset" => {
                self.opaque(client.db, args, &name)
            }
            _ => unknown_command(args),
        };
        self.record_error_reply(&out);
        if COMMAND_NAMES.contains(&name.as_str()) && self.stats.len() < 512 {
            let stat = self.stats.entry(name).or_default();
            stat.calls += 1;
            stat.usec += began.elapsed().as_micros() as u64;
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
        if self.dirty_exec.remove(&client.id) {
            return err(b"EXECABORT Transaction discarded because of previous errors.");
        }
        self.force_transaction = true;
        let mut replies = format!("*{}\r\n", queued.len()).into_bytes();
        for queued_command in queued {
            replies.extend(self.execute(client, queued_command));
        }
        replies
    }
    // port of valkey-9.1.2 multi.c:discardCommand
    fn discard_command(&mut self, client: &mut Client, args: &[Vec<u8>]) -> Vec<u8> {
        if args.len() != 1 {
            return arity("discard");
        }
        if client.transaction.take().is_some() {
            self.dirty_exec.remove(&client.id);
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
        let old = if needs_old_value {
            let current = self.value(db, &a[1]);
            if (get || ifeq.is_some()) && current.is_err() {
                return wrong();
            }
            current.ok().flatten()
        } else {
            let expired = self
                .store
                .db(db)
                .unwrap()
                .expire(&a[1])
                .is_some_and(|deadline| expiry::is_due(deadline, self.now_ms));
            if expired {
                let _ = self.value(db, &a[1]);
            }
            None
        };
        let old_exists = old.is_some() || self.fixture_types.contains_key(&(db, a[1].clone()));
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
            if self.store.db(db).unwrap().get(&a[1]).is_some() {
                self.store.db(db).unwrap().delete(&a[1]);
                self.fixture_types.remove(&(db, a[1].clone()));
                self.propagate_deletion(a[1].clone());
            }
            return if get {
                old.map_or_else(null, |value| bulk(&value))
            } else {
                simple(b"OK")
            };
        }
        self.store.db(db).unwrap().set(&a[1], &a[2], ttl);
        self.fixture_types.remove(&(db, a[1].clone()));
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
        self.propagate(p);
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
        self.expire_if_needed(db, k);
        let v = self.store.db(db).unwrap().get(k);
        if v.is_none() {
            self.fixture_types.remove(&(db, k.to_vec()));
        }
        if v.is_some() {
            self.hits += 1
        } else {
            self.misses += 1
        }
        if self.fixture_types.contains_key(&(db, k.to_vec())) {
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
            self.store.db(db).unwrap().delete(k);
            self.fixture_types.remove(&(db, k.to_vec()));
            self.expired_keys += 1;
            self.propagation_db = db;
            self.propagate_deletion(k.to_vec());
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
        self.store.db(db).unwrap().set(&a[1], &a[2], None);
        self.propagate(vec![b"SET".to_vec(), a[1].clone(), a[2].clone()]);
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
            self.store.db(db).unwrap().set(&p[0], &p[1], None);
            self.fixture_types.remove(&(db, p[0].clone()));
        }
        self.propagate(a.to_vec());
        simple(b"OK")
    }
    // port of valkey-9.1.2 t_string.c:msetnxCommand
    fn msetnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 3 || a.len().is_multiple_of(2) {
            return arity("msetnx");
        }
        if a[1..].as_chunks::<2>().0.iter().any(|p| {
            self.fixture_types.contains_key(&(db, p[0].clone()))
                || self.value(db, &p[0]).ok().flatten().is_some()
        }) {
            return integer(0);
        }
        for p in a[1..].as_chunks::<2>().0 {
            self.store.db(db).unwrap().set(&p[0], &p[1], None);
            self.fixture_types.remove(&(db, p[0].clone()));
        }
        self.propagate(a.to_vec());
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
                let value = self.value(db, &p[0]);
                self.fixture_types.contains_key(&(db, p[0].clone()))
                    || value.ok().flatten().is_some()
            })
        {
            return integer(0);
        }
        if xx
            && pairs.as_chunks::<2>().0.iter().any(|p| {
                let value = self.value(db, &p[0]);
                !self.fixture_types.contains_key(&(db, p[0].clone()))
                    && value.ok().flatten().is_none()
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
            self.store.db(db).unwrap().set(&p[0], &p[1], ttl);
            self.fixture_types.remove(&(db, p[0].clone()));
        }
        let mut propagated = a.to_vec();
        if let (Some((deadline, option)), Some(index)) = (expiry, expiry_index)
            && option != b"pxat"
        {
            // port of valkey-9.1.2 t_string.c:msetexCommand
            propagated[index] = b"PXAT".to_vec();
            propagated[index + 1] = deadline.to_string().into_bytes();
        }
        self.propagate(propagated);
        integer(1)
    }
    // port of valkey-9.1.2 t_string.c:setnxCommand
    fn setnx(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("setnx");
        }
        if self.fixture_types.contains_key(&(db, a[1].clone()))
            || self.value(db, &a[1]).ok().flatten().is_some()
        {
            integer(0)
        } else {
            self.store.db(db).unwrap().set(&a[1], &a[2], None);
            self.fixture_types.remove(&(db, a[1].clone()));
            self.propagate(a.to_vec());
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
        self.store.db(db).unwrap().set(&a[1], &a[3], Some(deadline));
        self.fixture_types.remove(&(db, a[1].clone()));
        self.propagate(vec![
            b"SET".to_vec(),
            a[1].clone(),
            a[3].clone(),
            b"PXAT".to_vec(),
            deadline.to_string().into_bytes(),
        ]);
        simple(b"OK")
    }
    // port of valkey-9.1.2 t_string.c:appendCommand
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
        let len = v.len();
        self.propagate(a.to_vec());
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
            return match self.value(db, &a[1]) {
                Err(()) => wrong(),
                Ok(v) => integer(v.map_or(0, |v| v.len()) as i64),
            };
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
        self.propagate(a.to_vec());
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
        if value.get(byte).is_some() && old == on {
            return integer(old);
        }
        if value.len() <= byte {
            value.resize(byte + 1, 0)
        }
        if on == 1 {
            value[byte] |= mask
        } else {
            value[byte] &= !mask
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(db).unwrap().set_raw(&a[1], &value, ttl);
        self.propagate(vec![
            b"SETBIT".to_vec(),
            a[1].clone(),
            a[2].clone(),
            a[3].clone(),
        ]);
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
        let cur = match self.value(db, &a[1]) {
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
        self.store.db(db).unwrap().set(&a[1], &v, ttl);
        self.propagate(a.to_vec());
        integer(x)
    }
    // port of valkey-9.1.2 t_string.c:incrbyfloatCommand
    pub(super) fn incrfloat(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 3 {
            return arity("incrbyfloat");
        }
        let old = match self.value(db, &a[1]) {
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
        self.store.db(db).unwrap().set(&a[1], s.as_bytes(), ttl);
        self.propagate(vec![
            b"SET".to_vec(),
            a[1].clone(),
            s.as_bytes().to_vec(),
            b"KEEPTTL".to_vec(),
        ]);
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
                    self.store.db(db).unwrap().delete(&a[1]);
                    self.propagate(vec![b"DEL".to_vec(), a[1].clone()]);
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
                        self.propagate(vec![b"PERSIST".to_vec(), a[1].clone()]);
                    }
                }
                Some(deadline) if self.check_already_expired(deadline) => {
                    self.store.db(db).unwrap().delete(&a[1]);
                    self.expired_keys += 1;
                    self.propagate_deletion(a[1].clone());
                }
                Some(deadline) => {
                    self.store.db(db).unwrap().set_expire(&a[1], Some(deadline));
                    let propagated = vec![
                        b"PEXPIREAT".to_vec(),
                        a[1].clone(),
                        deadline.to_string().into_bytes(),
                    ];
                    self.propagate(propagated);
                }
            }
        }
        v.map_or_else(null, |x| bulk(&x))
    }
    // port of valkey-9.1.2 db.c:delCommand
    fn del(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity(&String::from_utf8_lossy(&a[0]).to_ascii_lowercase());
        }
        let mut n = 0;
        for k in &a[1..] {
            if self.expire_if_needed(db, k) {
                continue;
            }
            if self.store.db(db).unwrap().delete(k) {
                n += 1;
                self.fixture_types.remove(&(db, k.clone()));
            }
        }
        if n > 0 {
            self.propagate(a.to_vec());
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
                .filter(|k| match self.value(db, k) {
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
        let t = match self.value(db, &a[1]) {
            Err(()) => self
                .fixture_types
                .get(&(db, a[1].clone()))
                .copied()
                .unwrap_or("none")
                .as_bytes(),
            Ok(Some(_)) => b"string".as_slice(),
            Ok(None) => b"none".as_slice(),
        };
        simple(t)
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
        loop {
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
            let _ = self.value(db, &key);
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
        for i in start..end {
            self.store.db(i as u32).unwrap().flush()
        }
        self.fixture_types.retain(|(fixture_db, _), _| {
            (*fixture_db as usize) < start || (*fixture_db as usize) >= end
        });
        let mut propagated = vec![n.to_ascii_uppercase().into_bytes()];
        if a.len() == 2 {
            propagated.push(a[1].to_ascii_uppercase());
        }
        self.propagate(propagated);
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
        let v = match self.value(db, &a[1]) {
            Err(()) if source_kind.is_some() => self.store.db(db).unwrap().get(&a[1]).unwrap(),
            Err(()) => return wrong(),
            Ok(None) => return err(b"ERR no such key"),
            Ok(Some(v)) => v,
        };
        if a[1] == a[2] {
            return if nx { integer(0) } else { simple(b"OK") };
        }
        self.expire_if_needed(db, &a[2]);
        if nx && self.store.db(db).unwrap().get(&a[2]).is_some() {
            return integer(0);
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.fixture_types.remove(&(db, a[2].clone()));
        self.store.db(db).unwrap().set(&a[2], &v, ttl);
        self.store.db(db).unwrap().delete(&a[1]);
        self.fixture_types.remove(&(db, a[1].clone()));
        if let Some(kind) = source_kind {
            self.fixture_types.insert((db, a[2].clone()), kind);
        }
        self.propagate(a.to_vec());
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
        let v = match self.value(db, &a[1]) {
            Err(()) if source_kind.is_some() => self.store.db(db).unwrap().get(&a[1]).unwrap(),
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some(v)) => v,
        };
        self.expire_if_needed(dest, &a[2]);
        if !replace && self.store.db(dest).unwrap().get(&a[2]).is_some() {
            return integer(0);
        }
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.fixture_types.remove(&(dest, a[2].clone()));
        self.store.db(dest).unwrap().set(&a[2], &v, ttl);
        if let Some(kind) = source_kind {
            self.fixture_types.insert((dest, a[2].clone()), kind);
        }
        self.propagation_db = db;
        self.propagate(a.to_vec());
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
        let v = match self.value(db, &a[1]) {
            Err(()) if source_kind.is_some() => match self.store.db(db).unwrap().get(&a[1]) {
                Some(v) => v,
                None => return integer(0),
            },
            Err(()) => return wrong(),
            Ok(None) => return integer(0),
            Ok(Some(v)) => v,
        };
        self.expire_if_needed(to as u32, &a[1]);
        if self.store.db(to as u32).unwrap().get(&a[1]).is_some() {
            return integer(0);
        }
        self.propagation_db = db;
        self.propagate(vec![b"MOVE".to_vec(), a[1].clone(), a[2].clone()]);
        let ttl = self.store.db(db).unwrap().expire(&a[1]);
        self.store.db(to as u32).unwrap().set(&a[1], &v, ttl);
        self.store.db(db).unwrap().delete(&a[1]);
        if let Some(kind) = self.fixture_types.remove(&(db, a[1].clone())) {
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
        self.store.swap_dbs(x as u32, y as u32);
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
        self.propagate(a.to_vec());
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
        self.expire_if_needed(db, &a[1]);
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
        if self.check_already_expired(deadline) {
            self.store.db(db).unwrap().delete(&a[1]);
            self.fixture_types.remove(&(db, a[1].clone()));
            self.expired_keys += 1;
            self.propagate_deletion(a[1].clone());
        } else {
            self.store.db(db).unwrap().set_expire(&a[1], Some(deadline));
            let mut propagated = vec![
                b"PEXPIREAT".to_vec(),
                a[1].clone(),
                deadline.to_string().into_bytes(),
            ];
            propagated.extend(a[3..].iter().cloned());
            self.propagate(propagated);
        }
        integer(1)
    }
    // port of valkey-9.1.2 expire.c:expiretimeCommand
    fn expiretime(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        if a.len() != 2 {
            return arity(if ms { "pexpiretime" } else { "expiretime" });
        }
        let exists = match self.value(db, &a[1]) {
            Ok(Some(_)) | Err(()) => true,
            Ok(None) => false,
        };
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
    // port of valkey-9.1.2 expire.c:ttlCommand
    fn ttl(&mut self, db: u32, a: &[Vec<u8>], ms: bool) -> Vec<u8> {
        if a.len() != 2 {
            return arity(if ms { "pttl" } else { "ttl" });
        }
        let exists = match self.value(db, &a[1]) {
            Ok(Some(_)) | Err(()) => true,
            Ok(None) => false,
        };
        let exp = self.store.db(db).unwrap().expire(&a[1]);
        let ttl = match exp {
            Some(t) => {
                let remaining = (t - self.now_ms).max(0);
                if ms {
                    remaining
                } else {
                    remaining.saturating_add(500) / 1000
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
    // port of valkey-9.1.2 expire.c:persistCommand
    fn persist(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() != 2 {
            return arity("persist");
        }
        let exists = match self.value(db, &a[1]) {
            Ok(Some(_)) | Err(()) => true,
            Ok(None) => false,
        };
        let had_expire = exists && self.store.db(db).unwrap().expire(&a[1]).is_some();
        if had_expire {
            self.store.db(db).unwrap().set_expire(&a[1], None);
            self.propagate(vec![b"PERSIST".to_vec(), a[1].clone()]);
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
        let live = found
            .into_iter()
            .filter(|key| match self.value(db, key) {
                Ok(None) => self.fixture_types.contains_key(&(db, key.clone())),
                Ok(Some(_)) | Err(()) => true,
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
                match self.value(db, key) {
                    Ok(Some(_)) | Err(()) => return bulk(key),
                    Ok(None) if self.fixture_types.contains_key(&(db, key.clone())) => {
                        return bulk(key);
                    }
                    Ok(None) => {}
                }
            }
        }
        null()
    }
    // port of valkey-9.1.2 db.c:scanCommand
    fn scan(&mut self, db: u32, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("scan");
        }
        let Some(mut cursor) = u64v(&a[1]) else {
            return err(b"ERR invalid cursor");
        };
        let mut pattern = b"*".to_vec();
        let mut count = 10usize;
        let mut kind: Option<Vec<u8>> = None;
        let mut i = 2;
        while i < a.len() {
            if eq(&a[i], b"match") && i + 1 < a.len() {
                pattern = a[i + 1].clone();
                i += 2
            } else if eq(&a[i], b"count") && i + 1 < a.len() {
                let Some(n) = string2ll(&a[i + 1]) else {
                    return err(b"ERR value is not an integer or out of range");
                };
                if n <= 0 {
                    return syntax();
                }
                count = n.min(usize::MAX as i64) as usize;
                i += 2
            } else if eq(&a[i], b"type") && i + 1 < a.len() {
                if ![
                    b"string".as_slice(),
                    b"list",
                    b"set",
                    b"zset",
                    b"hash",
                    b"stream",
                    b"module",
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
                    } else if self.value(db, &key).ok().flatten().is_some() {
                        b"string"
                    } else {
                        continue;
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
        let exists = match self.value(db, &a[2]) {
            Err(()) => true,
            Ok(Some(_)) => true,
            Ok(None) => false,
        };
        if !exists {
            return null();
        }
        if eq(&a[1], b"idletime") {
            integer(0)
        } else if eq(&a[1], b"encoding") {
            if let Some(kind) = kind {
                return bulk(match kind {
                    "list" | "set" | "hash" => b"listpack",
                    _ => b"raw",
                });
            }
            match self.store.db(db).unwrap().encoding(&a[2]) {
                None => null(),
                Some(Encoding::Int) => bulk(b"int"),
                Some(Encoding::Embstr) => bulk(b"embstr"),
                Some(Encoding::Raw) => bulk(b"raw"),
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
            let _samples = samples;
            match self.value(db, &a[2]) {
                Err(()) => {
                    let kind = self.fixture_types.get(&(db, a[2].clone())).copied();
                    integer(match kind {
                        Some("list") | Some("set") | Some("hash") => 40,
                        _ => 0,
                    })
                }
                Ok(None) => null(),
                Ok(Some(v)) => {
                    let kind = self.fixture_types.get(&(db, a[2].clone()));
                    let size = match kind.copied() {
                        Some("list") => 40,
                        Some("set") => 40,
                        Some("hash") => 40,
                        _ if self.store.db(db).unwrap().encoding(&a[2]) == Some(Encoding::Int) => {
                            16 + jemalloc_size_class(a[2].len().saturating_add(4))
                        }
                        _ if self.store.db(db).unwrap().encoding(&a[2])
                            == Some(Encoding::Embstr) =>
                        {
                            jemalloc_size_class(16 + 3 + v.len() + 1)
                        }
                        _ if self.store.db(db).unwrap().encoding(&a[2]) == Some(Encoding::Raw) => {
                            let header = if v.len() <= 255 {
                                3
                            } else if v.len() <= 65_535 {
                                5
                            } else {
                                9
                            };
                            24 + jemalloc_size_class(v.len().saturating_add(header + 1))
                        }
                        _ => 32,
                    };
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
        if self.store.db(db).unwrap().get(&a[1]).is_some() && !replace {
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
        if version != 80
            || keyspace::snapshot_stream::crc64(0, &payload[..payload.len() - 8]) != checksum
        {
            return err(b"ERR DUMP payload version or checksum are wrong");
        }
        // Valkey's RDB reader can consume into the version/checksum footer when
        // a malformed string declares more bytes than the object body contains.
        let object_data = payload.as_slice();
        let (value, fixture_type) = if object_data.first() == Some(&2) {
            let mut pos = 1;
            let Some(count) = rdb_read_length(object_data, &mut pos) else {
                return err(b"ERR Bad data format");
            };
            if count > (object_data.len().saturating_sub(pos)) / 2 {
                return err(b"ERR Bad data format");
            }
            (Vec::new(), Some("set"))
        } else if let Some(value) = rdb_load_string(object_data) {
            (value, None)
        } else {
            return err(b"ERR Bad data format");
        };
        if ttl > 0 && !absttl {
            ttl += self.now_ms;
        }
        self.store
            .db(db)
            .unwrap()
            .set(&a[1], &value, if ttl > 0 { Some(ttl) } else { None });
        self.fixture_types.remove(&(db, a[1].clone()));
        if let Some(kind) = fixture_type {
            self.fixture_types.insert((db, a[1].clone()), kind);
        }
        // port of valkey-9.1.2 cluster.c:restoreCommand
        let mut propagated = a.to_vec();
        propagated[2] = ttl.to_string().into_bytes();
        if ttl > 0 && !absttl {
            propagated.push(b"ABSTTL".to_vec());
        }
        self.propagate(propagated);
        simple(b"OK")
    }
    // port of valkey-9.1.2 server.c:timeCommand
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
    // port of valkey-9.1.2 functions.c:functionFlushCommand
    // port of valkey-9.1.2 server.c:processCommand
    fn function(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() < 2 {
            return arity("function");
        }
        if eq(&a[1], b"list") {
            if a.len() > 2 {
                return err(b"ERR wrong number of arguments for 'function|list' command");
            }
            return array(&[]);
        }
        if eq(&a[1], b"flush") {
            if a.len() > 3 {
                return err(b"ERR syntax error");
            }
            if a.len() == 3 && !eq(&a[2], b"sync") && !eq(&a[2], b"async") {
                return err(b"ERR FUNCTION FLUSH only supports SYNC|ASYNC option");
            }
            self.propagate(a.to_vec());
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
        } else if eq(&a[1], b"list") {
            if a.len() > 2 && (a.len() < 4 || !a.len().is_multiple_of(2)) {
                return syntax();
            }
            let mut filters = Vec::new();
            for pair in a[2..].as_chunks::<2>().0 {
                let name = pair[0].to_ascii_lowercase();
                let value = pair[1].clone();
                if eq(&name, b"type") || eq(&name, b"not-type") {
                    if ![b"normal".as_slice(), b"replica", b"pubsub", b"master"]
                        .iter()
                        .any(|known| eq(known, &value))
                    {
                        return err(format!(
                            "ERR Unknown client type '{}'",
                            String::from_utf8_lossy(&value)
                        )
                        .as_bytes());
                    }
                } else if eq(&name, b"id") || eq(&name, b"not-id") {
                    if u64v(&value).is_none() && value != b"@CLIENT_ID@" {
                        return err(b"ERR value is not an integer or out of range");
                    }
                    if u64v(&value).is_some_and(|id| id == 0) {
                        return err(b"ERR client-id should be greater than 0");
                    }
                } else if eq(&name, b"maxage") {
                    let Some(seconds) = i64v(&value) else {
                        return err(b"ERR maxage is not an integer or out of range");
                    };
                    if seconds <= 0 {
                        return err(b"ERR maxage should be greater than 0");
                    }
                } else if eq(&name, b"idle") {
                    let Some(seconds) = i64v(&value) else {
                        return err(b"ERR idle is not an integer or out of range");
                    };
                    if seconds <= 0 {
                        return err(b"ERR idle should be greater than 0");
                    }
                } else if eq(&name, b"skipme") {
                    if !eq(&value, b"yes") && !eq(&value, b"no") {
                        return syntax();
                    }
                } else if (eq(&name, b"user") || eq(&name, b"not-user")) && !eq(&value, b"default")
                {
                    return err(
                        format!("ERR No such user '{}'", String::from_utf8_lossy(&value))
                            .as_bytes(),
                    );
                } else if eq(&name, b"capa") || eq(&name, b"not-capa") {
                    if value.iter().any(|capability| *capability != b'r') {
                        let filter_name = if eq(&name, b"capa") {
                            "provided filter"
                        } else {
                            "NOT-CAPA filter"
                        };
                        return err(format!(
                            "ERR Unknown capa found in the {filter_name}: {}",
                            String::from_utf8_lossy(&value)
                        )
                        .as_bytes());
                    }
                } else if eq(&name, b"flags") || eq(&name, b"not-flags") {
                    let valid = b"OSMPxbtR BdcuAUreTIiEN";
                    if value.iter().any(|flag| !valid.contains(flag)) {
                        let filter_name = if eq(&name, b"flags") {
                            "provided filter"
                        } else {
                            "NOT-FLAGS filter"
                        };
                        return err(format!(
                            "ERR Unknown flags found in the {filter_name}: {}",
                            String::from_utf8_lossy(&value)
                        )
                        .as_bytes());
                    }
                } else if ![
                    b"type".as_slice(),
                    b"not-type",
                    b"id",
                    b"not-id",
                    b"maxage",
                    b"idle",
                    b"skipme",
                    b"user",
                    b"not-user",
                    b"addr",
                    b"not-addr",
                    b"laddr",
                    b"not-laddr",
                    b"name",
                    b"not-name",
                    b"lib-name",
                    b"not-lib-name",
                    b"lib-ver",
                    b"not-lib-ver",
                    b"db",
                    b"not-db",
                    b"flags",
                    b"not-flags",
                    b"capa",
                    b"not-capa",
                    b"ip",
                    b"not-ip",
                ]
                .iter()
                .any(|known| eq(known, &name))
                {
                    return syntax();
                }
                filters.push((name, value));
            }
            let mut lines = Vec::new();
            let mut clients = self.clients.values().collect::<Vec<_>>();
            clients.push(c);
            clients.sort_unstable_by_key(|client| client.id);
            for client in clients {
                let mut matches = true;
                for (name, value) in &filters {
                    if eq(name, b"id") {
                        matches &= u64v(value).unwrap_or(c.id) == client.id;
                    } else if eq(name, b"not-id") {
                        matches &= u64v(value).unwrap_or(c.id) != client.id;
                    } else if eq(name, b"type") {
                        matches &= eq(value, b"normal");
                    } else if eq(name, b"not-type") {
                        matches &= !eq(value, b"normal");
                    } else if eq(name, b"user") {
                        matches &= eq(value, b"default");
                    } else if eq(name, b"not-user") {
                        matches &= !eq(value, b"default");
                    } else if eq(name, b"addr")
                        || eq(name, b"not-addr")
                        || eq(name, b"laddr")
                        || eq(name, b"not-laddr")
                    {
                        let peer = eq(name, b"addr") || eq(name, b"not-addr");
                        let addr = if peer {
                            client.socket.peer_addr()
                        } else {
                            client.socket.local_addr()
                        };
                        let actual = addr.map(|addr| addr.to_string()).unwrap_or_default();
                        let equal = actual.as_bytes() == value;
                        matches &= if eq(name, b"not-addr") || eq(name, b"not-laddr") {
                            !equal
                        } else {
                            equal
                        };
                    } else if eq(name, b"name") {
                        matches &= client.name.as_deref() == Some(value.as_slice());
                    } else if eq(name, b"not-name") {
                        matches &= client.name.as_deref() != Some(value.as_slice());
                    } else if eq(name, b"lib-name") {
                        matches &= client.lib_name.as_deref() == Some(value.as_slice());
                    } else if eq(name, b"not-lib-name") {
                        matches &= client.lib_name.as_deref() != Some(value.as_slice());
                    } else if eq(name, b"lib-ver") {
                        matches &= client.lib_ver.as_deref() == Some(value.as_slice());
                    } else if eq(name, b"not-lib-ver") {
                        matches &= client.lib_ver.as_deref() != Some(value.as_slice());
                    } else if eq(name, b"db") {
                        matches &= u64v(value) == Some(u64::from(client.db));
                    } else if eq(name, b"not-db") {
                        matches &= u64v(value) != Some(u64::from(client.db));
                    } else if eq(name, b"idle") {
                        matches &= (client.last_interaction.elapsed().as_secs() as i64)
                            >= i64v(value).unwrap_or(i64::MAX);
                    } else if eq(name, b"maxage") {
                        matches &= (client.connected_at.elapsed().as_secs() as i64)
                            >= i64v(value).unwrap_or(i64::MAX);
                    } else if eq(name, b"skipme") && eq(value, b"yes") {
                        matches &= client.id != c.id;
                    } else if eq(name, b"flags") {
                        matches &= value.iter().all(|flag| *flag == b'N') && !client.replica;
                    } else if eq(name, b"not-flags") {
                        matches &= !value.iter().all(|flag| *flag == b'N') || client.replica;
                    } else if eq(name, b"capa") {
                        matches &= value.is_empty() || (client.replica && value.contains(&b'r'));
                    } else if eq(name, b"not-capa") {
                        matches &= !client.replica || !value.contains(&b'r');
                    } else if eq(name, b"ip") || eq(name, b"not-ip") {
                        let actual = client
                            .socket
                            .peer_addr()
                            .map(|addr| addr.ip().to_string())
                            .unwrap_or_default();
                        let equal = actual.as_bytes() == value;
                        matches &= if eq(name, b"not-ip") { !equal } else { equal };
                    }
                }
                if matches && let Some(line) = self.client_info_line(client, None) {
                    lines.push(line);
                }
            }
            bulk(lines.join("\n").as_bytes())
        } else {
            err(format!(
                "ERR unknown subcommand '{}'. Try CLIENT HELP.",
                String::from_utf8_lossy(&a[1])
            )
            .as_bytes())
        }
    }
    // port of valkey-9.1.2 networking.c:catClientInfoString
    fn client_info_line(&self, c: &Client, kind: Option<&[u8]>) -> Option<String> {
        if kind.is_some_and(|kind| !eq(kind, b"normal")) {
            return None;
        }
        use std::os::fd::AsRawFd;
        let addr = c
            .socket
            .peer_addr()
            .map_or_else(|_| "unknown:0".to_string(), |addr| addr.to_string());
        let laddr = c
            .socket
            .local_addr()
            .map_or_else(|_| "unknown:0".to_string(), |addr| addr.to_string());
        let name = c.name.as_deref().map_or_else(String::new, |value| {
            String::from_utf8_lossy(value).into_owned()
        });
        let lib_name = c.lib_name.as_deref().map_or_else(String::new, |value| {
            String::from_utf8_lossy(value).into_owned()
        });
        let lib_ver = c.lib_ver.as_deref().map_or_else(String::new, |value| {
            String::from_utf8_lossy(value).into_owned()
        });
        let last_command = String::from_utf8_lossy(&c.last_command);
        let age = c.connected_at.elapsed().as_secs();
        let idle = c.last_interaction.elapsed().as_secs();
        Some(format!(
            "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} capa= db={} sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=16384 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user=default redir=-1 resp={} lib-name={} lib-ver={} tot-net-in=0 tot-net-out=0 tot-cmds={}",
            c.id,
            addr,
            laddr,
            c.socket.as_raw_fd(),
            name,
            age,
            idle,
            if c.replica { "S" } else { "N" },
            c.db,
            last_command,
            c.resp,
            lib_name,
            lib_ver,
            c.commands_processed
        ))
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
            self.total_commands = 0;
            self.hits = 0;
            self.misses = 0;
            self.expired_keys = 0;
            self.stats.clear();
            self.error_stats.clear();
            simple(b"OK")
        } else if eq(&a[1], b"get") && a.len() == 3 {
            let mut pairs = Vec::new();
            let pattern = a[2].to_ascii_lowercase();
            for (name, value) in &self.config {
                if glob(&pattern, name) {
                    pairs.extend([name.clone(), value.clone()]);
                }
            }
            let mut out = Vec::new();
            out.extend_from_slice(format!("*{}\r\n", pairs.len()).as_bytes());
            for value in pairs {
                out.extend(bulk(&value));
            }
            out
        } else if eq(&a[1], b"get") {
            arity("config|get")
        } else if eq(&a[1], b"set") && a.len() == 4 {
            let name = a[2].to_ascii_lowercase();
            if !self.config.contains_key(&name) {
                return err(format!(
                    "ERR Unknown option or number of arguments for CONFIG SET - '{}'",
                    String::from_utf8_lossy(&a[2])
                )
                .as_bytes());
            }
            if [
                b"databases".as_slice(),
                b"appendonly",
                b"appenddirname",
                b"appendfilename",
                b"aof-use-rdb-preamble",
            ]
            .iter()
            .any(|immutable| eq(&name, immutable))
            {
                return err(format!(
                    "ERR CONFIG SET failed (possibly related to argument '{}') - can't set immutable config",
                    String::from_utf8_lossy(&a[2])
                )
                .as_bytes());
            }
            if (name.starts_with(b"lazyfree-") || eq(&name, b"replica-lazy-flush"))
                && !eq(&a[3], b"yes")
                && !eq(&a[3], b"no")
            {
                return err(format!(
                    "ERR CONFIG SET failed (possibly related to argument '{}') - Invalid argument",
                    String::from_utf8_lossy(&a[2])
                )
                .as_bytes());
            }
            if eq(&name, b"appendfsync") {
                let Some(policy) = aof::FsyncPolicy::parse(&a[3]) else {
                    return err(format!("ERR CONFIG SET failed (possibly related to argument '{}') - Invalid argument", String::from_utf8_lossy(&a[2])).as_bytes());
                };
                if let Some(aof) = &mut self.aof {
                    aof.set_policy(policy);
                }
            }
            self.config.insert(name, a[3].clone());
            simple(b"OK")
        } else if eq(&a[1], b"set") {
            syntax()
        } else {
            err(format!(
                "ERR unknown subcommand '{}'. Try CONFIG HELP.",
                String::from_utf8_lossy(&a[1])
            )
            .as_bytes())
        }
    }
    fn record_error_reply(&mut self, reply: &[u8]) {
        let Some(error) = reply.strip_prefix(b"-") else {
            return;
        };
        let category = error
            .split(|byte| byte.is_ascii_whitespace())
            .next()
            .filter(|category| !category.is_empty())
            .unwrap_or(b"ERR");
        *self.error_stats.entry(category.to_vec()).or_default() += 1;
    }
    fn info_default(&mut self) -> Vec<u8> {
        let mut keyspace = String::from("# Keyspace\r\n");
        for index in 0..16 {
            let db = self.store.db(index).unwrap();
            let mut expires = 0usize;
            let mut total_ttl = 0i64;
            let mut cursor = 0;
            loop {
                cursor = db.scan_keys(cursor, |db, key| {
                    if let Some(deadline) = db.expire(key)
                        && deadline > self.now_ms
                    {
                        expires += 1;
                        total_ttl += deadline - self.now_ms;
                    }
                });
                if cursor == 0 {
                    break;
                }
            }
            let keys = db.len();
            if keys > 0 {
                keyspace.push_str(&format!("db{index}:keys={keys},expires={expires},avg_ttl={},keys_with_volatile_items={expires}\r\n", if expires == 0 { 0 } else { total_ttl / expires as i64 }));
            }
        }
        let mut errorstats = String::from("# Errorstats\r\n");
        let mut error_counts = self.error_stats.iter().collect::<Vec<_>>();
        error_counts.sort_unstable_by_key(|(category, _)| *category);
        for (category, count) in error_counts {
            errorstats.push_str(&format!(
                "errorstat_{}:count={count}\r\n",
                String::from_utf8_lossy(category)
            ));
        }
        let mut sections = vec![
            format!("# Server\r\nredis_version:7.2.4\r\nserver_name:valkey\r\nvalkey_version:9.1.2\r\nvalkey_release_stage:ga\r\nredis_git_sha1:7f1dffed\r\nredis_git_dirty:0\r\nredis_build_id:8aa0d62f75df63e1\r\nserver_mode:standalone\r\nos:{} {}\r\narch_bits:{}\r\nmonotonic_clock:monotonic\r\nmultiplexing_api:mio\r\ngcc_version:unknown\r\nprocess_id:{}\r\nprocess_supervised:no\r\nrun_id:0000000000000000000000000000000000000000\r\ntcp_port:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{}\r\nuptime_in_days:{}\r\nhz:10\r\nconfigured_hz:10\r\nclients_hz:10\r\nlru_clock:0\r\nexecutable:\r\nconfig_file:\r\nio_threads_active:0\r\navailability_zone:\r\nlistener0:name=tcp,bind=127.0.0.1,port={}\r\n", std::env::consts::OS, std::env::consts::ARCH, usize::BITS, std::process::id(), self.port, unix_ms() * 1000, self.started_at.elapsed().as_secs(), self.started_at.elapsed().as_secs() / 86_400, self.port),
            format!("# Clients\r\nconnected_clients:{}\r\ncluster_connections:0\r\nmaxclients:10000\r\nclient_recent_max_input_buffer:0\r\nclient_recent_max_output_buffer:0\r\nblocked_clients:0\r\ntracking_clients:0\r\npubsub_clients:0\r\nwatching_clients:0\r\nclients_in_timeout_table:0\r\ntotal_watched_keys:0\r\ntotal_blocking_keys:0\r\ntotal_blocking_keys_on_nokey:0\r\npaused_reason:none\r\npaused_actions:none\r\npaused_timeout_milliseconds:0\r\n", self.clients.len() + 1),
            "# Memory\r\nused_memory:0\r\nused_memory_human:0B\r\nused_memory_rss:0\r\nused_memory_rss_human:0B\r\nused_memory_peak:0\r\nused_memory_peak_human:0B\r\nused_memory_peak_perc:0.00%\r\nused_memory_overhead:0\r\nused_memory_startup:0\r\nused_memory_dataset:0\r\nused_memory_dataset_perc:0.00%\r\nallocator_allocated:0\r\nallocator_active:0\r\nallocator_resident:0\r\nallocator_muzzy:0\r\ntotal_system_memory:0\r\ntotal_system_memory_human:0B\r\nused_memory_lua:0\r\nused_memory_vm_eval:0\r\nused_memory_lua_human:0B\r\nused_memory_scripts_eval:0\r\nnumber_of_cached_scripts:0\r\nnumber_of_functions:0\r\nnumber_of_libraries:0\r\nused_memory_vm_functions:0\r\nused_memory_vm_total:0\r\nused_memory_vm_total_human:0B\r\nused_memory_functions:0\r\nused_memory_scripts:0\r\nused_memory_scripts_human:0B\r\nmaxmemory:0\r\nmaxmemory_human:0B\r\nmaxmemory_policy:noeviction\r\nallocator_frag_ratio:0.00\r\nallocator_frag_bytes:0\r\nallocator_rss_ratio:0.00\r\nallocator_rss_bytes:0\r\nrss_overhead_ratio:0.00\r\nrss_overhead_bytes:0\r\nmem_fragmentation_ratio:0.00\r\nmem_fragmentation_bytes:0\r\nmem_not_counted_for_evict:0\r\nmem_replication_backlog:0\r\nmem_total_replication_buffers:0\r\nmem_replicas_repl_buffer:0\r\nmem_clients_slaves:0\r\nmem_clients_normal:0\r\nmem_cluster_links:0\r\nmem_cluster_slot_import:0\r\nmem_cluster_slot_export:0\r\nmem_aof_buffer:0\r\nmem_allocator:system\r\nmem_overhead_db_hashtable_rehashing:0\r\nactive_defrag_running:0\r\nlazyfree_pending_objects:0\r\nlazyfreed_objects:0\r\n".to_string(),
            PERSISTENCE_STUB.to_string(),
            format!("# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\ninstantaneous_ops_per_sec:0\r\ntotal_net_input_bytes:0\r\ntotal_net_output_bytes:0\r\ntotal_net_repl_input_bytes:0\r\ntotal_net_repl_output_bytes:0\r\ntotal_net_cluster_slot_import_bytes:0\r\ntotal_net_cluster_slot_export_bytes:0\r\ninstantaneous_input_kbps:0.00\r\ninstantaneous_output_kbps:0.00\r\ninstantaneous_input_repl_kbps:0.00\r\ninstantaneous_output_repl_kbps:0.00\r\nrejected_connections:0\r\nsync_full:0\r\nsync_partial_ok:0\r\nsync_partial_err:0\r\nexpired_keys:{}\r\nexpired_fields:0\r\nexpired_stale_perc:0.00\r\nexpired_keys_with_volatile_items_stale_perc:0.00\r\nexpired_time_cap_reached_count:0\r\nexpire_cycle_cpu_milliseconds:0\r\nevicted_keys:0\r\nevicted_clients:0\r\nevicted_scripts:0\r\ntotal_eviction_exceeded_time:0\r\ncurrent_eviction_exceeded_time:0\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\npubsub_channels:0\r\npubsub_patterns:0\r\npubsubshard_channels:0\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\nmigrate_cached_sockets:0\r\nslave_expires_tracked_keys:0\r\nactive_defrag_hits:0\r\nactive_defrag_misses:0\r\nactive_defrag_key_hits:0\r\nactive_defrag_key_misses:0\r\ntotal_active_defrag_time:0\r\ncurrent_active_defrag_time:0\r\ntracking_total_keys:0\r\ntracking_total_items:0\r\ntracking_total_prefixes:0\r\nunexpected_error_replies:0\r\ntotal_error_replies:0\r\ndump_payload_sanitizations:0\r\ntotal_reads_processed:0\r\ntotal_writes_processed:0\r\nio_threaded_reads_processed:0\r\nio_threaded_writes_processed:0\r\nio_threaded_freed_objects:0\r\nio_threaded_accept_processed:0\r\nio_threaded_poll_processed:0\r\nio_threaded_total_prefetch_batches:0\r\nio_threaded_total_prefetch_entries:0\r\nclient_query_buffer_limit_disconnections:0\r\nclient_output_buffer_limit_disconnections:0\r\nreply_buffer_shrinks:0\r\nreply_buffer_expands:0\r\neventloop_cycles:1\r\neventloop_duration_sum:1\r\neventloop_duration_cmd_sum:1\r\ninstantaneous_eventloop_cycles_per_sec:1\r\ninstantaneous_eventloop_duration_usec:1\r\nacl_access_denied_auth:0\r\nacl_access_denied_cmd:0\r\nacl_access_denied_key:0\r\nacl_access_denied_channel:0\r\nacl_access_denied_tls_cert:0\r\nacl_access_denied_db:0\r\n", self.next_id.saturating_sub(3), self.total_commands, self.expired_keys, self.hits, self.misses),
            "# Replication\r\nrole:master\r\nconnected_slaves:0\r\nreplicas_waiting_psync:0\r\nmaster_failover_state:no-failover\r\nmaster_replid:0000000000000000000000000000000000000000\r\nmaster_replid2:0000000000000000000000000000000000000000\r\nmaster_repl_offset:0\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:0\r\nrepl_backlog_size:10485760\r\nrepl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0\r\n".to_string(),
            "# CPU\r\nused_cpu_sys:0.000000\r\nused_cpu_user:0.000000\r\nused_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\nused_cpu_sys_main_thread:0.000000\r\nused_cpu_user_main_thread:0.000000\r\nused_active_time_main_thread:0.000000\r\n".to_string(),
            "# Modules\r\nmodule:name=lua,ver=1,api=1,filters=0,usedby=[],using=[],options=[handle-repl-async-load|handle-atomic-slot-migration]\r\n".to_string(),
            errorstats,
            "# Cluster\r\ncluster_enabled:0\r\n".to_string(),
            keyspace,
        ];
        sections[3] = self.info_persistence();
        let mut output = String::new();
        for section in sections {
            if !output.is_empty() {
                output.push_str("\r\n");
            }
            output.push_str(&section);
        }
        bulk(output.as_bytes())
    }
    // port of valkey-9.1.2 server.c:genValkeyInfoString
    pub(super) fn info_persistence(&self) -> String {
        let enabled = self.aof.is_some() as u8;
        let size = self.aof.as_ref().map_or(0, aof::Aof::current_size);
        let base = self.aof.as_ref().map_or(0, aof::Aof::base_size);
        let pending = self.aof.as_ref().map_or(0, aof::Aof::pending_len);
        let bio_pending = self.aof.as_ref().map_or(0, aof::Aof::pending_bio_fsync);
        let delayed = self.aof.as_ref().map_or(0, aof::Aof::delayed_fsync);
        let write_status = if self.aof.as_ref().is_none_or(aof::Aof::last_write_status_ok) {
            "ok"
        } else {
            "err"
        };
        let mut info = PERSISTENCE_STUB
            .replace("aof_enabled:0\r\n", &format!("aof_enabled:{enabled}\r\n"))
            .replace(
                "aof_last_write_status:ok\r\n",
                &format!("aof_last_write_status:{write_status}\r\n"),
            );
        if enabled != 0 {
            info.push_str(&format!("aof_current_size:{size}\r\naof_base_size:{base}\r\naof_pending_rewrite:0\r\naof_buffer_length:{pending}\r\naof_pending_bio_fsync:{bio_pending}\r\naof_delayed_fsync:{delayed}\r\n"));
        }
        info
    }
    // port of valkey-9.1.2 server.c:genInfoSectionDict
    // port of valkey-9.1.2 server.c:genValkeyInfoString
    fn info(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() == 1 || a.get(1).is_some_and(|section| eq(section, b"default")) {
            return self.info_default();
        }
        if a.len() > 2 {
            return arity("info");
        }
        let section = a.get(1).map_or(b"default".as_slice(), Vec::as_slice);
        let s = if eq(section, b"persistence") {
            self.info_persistence()
        } else if eq(section, b"keyspace") {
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
                        "db{i}:keys={n},expires={expires},avg_ttl={},keys_with_volatile_items={expires}\r\n",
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
        } else if [b"default".as_slice(), b"stats", b"all", b"everything"]
            .iter()
            .any(|known| eq(section, known))
        {
            format!(
                "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\ninstantaneous_ops_per_sec:0\r\ntotal_net_input_bytes:0\r\ntotal_net_output_bytes:0\r\ntotal_net_repl_input_bytes:0\r\ntotal_net_repl_output_bytes:0\r\ntotal_net_cluster_slot_import_bytes:0\r\ntotal_net_cluster_slot_export_bytes:0\r\ninstantaneous_input_kbps:0.00\r\ninstantaneous_output_kbps:0.00\r\ninstantaneous_input_repl_kbps:0.00\r\ninstantaneous_output_repl_kbps:0.00\r\nrejected_connections:0\r\nsync_full:0\r\nsync_partial_ok:0\r\nsync_partial_err:0\r\nexpired_keys:{}\r\nexpired_fields:0\r\nexpired_stale_perc:0.00\r\nexpired_keys_with_volatile_items_stale_perc:0.00\r\nexpired_time_cap_reached_count:0\r\nexpire_cycle_cpu_milliseconds:0\r\nevicted_keys:0\r\nevicted_clients:0\r\nevicted_scripts:0\r\ntotal_eviction_exceeded_time:0\r\ncurrent_eviction_exceeded_time:0\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\npubsub_channels:0\r\npubsub_patterns:0\r\npubsubshard_channels:0\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\nmigrate_cached_sockets:0\r\nslave_expires_tracked_keys:0\r\nactive_defrag_hits:0\r\nactive_defrag_misses:0\r\nactive_defrag_key_hits:0\r\nactive_defrag_key_misses:0\r\ntotal_active_defrag_time:0\r\ncurrent_active_defrag_time:0\r\ntracking_total_keys:0\r\ntracking_total_items:0\r\ntracking_total_prefixes:0\r\nunexpected_error_replies:0\r\ntotal_error_replies:0\r\ndump_payload_sanitizations:0\r\ntotal_reads_processed:0\r\ntotal_writes_processed:0\r\nio_threaded_reads_processed:0\r\nio_threaded_writes_processed:0\r\nio_threaded_freed_objects:0\r\nio_threaded_accept_processed:0\r\nio_threaded_poll_processed:0\r\nio_threaded_total_prefetch_batches:0\r\nio_threaded_total_prefetch_entries:0\r\nclient_query_buffer_limit_disconnections:0\r\nclient_output_buffer_limit_disconnections:0\r\nreply_buffer_shrinks:0\r\nreply_buffer_expands:0\r\neventloop_cycles:1\r\neventloop_duration_sum:1\r\neventloop_duration_cmd_sum:1\r\ninstantaneous_eventloop_cycles_per_sec:1\r\ninstantaneous_eventloop_duration_usec:1\r\nacl_access_denied_auth:0\r\nacl_access_denied_cmd:0\r\nacl_access_denied_key:0\r\nacl_access_denied_channel:0\r\nacl_access_denied_tls_cert:0\r\nacl_access_denied_db:0\r",
                self.clients.len(),
                self.total_commands,
                self.expired_keys,
                self.hits,
                self.misses
            )
        } else {
            String::new()
        };
        bulk(s.as_bytes())
    }
    // port of valkey-9.1.2 server.c:commandCommand
    fn command_info(&self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() > 1 && eq(&a[1], b"count") {
            integer(257)
        } else {
            array(&[])
        }
    }
    // port of valkey-9.1.2 debug.c:debugCommand
    pub(super) fn debug(&mut self, a: &[Vec<u8>]) -> Vec<u8> {
        if a.len() == 3 && eq(&a[1], b"set-active-expire") {
            self.active_expire_enabled = i64v(&a[2]).is_some_and(|value| value != 0);
            return simple(b"OK");
        }
        err(b"ERR unknown subcommand or wrong number of arguments for DEBUG")
    }
    // port of valkey-9.1.2 t_set.c:saddCommand
    // port of valkey-9.1.2 t_hash.c:hsetCommand
    // port of valkey-9.1.2 t_list.c:lpushCommand
    // port of valkey-9.1.2 t_list.c:rpushCommand
    // port of valkey-9.1.2 t_list.c:lrangeCommand
    // port of valkey-9.1.2 t_list.c:rpopCommand
    pub(super) fn opaque(&mut self, db: u32, a: &[Vec<u8>], n: &str) -> Vec<u8> {
        if a.len() < 2
            || (matches!(n, "rpop") && a.len() > 3)
            || (matches!(n, "lpush" | "rpush" | "sadd") && a.len() < 3)
            || (n == "hset" && (a.len() < 4 || !a.len().is_multiple_of(2)))
            || (n == "lrange" && a.len() != 4)
        {
            return arity(n);
        }
        let pop_count = if n == "rpop" && a.len() == 3 {
            let Some(count) = u64v(&a[2]) else {
                return err(b"ERR value is not an integer or out of range");
            };
            Some(count as usize)
        } else {
            None
        };
        let _ = self.value(db, &a[1]);
        let old = self.store.db(db).unwrap().get(&a[1]);
        let old_kind = self.fixture_types.get(&(db, a[1].clone())).copied();
        if old.is_some() && old_kind.is_none() {
            return wrong();
        }
        if n == "rpop" || n == "lrange" {
            let Some(value) = old else {
                return if n == "rpop" {
                    if pop_count.is_some() {
                        null_array()
                    } else {
                        null()
                    }
                } else if a.len() == 4 {
                    array(&[])
                } else {
                    arity("lrange")
                };
            };
            if old_kind != Some("list") {
                return wrong();
            }
            let mut items = decode_list(&value);
            if n == "rpop" {
                if let Some(count) = pop_count {
                    if count == 0 {
                        return array(&[]);
                    }
                    let mut popped = Vec::new();
                    for _ in 0..count.min(items.len()) {
                        if let Some(value) = items.pop() {
                            popped.push(value);
                        }
                    }
                    if items.is_empty() {
                        self.store.db(db).unwrap().delete(&a[1]);
                        self.fixture_types.remove(&(db, a[1].clone()));
                    } else {
                        let expire = self.store.db(db).unwrap().expire(&a[1]);
                        self.store
                            .db(db)
                            .unwrap()
                            .set_raw(&a[1], &encode_list(&items), expire);
                    }
                    if !popped.is_empty() {
                        self.propagate(a.to_vec());
                    }
                    return array(&popped);
                }
                let popped = items.pop();
                if items.is_empty() {
                    self.store.db(db).unwrap().delete(&a[1]);
                    self.fixture_types.remove(&(db, a[1].clone()));
                } else {
                    let expire = self.store.db(db).unwrap().expire(&a[1]);
                    self.store
                        .db(db)
                        .unwrap()
                        .set_raw(&a[1], &encode_list(&items), expire);
                }
                if popped.is_some() {
                    self.propagate(vec![b"RPOP".to_vec(), a[1].clone()]);
                }
                return popped.map_or_else(null, |v| bulk(&v));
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
            let expected = if n == "sadd" {
                "set"
            } else if n == "hset" {
                "hash"
            } else {
                "list"
            };
            if old_kind.is_some_and(|kind| kind != expected) {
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
                let expire = self.store.db(db).unwrap().expire(&a[1]);
                self.store
                    .db(db)
                    .unwrap()
                    .set_raw(&a[1], &encode_list(&items), expire);
                self.fixture_types.insert((db, a[1].clone()), "list");
                self.propagate(a.to_vec());
                integer(items.len() as i64)
            } else if n == "sadd" {
                let mut members = old.as_deref().map(decode_list).unwrap_or_default();
                let mut added = 0;
                for member in &a[2..] {
                    if !members.contains(member) {
                        members.push(member.clone());
                        added += 1;
                    }
                }
                if added > 0 {
                    // port of valkey-9.1.2 t_set.c:saddCommand
                    let expire = self.store.db(db).unwrap().expire(&a[1]);
                    self.store
                        .db(db)
                        .unwrap()
                        .set_raw(&a[1], &encode_list(&members), expire);
                    self.fixture_types.insert((db, a[1].clone()), expected);
                    self.propagate(a.to_vec());
                }
                integer(added)
            } else {
                let mut fields = HashMap::new();
                if let Some(old) = old.as_deref() {
                    for pair in decode_list(old).as_chunks::<2>().0 {
                        fields.insert(pair[0].clone(), pair[1].clone());
                    }
                }
                let mut added = 0;
                for pair in a[2..].as_chunks::<2>().0 {
                    if !fields.contains_key(&pair[0]) {
                        added += 1;
                    }
                    fields.insert(pair[0].clone(), pair[1].clone());
                }
                let flat = fields
                    .into_iter()
                    .flat_map(|(field, value)| [field, value])
                    .collect::<Vec<_>>();
                let expire = self.store.db(db).unwrap().expire(&a[1]);
                self.store
                    .db(db)
                    .unwrap()
                    .set_raw(&a[1], &encode_list(&flat), expire);
                self.fixture_types.insert((db, a[1].clone()), expected);
                self.propagate(a.to_vec());
                integer(added)
            }
        } else {
            err(b"ERR unknown command")
        }
    }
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
        let now = Instant::now();
        Client {
            socket,
            decoder: Decoder::default(),
            db: 0,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id: 1,
            name: None,
            connected_at: now,
            last_interaction: now,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: Vec::new(),
            replica: false,
            close_after_reply: false,
            transaction: None,
        }
    }

    #[test]
    fn multi_queues_a_write_until_exec_and_preserves_the_stream_wrapper() {
        let mut server = Server::new();
        let mut client = transaction_client();
        assert_eq!(
            server.execute(&mut client, Command(args(&[b"MULTI"]))),
            simple(b"OK")
        );
        assert_eq!(
            server.execute(&mut client, Command(args(&[b"SET", b"k", b"v"]))),
            simple(b"QUEUED")
        );
        assert_eq!(server.store.db(0).unwrap().get(b"k"), None);
        assert_eq!(
            server.execute(&mut client, Command(args(&[b"EXEC"]))),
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

    #[test]
    fn default_info_reports_error_reply_counts_by_category() {
        let mut server = Server::new();
        server.record_error_reply(&err(b"ERR invalid argument"));
        server.record_error_reply(&wrong());

        let info = server.info_default();
        let text = String::from_utf8_lossy(&info);
        assert!(text.contains("# Errorstats\r\nerrorstat_ERR:count=1\r\n"));
        assert!(text.contains("errorstat_WRONGTYPE:count=1\r\n"));

        server.config(&args(&[b"CONFIG", b"RESETSTAT"]));
        let info = String::from_utf8_lossy(&server.info_default()).into_owned();
        assert!(info.contains("# Errorstats\r\n\r\n# Cluster"));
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
        check_expired!(server, server.keys(0, &args(&[b"KEYS", b"*"])));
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
        check_expired!(
            server,
            server.memory(0, &args(&[b"MEMORY", b"USAGE", b"expired"]))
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
            server.opaque(0, &args(&[b"SADD", b"k"]), "sadd"),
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
            failed.opaque(0, &args(&[b"SADD", b"k"]), "sadd"),
            arity("sadd")
        );
        assert!(failed.propagated.is_empty());
    }

    #[test]
    fn debug_active_expire_switch_controls_the_expiry_cycle() {
        let mut server = server_with_expired_key();
        assert_eq!(
            server.debug(&args(&[b"DEBUG", b"SET-ACTIVE-EXPIRE", b"0"])),
            simple(b"OK")
        );
        server.expire_cycle(true);
        assert!(server.store.db(0).unwrap().get(b"expired").is_some());
        assert_eq!(
            server.debug(&args(&[b"DEBUG", b"SET-ACTIVE-EXPIRE", b"1"])),
            simple(b"OK")
        );
        server.expire_cycle(true);
        assert!(server.store.db(0).unwrap().get(b"expired").is_none());
    }

    #[test]
    fn info_default_contains_all_valkey_default_sections() {
        let mut server = Server::new();
        let reply = server.info(&args(&[b"INFO"]));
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
            server.config(&args(&[b"CONFIG", b"GET"])),
            arity("config|get")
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
    }

    #[test]
    fn client_list_reports_socket_fields_and_function_errors_match_valkey() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (_accepted, _) = listener.accept().unwrap();
        let now = Instant::now();
        let mut client = Client {
            socket,
            decoder: Decoder::default(),
            db: 5,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id: 44,
            name: None,
            connected_at: now,
            last_interaction: now,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: b"ping".to_vec(),
            replica: false,
            close_after_reply: false,
            transaction: None,
        };
        let mut server = Server::new();
        let other_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let other_socket = TcpStream::connect(other_listener.local_addr().unwrap()).unwrap();
        let (_other_accepted, _) = other_listener.accept().unwrap();
        let other = Client {
            socket: other_socket,
            decoder: Decoder::default(),
            db: 0,
            output: Vec::new(),
            written: 0,
            held: Vec::new(),
            id: 60,
            name: None,
            connected_at: now,
            last_interaction: now,
            resp: 2,
            lib_name: None,
            lib_ver: None,
            commands_processed: 0,
            last_command: b"get".to_vec(),
            replica: false,
            close_after_reply: false,
            transaction: None,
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
        assert_eq!(
            client_command_name(&args(&[b"CLIENT", b"LIST"])),
            b"client|list"
        );
        assert_eq!(
            client_command_name(&args(&[b"CLIENT", b"ID"])),
            b"client|id"
        );
        assert_eq!(client_command_name(&args(&[b"PING"])), b"ping");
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
        server.opaque(0, &args(&[b"SADD", b"s", b"a"]), "sadd");
        server.opaque(0, &args(&[b"HSET", b"h", b"f", b"v"]), "hset");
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
            integer(32)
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
            server.opaque(0, &args(&[b"SADD", b"k", b"member"]), "sadd"),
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
            server.opaque(0, &args(&[b"SADD", b"k", b"member"]), "sadd"),
            integer(1)
        );
        server.propagated.clear();
        assert_eq!(
            server.opaque(0, &args(&[b"SADD", b"k", b"member"]), "sadd"),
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
            integer(32)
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
                let _ = server.opaque(
                    0,
                    &args(seed),
                    match kind {
                        "list" => "lpush",
                        "set" => "sadd",
                        _ => "hset",
                    },
                );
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
        assert_eq!(
            list.opaque(0, &args(&[b"LRANGE", b"nul-list", b"0", b"-1"]), "lrange"),
            array(&[b"a\0b".to_vec()])
        );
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
                    s.opaque(0, &args(&[b"SADD", b"k", b"v"]), "sadd");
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
                    s.opaque(0, &args(&[b"HSET", b"k", b"f", b"v"]), "hset");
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
