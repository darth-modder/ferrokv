// Copyright (c) 2006-2020, Redis Ltd. All rights reserved.
// Copyright (c) 2024-present, Valkey contributors. All rights reserved.
use super::*;
use std::fmt::Write as _;
use std::sync::OnceLock;

// Compatibility-level fields retained because Valkey clients inspect them.
const REDIS_VERSION: &str = "7.2.4";
pub(super) const VALKEY_VERSION: &str = "9.1.2";
const FERROKV_VERSION: &str = env!("CARGO_PKG_VERSION");
const GIT_SHA1: &str = env!("FERROKV_GIT_SHA1");
const GIT_DIRTY: &str = env!("FERROKV_GIT_DIRTY");
const BUILD_ID: &str = env!("FERROKV_BUILD_ID");
const RUSTC_VERSION: &str = env!("FERROKV_RUSTC_VERSION");
const SECTION_JOIN: &str = "\r\n";
/// Every section `INFO all`/`INFO everything` emits, in output order. `info()`
/// iterates this table, and the `info_sections_touch_no_keys` regression test
/// iterates the same table, so a section added here is covered automatically.
pub(super) const ALL_SECTIONS: [&str; 16] = [
    "server",
    "tls",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "cpu",
    "module_list",
    "commandstats",
    "errorstats",
    "latencystats",
    "cluster",
    "cluster_info",
    "scriptingengines",
    "keyspace",
];

// port of valkey-9.1.2 server.c:bytesToHuman
fn bytes_to_human(n: u64) -> String {
    const K: u64 = 1024;
    let d = n as f64;
    if n < K {
        format!("{n}B")
    } else if n < K * K {
        format!("{:.2}K", d / K as f64)
    } else if n < K * K * K {
        format!("{:.2}M", d / (K * K) as f64)
    } else if n < K * K * K * K {
        format!("{:.2}G", d / (K * K * K) as f64)
    } else if n < K * K * K * K * K {
        format!("{:.2}T", d / (K * K * K * K) as f64)
    } else if n < K * K * K * K * K * K {
        format!("{:.2}P", d / (K * K * K * K * K) as f64)
    } else {
        format!("{n}B")
    }
}

// Jemalloc size-class model used to reproduce Valkey MEMORY USAGE values; it is not the allocator.
// port of valkey-9.1.2 zmalloc.c:zmalloc_get_memory_size
fn system_memory_size() -> u64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))
                .and_then(|rest| rest.split_whitespace().next()?.parse::<u64>().ok())
        })
        .map_or(0, |kb| kb * 1024)
}

// The `uname` triple Valkey reports as `os:`.
fn uname_string() -> String {
    let read = |path: &str, fallback: &str| {
        std::fs::read_to_string(path)
            .map(|text| text.trim().to_string())
            .unwrap_or_else(|_| fallback.to_string())
    };
    format!(
        "{} {} {}",
        read("/proc/sys/kernel/ostype", "Linux"),
        read("/proc/sys/kernel/osrelease", "unknown"),
        std::env::consts::ARCH
    )
}

// port of valkey-9.1.2 server.c:getRandomHexChars (run id, fixed per process)
fn run_id() -> &'static str {
    static RUN_ID: OnceLock<String> = OnceLock::new();
    RUN_ID.get_or_init(|| {
        let mut state =
            unix_ms() as u64 ^ (u64::from(std::process::id()) << 32) ^ 0x9e37_79b9_7f4a_7c15;
        let mut out = String::with_capacity(40);
        while out.len() < 40 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let _ = write!(out, "{:08x}", state as u32);
        }
        out.truncate(40);
        out
    })
}

impl Server {
    fn config_text(&self, name: &str, default: &str) -> String {
        self.config.get(name.as_bytes()).map_or_else(
            || default.to_string(),
            |v| String::from_utf8_lossy(v).into_owned(),
        )
    }

    // port of valkey-9.1.2 server.c:genInfoSectionDict
    fn info_section_names(args: &[Vec<u8>]) -> (Vec<String>, bool, bool) {
        const DEFAULTS: [&str; 11] = [
            "server",
            "clients",
            "memory",
            "persistence",
            "stats",
            "replication",
            "cpu",
            "module_list",
            "errorstats",
            "cluster",
            "keyspace",
        ];
        let mut names: Vec<String> = Vec::new();
        let (mut all, mut everything) = (false, false);
        if args.is_empty() {
            names.extend(DEFAULTS.iter().map(|name| name.to_string()));
            return (names, all, everything);
        }
        for arg in args {
            let lower = String::from_utf8_lossy(arg).to_ascii_lowercase();
            match lower.as_str() {
                "default" => names.extend(DEFAULTS.iter().map(|name| name.to_string())),
                "all" => all = true,
                "everything" => {
                    everything = true;
                    all = true;
                }
                _ => names.push(lower),
            }
        }
        (names, all, everything)
    }

    // port of valkey-9.1.2 server.c:infoCommand
    // port of valkey-9.1.2 server.c:genValkeyInfoString
    pub(super) fn info(&mut self, replica: bool, a: &[Vec<u8>]) -> Vec<u8> {
        let (names, all, _everything) = Self::info_section_names(&a[1..]);
        let wants = |name: &str| all || names.iter().any(|n| n == name);
        let mut sections: Vec<String> = Vec::new();
        for name in ALL_SECTIONS {
            if !(wants(name) || (name == "module_list" && wants("modules"))) {
                continue;
            }
            sections.push(match name {
                "server" => self.info_server(),
                "tls" => "# TLS\r\ntls_server_cert_serial:none\r\ntls_server_cert_expires_in_seconds:0\r\ntls_client_cert_serial:none\r\ntls_client_cert_expires_in_seconds:0\r\ntls_ca_cert_serial:none\r\ntls_ca_cert_expires_in_seconds:0\r\n".to_string(),
                "clients" => self.info_clients(replica),
                "memory" => self.info_memory(),
                "persistence" => self.info_persistence(),
                "stats" => self.info_stats(),
                "replication" => self.info_replication(),
                "cpu" => "# CPU\r\nused_cpu_sys:0.000000\r\nused_cpu_user:0.000000\r\nused_cpu_sys_children:0.000000\r\nused_cpu_user_children:0.000000\r\nused_cpu_sys_main_thread:0.000000\r\nused_cpu_user_main_thread:0.000000\r\nused_active_time_main_thread:0.000000\r\n".to_string(),
                "module_list" => "# Modules\r\nmodule:name=lua,ver=1,api=1,filters=0,usedby=[],using=[],options=[handle-repl-async-load|handle-atomic-slot-migration]\r\n".to_string(),
                "commandstats" => self.info_commandstats(),
                "errorstats" => self.info_errorstats(),
                "latencystats" => "# Latencystats\r\n".to_string(),
                "cluster" => "# Cluster\r\ncluster_enabled:0\r\n".to_string(),
                "cluster_info" => "# Cluster Info\r\n".to_string(),
                "scriptingengines" => "# Scripting Engines\r\nengines_count:1\r\nengines_total_used_memory:69632\r\nengines_total_memory_overhead:56\r\nengine_0:name=LUA,module=lua,abi_version=4,used_memory=69632,memory_overhead=56\r\n".to_string(),
                "keyspace" => self.info_keyspace(),
                _ => continue,
            });
        }
        bulk(sections.join(SECTION_JOIN).as_bytes())
    }

    fn info_server(&self) -> String {
        let uptime = self.started_at.elapsed().as_secs();
        let executable = std::env::current_exe()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default();
        let hz = self.config_text("hz", "10");
        format!(
            "# Server\r\nredis_version:{REDIS_VERSION}\r\nserver_name:ferrokv\r\nferrokv_version:{FERROKV_VERSION}\r\nvalkey_version:{VALKEY_VERSION}\r\nvalkey_release_stage:ga\r\nredis_git_sha1:{GIT_SHA1}\r\nredis_git_dirty:{GIT_DIRTY}\r\nredis_build_id:{BUILD_ID}\r\nserver_mode:standalone\r\nos:{}\r\narch_bits:{}\r\nmonotonic_clock:monotonic\r\nmultiplexing_api:epoll\r\ngcc_version:{RUSTC_VERSION}\r\nrustc_version:{RUSTC_VERSION}\r\nprocess_id:{}\r\nprocess_supervised:no\r\nrun_id:{}\r\ntcp_port:{}\r\nserver_time_usec:{}\r\nuptime_in_seconds:{uptime}\r\nuptime_in_days:{}\r\nhz:{hz}\r\nconfigured_hz:{hz}\r\nclients_hz:{hz}\r\nlru_clock:{}\r\nexecutable:{executable}\r\nconfig_file:\r\nio_threads_active:0\r\navailability_zone:\r\nlistener0:name=tcp,bind=127.0.0.1,port={}\r\n",
            uname_string(),
            usize::BITS,
            std::process::id(),
            run_id(),
            self.port,
            unix_ms() * 1000,
            uptime / 86_400,
            (unix_ms() / 1000) & 0x00ff_ffff,
            self.port,
        )
    }

    fn info_clients(&self, replica: bool) -> String {
        // The executing client is not in the map while a command runs.
        let normal = self.clients.values().filter(|c| !c.replica).count() + usize::from(!replica);
        format!(
            "# Clients\r\nconnected_clients:{normal}\r\ncluster_connections:0\r\nmaxclients:{}\r\nclient_recent_max_input_buffer:0\r\nclient_recent_max_output_buffer:0\r\nblocked_clients:{}\r\ntracking_clients:0\r\npubsub_clients:0\r\nwatching_clients:{}\r\nclients_in_timeout_table:{}\r\ntotal_watched_keys:{}\r\ntotal_blocking_keys:{}\r\ntotal_blocking_keys_on_nokey:0\r\npaused_reason:{}\r\npaused_actions:{}\r\npaused_timeout_milliseconds:{}\r\n",
            self.config_text("maxclients", "10000"),
            self.blocked_clients(),
            self.watching_clients(),
            self.clients_in_timeout_table(),
            self.total_watched_keys(),
            self.total_blocking_keys(),
            self.pause_info().0,
            self.pause_info().1,
            self.pause_info().2,
        )
    }

    // port of valkey-9.1.2 server.c:genValkeyInfoString (memory)
    fn info_memory(&self) -> String {
        let total = system_memory_size();
        let maxmemory: u64 = self.config_text("maxmemory", "0").parse().unwrap_or(0);
        // port of valkey-9.1.2 server.c:genValkeyInfoString (used_memory is the bytes the
        // allocator accounts, see alloc-acct; 0 when the binary does not install it)
        static PEAK: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let used = alloc_acct::used_bytes();
        let peak = PEAK
            .fetch_max(used, std::sync::atomic::Ordering::Relaxed)
            .max(used);
        // port of valkey-9.1.2 server.c:genValkeyInfoString (lazyfree): the pending count
        // is live (objects queued on the bio thread), the freed count is cumulative and
        // CONFIG RESETSTAT clears it. `used_memory` still counts pending frees: the
        // allocator only releases them when the bio thread frees. Under the
        // `snapshot-thread` build these counters do not count retired frees: deletes
        // retire to the reader instead (ADR-0007), and the reader frees off the
        // executor without touching this queue (see `lazyfree::pending`).
        // FT-1 (4c-B): the actual allocator, not a compile-time constant.
        let alloc_name = alloc_acct::allocator_name();
        let text = format!(
            "# Memory\r\nused_memory:0\r\nused_memory_human:0B\r\nused_memory_rss:0\r\nused_memory_rss_human:0B\r\nused_memory_peak:0\r\nused_memory_peak_human:0B\r\nused_memory_peak_perc:0.00%\r\nused_memory_overhead:0\r\nused_memory_startup:0\r\nused_memory_dataset:0\r\nused_memory_dataset_perc:0.00%\r\nallocator_allocated:0\r\nallocator_active:0\r\nallocator_resident:0\r\nallocator_muzzy:0\r\ntotal_system_memory:{total}\r\ntotal_system_memory_human:{}\r\nused_memory_lua:0\r\nused_memory_vm_eval:0\r\nused_memory_lua_human:0B\r\nused_memory_scripts_eval:0\r\nnumber_of_cached_scripts:0\r\nnumber_of_functions:0\r\nnumber_of_libraries:0\r\nused_memory_vm_functions:0\r\nused_memory_vm_total:0\r\nused_memory_vm_total_human:0B\r\nused_memory_functions:0\r\nused_memory_scripts:0\r\nused_memory_scripts_human:0B\r\nmaxmemory:{maxmemory}\r\nmaxmemory_human:{}\r\nmaxmemory_policy:{}\r\nallocator_frag_ratio:0.00\r\nallocator_frag_bytes:0\r\nallocator_rss_ratio:0.00\r\nallocator_rss_bytes:0\r\nrss_overhead_ratio:0.00\r\nrss_overhead_bytes:0\r\nmem_fragmentation_ratio:0.00\r\nmem_fragmentation_bytes:0\r\nmem_not_counted_for_evict:0\r\nmem_replication_backlog:0\r\nmem_total_replication_buffers:0\r\nmem_replicas_repl_buffer:0\r\nmem_clients_slaves:0\r\nmem_clients_normal:0\r\nmem_cluster_links:0\r\nmem_cluster_slot_import:0\r\nmem_cluster_slot_export:0\r\nmem_aof_buffer:0\r\nmem_allocator:{alloc_name}\r\nmem_overhead_db_hashtable_rehashing:0\r\nactive_defrag_running:0\r\nlazyfree_pending_objects:{}\r\nlazyfreed_objects:{}\r\n",
            bytes_to_human(total),
            bytes_to_human(maxmemory),
            self.config_text("maxmemory-policy", "noeviction"),
            keyspace::lazyfree::pending(),
            keyspace::lazyfree::freed(),
        );
        text.replacen(
            "used_memory:0\r\nused_memory_human:0B",
            &format!(
                "used_memory:{used}\r\nused_memory_human:{}",
                bytes_to_human(used as u64)
            ),
            1,
        )
        .replacen(
            "used_memory_peak:0\r\nused_memory_peak_human:0B",
            &format!(
                "used_memory_peak:{peak}\r\nused_memory_peak_human:{}",
                bytes_to_human(peak as u64)
            ),
            1,
        )
        .replacen(
            "mem_overhead_db_hashtable_rehashing:0\r\n",
            &format!(
                "mem_overhead_db_hashtable_rehashing:0\r\ndb_large_index_bytes:{}\r\n",
                self.store.large_index_bytes()
            ),
            1,
        )
    }

    pub(super) fn info_persistence(&self) -> String {
        let start_secs = unix_ms() / 1000 - self.started_at.elapsed().as_secs() as i64;
        let enabled = self.aof.is_some() as u8;
        let loading = self.loading as u8;
        let write_status = if self.aof.as_ref().is_none_or(aof::Aof::last_write_status_ok) {
            "ok"
        } else {
            "err"
        };
        // port of valkey-9.1.2 server.c:genValkeyInfoString (persistence)
        let mut info = format!(
            "# Persistence\r\nloading:{loading}\r\nasync_loading:0\r\ncurrent_cow_peak:0\r\ncurrent_cow_size:0\r\ncurrent_cow_size_age:0\r\ncurrent_fork_perc:0.00\r\ncurrent_save_keys_processed:0\r\ncurrent_save_keys_total:0\r\nrdb_changes_since_last_save:0\r\nrdb_bgsave_in_progress:0\r\nrdb_last_save_time:{start_secs}\r\nrdb_last_bgsave_status:ok\r\nrdb_last_bgsave_time_sec:-1\r\nrdb_current_bgsave_time_sec:-1\r\nrdb_saves:0\r\nrdb_last_cow_size:0\r\nsnapshot_backpressure_skipped_ticks:0\r\nsnapshot_writer_bytes:0\r\nrdb_last_load_keys_expired:0\r\nrdb_last_load_keys_loaded:0\r\naof_enabled:{enabled}\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\naof_last_rewrite_time_sec:-1\r\naof_current_rewrite_time_sec:-1\r\naof_last_bgrewrite_status:ok\r\naof_rewrites:0\r\naof_rewrites_consecutive_failures:0\r\naof_last_write_status:{write_status}\r\naof_last_cow_size:0\r\nmodule_fork_in_progress:0\r\nmodule_fork_last_cow_size:0\r\nslot_migration_fork_in_progress:0\r\n"
        );
        info = info
            .replace(
                "current_save_keys_processed:0",
                &format!("current_save_keys_processed:{}", self.snapshot_processed()),
            )
            .replace(
                "current_save_keys_total:0",
                &format!("current_save_keys_total:{}", self.snapshot_total()),
            )
            .replace(
                "rdb_changes_since_last_save:0",
                &format!(
                    "rdb_changes_since_last_save:{}",
                    self.rdb_changes_since_last_save
                ),
            )
            .replace(
                "rdb_bgsave_in_progress:0",
                &format!(
                    "rdb_bgsave_in_progress:{}",
                    u8::from(self.snapshot_active())
                ),
            )
            .replace(
                &format!("rdb_last_save_time:{start_secs}"),
                &format!("rdb_last_save_time:{}", self.rdb_last_save_time),
            )
            .replace(
                "rdb_last_bgsave_status:ok",
                if self.rdb_last_bgsave_ok {
                    "rdb_last_bgsave_status:ok"
                } else {
                    "rdb_last_bgsave_status:err"
                },
            )
            .replace(
                "rdb_last_bgsave_time_sec:-1",
                &format!("rdb_last_bgsave_time_sec:{}", self.rdb_last_bgsave_time_sec),
            )
            .replace(
                "rdb_current_bgsave_time_sec:-1",
                &format!("rdb_current_bgsave_time_sec:{}", self.snapshot_seconds()),
            )
            .replace("rdb_saves:0", &format!("rdb_saves:{}", self.rdb_saves))
            .replace(
                "rdb_last_load_keys_expired:0",
                &format!("rdb_last_load_keys_expired:{}", self.rdb_last_load.expired),
            )
            .replace(
                "rdb_last_load_keys_loaded:0",
                &format!("rdb_last_load_keys_loaded:{}", self.rdb_last_load.loaded),
            )
            .replace(
                "snapshot_backpressure_skipped_ticks:0",
                &format!(
                    "snapshot_backpressure_skipped_ticks:{}\r\nsnapshot_hardcap_blocked_ticks:{}",
                    self.snapshot_backpressure_skipped_ticks,
                    self.snapshot_hardcap_blocked_ticks
                ),
            )
            .replace(
                "snapshot_writer_bytes:0\r\n",
                &{
                    // FerroKV-specific, not Valkey fields (the second-thread traversal).
                    let [sync, waits, wait_max_us, peak, uncharged_peak] = self.snapshot_counters();
                    let (orphans, orphan_peak) = keyspace::list::snapshot_orphan_bytes();
                    // ADR-0010 (c) step 4b observability. Per-run counters are
                    // reset at BGSAVE start; the "last" fields keep the last
                    // run; the peaks and pump/L1 maxima are read from the view's
                    // relaxed per-run counters. `snapshot_retired_bytes_peak`
                    // is 0 outside the thread build (no control to read).
                    // The two T_last values are FerroKV-only too, so they live
                    // here beside the snapshot fields rather than in Valkey's
                    // Stats section, whose key set must stay identical.
                    let m = keyspace::snapshot_metrics();
                    let iter_hist = self
                        .snapshot_iter_hist
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(",");
                    let iter_median = self.snapshot_iter_median_us();
                    format!(
                        "snapshot_writer_bytes:{}\r\nsnapshot_clone_bytes:{}\r\nsnapshot_clone_pin_bytes:{}\r\nsnapshot_clones_open:{}\r\nsnapshot_clone_bytes_peak:{}\r\nsnapshot_clone_pin_bytes_peak:{}\r\nsnapshot_sync_records:{sync}\r\nsnapshot_limit_waits:{waits}\r\nsnapshot_limit_wait_max_us:{wait_max_us}\r\nsnapshot_retired_peak_bytes:{peak}\r\nsnapshot_retired_bytes_peak:{peak}\r\nsnapshot_uncharged_retired_peak_bytes:{uncharged_peak}\r\nsnapshot_orphan_bytes:{orphans}\r\nsnapshot_orphan_bytes_peak:{orphan_peak}\r\nsnapshot_l1_stalls:{}\r\nsnapshot_l1_stall_max_us:{}\r\nsnapshot_l1_capture_max_bytes:{}\r\nsnapshot_l1_capture_max_entries:{}\r\nsnapshot_pump_us:{}\r\nsnapshot_pump_calls:{}\r\nsnapshot_pump_wait_calls:{}\r\nsnapshot_run_elapsed_us:{}\r\nsnapshot_clone_done_us:{}\r\nsnapshot_pump_us_at_clone_done:{}\r\nsnapshot_traversal_us:{}\r\nsnapshot_traversal_done_us:{}\r\nsnapshot_copy_step_max_us:{}\r\nsnapshot_copy_step_max_pump_wall_us:{}\r\nsnapshot_copy_step_max_pump_cpu_us:{}\r\nsnapshot_copy_step_max_pump_nvcsw:{}\r\nsnapshot_copy_step_max_pump_nivcsw:{}\r\nsnapshot_copy_step_max_unpreempted_us:{}\r\nsnapshot_pump_call_max_us:{}\r\nsnapshot_pump_ahead_gated:{}\r\nsnapshot_iter_pump_capture_max_us:{}\r\nsnapshot_iter_hist:{}\r\nsnapshot_iter_median_us:{}\r\nsnapshot_last_start_us:{}\r\nsnapshot_last_attach_us:{}\r\nsnapshot_last_clones_attached:{}\r\nsnapshot_last_attached_bytes:{}\r\nsnapshot_last_attached_buckets:{}\r\nsnapshot_last_attached_entries:{}\r\nsnapshot_clones_touched:{}\r\nsnapshot_clone_entries_copied:{}\r\nsnapshot_hard_expand_kills:{}\r\nsnapshot_hard_expand_kill_fill_pct:{}\r\nsnapshot_eventloop_iter_max_us:{}\r\nsnapshot_eventloop_iters_over_10ms:{}\r\neventloop_last_iter_us:{}\r\nsnapshot_t_last_work_us:{}\r\n",
                        self.snapshot_writer_bytes(),
                        self.snapshot_clone_bytes(),
                        self.snapshot_clone_pin_bytes(),
                        self.snapshot_clones_open(),
                        m.clone_bytes_peak,
                        m.clone_pin_bytes_peak,
                        m.l1_stalls,
                        m.l1_stall_max_us,
                        m.l1_capture_max_bytes,
                        m.l1_capture_max_entries,
                        m.pump_total_ns / 1_000,
                        m.pump_calls,
                        m.pump_wait_calls,
                        self.snapshot_run_elapsed_us(),
                        self.snapshot_clone_done_us(),
                        self.snapshot_pump_us_at_clone_done,
                        self.snapshot_traversal_us(),
                        self.snapshot_traversal_done_us,
                        m.copy_step_max_us,
                        m.copy_step_max_pump_wall_us,
                        m.copy_step_max_pump_cpu_us,
                        m.copy_step_max_pump_nvcsw,
                        m.copy_step_max_pump_nivcsw,
                        m.copy_step_max_unpreempted_us,
                        m.pump_call_max_us,
                        m.pump_ahead_gated,
                        self.snapshot_iter_pump_capture_max_us,
                        iter_hist,
                        iter_median,
                        self.snapshot_last_start_us,
                        self.snapshot_last_attach_us,
                        self.snapshot_last_clones_attached,
                        self.snapshot_last_attached_bytes,
                        self.snapshot_last_attached_buckets,
                        self.snapshot_last_attached_entries,
                        m.clones_touched,
                        m.clone_entries_copied,
                        m.hard_expand_kills,
                        m.hard_expand_kill_fill_pct,
                        self.snapshot_eventloop_iter_max_us,
                        self.snapshot_eventloop_iters_over_10ms,
                        self.eventloop_last_iter_us,
                        self.snapshot_t_last_work_us,
                    )
                },
            );
        if let Some(aof) = &self.aof {
            let _ = write!(
                info,
                "aof_current_size:{}\r\naof_base_size:{}\r\naof_pending_rewrite:0\r\naof_buffer_length:{}\r\naof_pending_bio_fsync:{}\r\naof_delayed_fsync:{}\r\n",
                aof.current_size(),
                aof.base_size(),
                aof.pending_len(),
                aof.pending_bio_fsync(),
                aof.delayed_fsync(),
            );
        }
        // ADR-0010 (c) step 4e-2h: the feature-gated disabled-counter proof
        // omits the named field entirely (never writes it as 0).
        #[cfg(feature = "gate-negative-hooks")]
        let info = self.gate_negative.filter_info(info);
        info
    }

    fn info_stats(&self) -> String {
        let text = format!(
            "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\ninstantaneous_ops_per_sec:0\r\ntotal_net_input_bytes:0\r\ntotal_net_output_bytes:0\r\ntotal_net_repl_input_bytes:0\r\ntotal_net_repl_output_bytes:0\r\ntotal_net_cluster_slot_import_bytes:0\r\ntotal_net_cluster_slot_export_bytes:0\r\ninstantaneous_input_kbps:0.00\r\ninstantaneous_output_kbps:0.00\r\ninstantaneous_input_repl_kbps:0.00\r\ninstantaneous_output_repl_kbps:0.00\r\nrejected_connections:0\r\nsync_full:0\r\nsync_partial_ok:0\r\nsync_partial_err:0\r\nexpired_keys:{}\r\nexpired_fields:{}\r\nexpired_stale_perc:0.00\r\nexpired_keys_with_volatile_items_stale_perc:0.00\r\nexpired_time_cap_reached_count:0\r\nexpire_cycle_cpu_milliseconds:{}\r\nevicted_keys:0\r\nevicted_clients:0\r\nevicted_scripts:0\r\ntotal_eviction_exceeded_time:0\r\ncurrent_eviction_exceeded_time:0\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\npubsub_channels:0\r\npubsub_patterns:0\r\npubsubshard_channels:0\r\nlatest_fork_usec:0\r\ntotal_forks:0\r\nmigrate_cached_sockets:0\r\nslave_expires_tracked_keys:0\r\nactive_defrag_hits:0\r\nactive_defrag_misses:0\r\nactive_defrag_key_hits:0\r\nactive_defrag_key_misses:0\r\ntotal_active_defrag_time:0\r\ncurrent_active_defrag_time:0\r\ntracking_total_keys:0\r\ntracking_total_items:0\r\ntracking_total_prefixes:0\r\nunexpected_error_replies:0\r\ntotal_error_replies:{}\r\ndump_payload_sanitizations:0\r\ntotal_reads_processed:0\r\ntotal_writes_processed:0\r\nio_threaded_reads_processed:0\r\nio_threaded_writes_processed:0\r\nio_threaded_freed_objects:0\r\nio_threaded_accept_processed:0\r\nio_threaded_poll_processed:0\r\nio_threaded_total_prefetch_batches:0\r\nio_threaded_total_prefetch_entries:0\r\nclient_query_buffer_limit_disconnections:0\r\nclient_output_buffer_limit_disconnections:0\r\nreply_buffer_shrinks:0\r\nreply_buffer_expands:0\r\neventloop_cycles:1\r\neventloop_duration_sum:1\r\neventloop_duration_cmd_sum:1\r\ninstantaneous_eventloop_cycles_per_sec:1\r\ninstantaneous_eventloop_duration_usec:1\r\nacl_access_denied_auth:0\r\nacl_access_denied_cmd:0\r\nacl_access_denied_key:0\r\nacl_access_denied_channel:0\r\nacl_access_denied_tls_cert:0\r\nacl_access_denied_db:0\r\n",
            self.total_connections_received,
            self.total_commands,
            self.expired_keys,
            self.expired_fields,
            self.expire_cycle_cpu_milliseconds,
            self.hits,
            self.misses,
            self.total_error_replies,
        );
        // port of valkey-9.1.2 server.c:genValkeyInfoString (Stats). These are
        // REAL cumulative/moving values (ADR-0010 (c) step 4b), not the old
        // hardcoded 1s:
        // - eventloop_cycles = completed iterations;
        // - eventloop_duration_sum = cumulative iteration usec (`latency.c`);
        // - eventloop_duration_cmd_sum = cumulative top-level command usec;
        // - instantaneous_eventloop_cycles_per_sec / _duration_usec = the
        //   mean of the last 16 100 ms windows (`trackInstantaneousMetric`).
        text.replacen(
            "eventloop_cycles:1",
            &format!("eventloop_cycles:{}", self.eventloop_cycles),
            1,
        )
        .replacen(
            "eventloop_duration_sum:1",
            &format!("eventloop_duration_sum:{}", self.eventloop_duration_sum_us),
            1,
        )
        .replacen(
            "eventloop_duration_cmd_sum:1",
            &format!(
                "eventloop_duration_cmd_sum:{}",
                self.eventloop_duration_cmd_sum_us
            ),
            1,
        )
        .replacen(
            "instantaneous_eventloop_cycles_per_sec:1",
            &format!(
                "instantaneous_eventloop_cycles_per_sec:{}",
                self.inst_eventloop_cycles.average()
            ),
            1,
        )
        .replacen(
            "instantaneous_eventloop_duration_usec:1",
            &format!(
                "instantaneous_eventloop_duration_usec:{}",
                self.inst_eventloop_duration.average()
            ),
            1,
        )
    }

    fn info_replication(&self) -> String {
        let replicas = self.clients.values().filter(|c| c.replica).count();
        format!(
            "# Replication\r\nrole:master\r\nconnected_slaves:{replicas}\r\nreplicas_waiting_psync:0\r\nmaster_failover_state:no-failover\r\nmaster_replid:0000000000000000000000000000000000000000\r\nmaster_replid2:0000000000000000000000000000000000000000\r\nmaster_repl_offset:0\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:0\r\nrepl_backlog_size:10485760\r\nrepl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0\r\n"
        )
    }

    // port of valkey-9.1.2 server.c:genValkeyInfoStringCommandStats
    fn info_commandstats(&self) -> String {
        let mut out = String::from("# Commandstats\r\n");
        for (name, stat) in &self.stats {
            if stat.calls == 0 && stat.failed == 0 && stat.rejected == 0 {
                continue;
            }
            let per_call = if stat.calls == 0 {
                0.0
            } else {
                stat.usec as f64 / stat.calls as f64
            };
            let _ = write!(
                out,
                "cmdstat_{name}:calls={},usec={},usec_per_call={per_call:.2},rejected_calls={},failed_calls={}\r\n",
                stat.calls, stat.usec, stat.rejected, stat.failed
            );
        }
        out
    }

    fn info_errorstats(&self) -> String {
        let mut out = String::from("# Errorstats\r\n");
        let mut counts: Vec<_> = self.error_stats.iter().collect();
        counts.sort_unstable_by_key(|(category, _)| *category);
        for (category, count) in counts {
            let _ = write!(
                out,
                "errorstat_{}:count={count}\r\n",
                String::from_utf8_lossy(category)
            );
        }
        out
    }

    // port of valkey-9.1.2 server.c:genValkeyInfoString (keyspace section,
    // server.c:6735-6751): keys/expires/keys_with_volatile_items are O(1)
    // table sizes and avg_ttl is the running estimate the active-expire
    // sampler keeps (`expire.c:activeExpireCycle`, expire.c:52-53 and
    // 270-396). This function never walks the keyspace.
    fn info_keyspace(&mut self) -> String {
        let mut out = String::from("# Keyspace\r\n");
        for index in 0..DB_COUNT {
            let db = self.store.db(index as u32).unwrap();
            let keys = db.len();
            let volatile = db.volatile_count();
            let expires = db.expire_count();
            let avg_ttl = db.avg_ttl();
            if keys > 0 || expires > 0 {
                let _ = write!(
                    out,
                    "db{index}:keys={keys},expires={expires},avg_ttl={avg_ttl},keys_with_volatile_items={volatile}\r\n"
                );
            }
        }
        out
    }
}

#[cfg(test)]
mod keyspace_info_tests {
    use super::*;
    #[cfg(not(debug_assertions))]
    use std::time::{Duration, Instant};

    fn seed(server: &mut Server, n: u32, ttl_ms: Option<i64>) {
        let now = server.now_ms;
        let db = server.store.db(0).unwrap();
        for i in 0..n {
            let key = format!("key:{i}");
            let expire = ttl_ms.map(|ttl| now + ttl);
            db.set(key.as_bytes(), b"v", expire);
        }
    }

    // RED (release): the keyspace section on 1,000,000 keys stays O(1).
    // The old keyspace section walked every key and did a TTL lookup per key.
    // Only `INFO keyspace` is timed, so the `/proc` reads in the other default
    // sections (`Server`, `Memory`) cannot make this flaky.
    #[cfg(not(debug_assertions))]
    #[test]
    fn keyspace_info_on_a_million_keys_completes_within_a_millisecond() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        seed(&mut server, 1_000_000, Some(60_000));
        // Warm the allocator and the text formatting; the sample is the median
        // of five calls, which stays well clear of scheduler noise while the
        // old O(N) section took seconds on this dataset.
        let _ = server.info_keyspace();
        let mut samples = [Duration::ZERO; 5];
        for sample in &mut samples {
            let started = Instant::now();
            let text = server.info_keyspace();
            *sample = started.elapsed();
            assert!(
                text.contains("db0:keys=1000000,expires=1000000"),
                "unexpected keyspace line: {text}"
            );
        }
        samples.sort_unstable();
        let median = samples[samples.len() / 2];
        assert!(
            median <= Duration::from_millis(1),
            "INFO keyspace on 1,000,000 keys took {median:?} (median)"
        );
    }

    // Debug: the section's work is independent of the key count. The old code
    // did one `Db::expire` lookup per key (plus a full scan), so this counter
    // would equal the key count there and stay zero here.
    #[test]
    fn keyspace_info_does_not_lookup_each_key() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        let n = 10_000u32;
        seed(&mut server, n, Some(60_000));
        server.store.db(0).unwrap().reset_expire_lookups();
        let text = server.info_keyspace();
        assert_eq!(
            server.store.db(0).unwrap().expire_lookups(),
            0,
            "INFO keyspace must not do a per-key TTL lookup"
        );
        assert!(
            text.contains(&format!(
                "db0:keys={n},expires={n},avg_ttl=0,keys_with_volatile_items=0"
            )),
            "unexpected keyspace line: {text}"
        );
    }

    // The avg_ttl estimate is maintained by the active-expire sampler, exactly
    // where Valkey keeps it; INFO only reads it (no walk, no lookups).
    #[test]
    fn active_expire_updates_the_keyspace_avg_ttl_estimate() {
        let mut server = Server::new();
        server.now_ms = 1_000_000;
        let ttl = 10_000;
        seed(&mut server, 200, Some(ttl));
        for _ in 0..10 {
            server.expire_cycle(true);
            if server.store.db(0).unwrap().avg_ttl() > 0 {
                break;
            }
        }
        let avg = server.store.db(0).unwrap().avg_ttl();
        assert!(
            (9_000..=ttl).contains(&avg),
            "expected an avg_ttl near {ttl}, got {avg}"
        );

        server.store.db(0).unwrap().reset_expire_lookups();
        let text = server.info_keyspace();
        assert_eq!(server.store.db(0).unwrap().expire_lookups(), 0);
        assert!(
            text.contains(&format!("avg_ttl={avg}")),
            "INFO should read the estimate directly: {text}"
        );

        server.now_ms += ttl + 1;
        for _ in 0..100 {
            if server.store.db(0).unwrap().expire_count() == 0 {
                break;
            }
            server.expire_cycle(true);
        }
        assert_eq!(server.store.db(0).unwrap().expire_count(), 0);
        // A cycle that sees the empty expires index clears the running estimate.
        server.expire_cycle(true);
        assert_eq!(server.store.db(0).unwrap().avg_ttl(), 0);
    }

    fn reset_key_touch_counters(server: &mut Server) {
        for index in 0..DB_COUNT {
            let db = server.store.db(index as u32).unwrap();
            db.reset_key_visits();
            db.reset_expire_lookups();
        }
    }

    fn key_touch_counters(server: &mut Server) -> (u64, u64) {
        let mut key_visits = 0;
        let mut expire_lookups = 0;
        for index in 0..DB_COUNT {
            let db = server.store.db(index as u32).unwrap();
            key_visits += db.key_visits();
            expire_lookups += db.expire_lookups();
        }
        (key_visits, expire_lookups)
    }

    fn assert_info_touches_no_keys(server: &mut Server, label: &str) {
        let (key_visits, expire_lookups) = key_touch_counters(server);
        assert_eq!(
            (key_visits, expire_lookups),
            (0, 0),
            "INFO {label} touched keys: key_visits={key_visits}, expire_lookups={expire_lookups}"
        );
    }

    // Structural, not timed: every INFO section must be O(1) in the key count.
    // The section names come from the server's own `ALL_SECTIONS` table, which
    // `info()` iterates for `all`/`everything`, so a section added later is
    // covered automatically. The counters are bumped by the one `KeyTable`
    // wrapper around `Db::keys`/`Db::expires`, so every per-key read, write and
    // scan step is counted without a per-accessor hook. The old keyspace
    // section did one `Db::expire` per key (and a full scan); with 10,000 TTL
    // keys both counters would be far from zero there.
    //
    // Scope limit, accepted: `Clients` computes `total_watched_keys`/
    // `total_blocking_keys` as `sum(map.len())` over the client maps
    // (`watch.rs`, `blocked.rs`), which is O(DB_COUNT) map lengths, not a key
    // walk. A `Db` counter cannot see it; it is not a keyspace scan and cannot
    // grow with the key count, so it is deliberately out of this guard.
    #[test]
    fn info_sections_touch_no_keys() {
        let mut server = Server::new();
        server.now_ms = unix_ms();
        let n = 10_000u32;
        seed(&mut server, n, Some(60_000));
        let info = |server: &mut Server, arg: Option<&str>| {
            let mut parts = vec![b"INFO".to_vec()];
            if let Some(arg) = arg {
                parts.push(arg.as_bytes().to_vec());
            }
            let _ = server.info(false, &parts);
        };

        for &section in ALL_SECTIONS.iter() {
            reset_key_touch_counters(&mut server);
            info(&mut server, Some(section));
            assert_info_touches_no_keys(&mut server, section);
        }
        for section in ["everything", "all"] {
            reset_key_touch_counters(&mut server);
            info(&mut server, Some(section));
            assert_info_touches_no_keys(&mut server, section);
        }
        reset_key_touch_counters(&mut server);
        info(&mut server, None);
        assert_info_touches_no_keys(&mut server, "default");
    }
}
