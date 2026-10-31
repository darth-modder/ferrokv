//! The post-command hook: `signalModifiedKey`, keyspace notifications, dirty and propagation
//! through one path (ADR-0007 section 7). Strings use it now; each collection type that moves
//! into the keyspace reports its events through the same calls.
use super::config::{
    NOTIFY_EXPIRED, NOTIFY_GENERIC, NOTIFY_KEYEVENT, NOTIFY_KEYSPACE, NOTIFY_STRING,
};
use super::*;

/// One keyspace event: the notification class and the event name.
pub(super) type Event = (u32, &'static str);

pub(super) const SET: Event = (NOTIFY_STRING, "set");
pub(super) const EXPIRE: Event = (NOTIFY_GENERIC, "expire");
pub(super) const PERSIST: Event = (NOTIFY_GENERIC, "persist");
pub(super) const DEL: Event = (NOTIFY_GENERIC, "del");
pub(super) const EXPIRED: Event = (NOTIFY_EXPIRED, "expired");
// port of valkey-9.1.2 db.c:dbReclaimExpiredFields: the active path emits
// `hexpired` with NOTIFY_EXPIRED (the sync hash paths use NOTIFY_HASH).
pub(super) const ACTIVE_EXPIRED: Event = (NOTIFY_EXPIRED, "hexpired");

impl Server {
    // port of valkey-9.1.2 notify.c:notifyKeyspaceEvent
    pub(super) fn notify_keyspace_event(&mut self, event: Event, key: &[u8], db: u32) {
        let (class, name) = event;
        // If notifications for this class of events are off, return ASAP.
        if self.notify_flags & class == 0 {
            return;
        }
        // __keyspace@<db>__:<key> <event> notifications.
        if self.notify_flags & NOTIFY_KEYSPACE != 0 {
            let mut channel = format!("__keyspace@{db}__:").into_bytes();
            channel.extend_from_slice(key);
            self.pubsub_publish(channel, name.as_bytes().to_vec());
        }
        // __keyevent@<db>__:<event> <key> notifications.
        if self.notify_flags & NOTIFY_KEYEVENT != 0 {
            let channel = format!("__keyevent@{db}__:{name}").into_bytes();
            self.pubsub_publish(channel, key.to_vec());
        }
    }

    // port of valkey-9.1.2 pubsub.c:pubsubPublishMessage
    // There are no subscribers yet: a message is dropped unless a test captures it.
    fn pubsub_publish(&mut self, channel: Vec<u8>, message: Vec<u8>) {
        if self.capture_published {
            self.published.push((channel, message));
        }
    }

    // port of valkey-9.1.2 db.c:signalModifiedKey
    // touchWatchedKey and trackingInvalidateKey have no consumers yet.
    pub(super) fn signal_modified_key(&mut self, db: u32, key: &[u8]) {
        self.touch_watched_key(db, key);
        self.modified_key_signals += 1;
    }

    /// The one path a write command reports through after it changed `key`: the key is
    /// signalled as modified, the keyspace events fire in order, the dirty counter moves by
    /// one change, and the command is propagated when something would read it.
    // port of valkey-9.1.2 db.c:signalModifiedKey
    // port of valkey-9.1.2 notify.c:notifyKeyspaceEvent
    // port of valkey-9.1.2 server.c:alsoPropagate
    pub(super) fn key_changed(
        &mut self,
        db: u32,
        key: &[u8],
        events: &[Event],
        build: impl FnOnce() -> Vec<Vec<u8>>,
    ) {
        self.signal_modified_key(db, key);
        for &event in events {
            self.notify_keyspace_event(event, key, db);
        }
        self.propagate_with(build);
    }

    /// One key of a multi-key command changed: signalled, notified, and counted in
    /// server.dirty (which moves once per key, not once per command), without propagating.
    // port of valkey-9.1.2 db.c:delGenericCommand (signalModifiedKey, notifyKeyspaceEvent
    // and server.dirty++ inside the key loop)
    pub(super) fn key_touched(&mut self, db: u32, key: &[u8], events: &[Event]) {
        self.signal_modified_key(db, key);
        for &event in events {
            self.notify_keyspace_event(event, key, db);
        }
        self.rdb_changes_since_last_save += 1;
    }

    /// As [`Server::key_changed`] for a command that changed several keys with one
    /// propagated command (MSET, MSETNX, DEL): every key is signalled and notified.
    pub(super) fn keys_changed<'a>(
        &mut self,
        db: u32,
        keys: impl IntoIterator<Item = &'a [u8]>,
        events: &[Event],
        build: impl FnOnce() -> Vec<Vec<u8>>,
    ) {
        for key in keys {
            self.key_touched(db, key, events);
        }
        self.propagate_uncounted(build);
    }

    /// A key removed by expiry or by a write whose deadline had already passed: the
    /// notification and the DEL/UNLINK propagation of `deleteExpiredKeyAndPropagate` and
    /// `deleteExpiredKeyFromOverwriteAndPropagate`.
    // port of valkey-9.1.2 db.c:deleteExpiredKeyAndPropagate
    // port of valkey-9.1.2 db.c:deleteExpiredKeyFromOverwriteAndPropagate
    // port of valkey-9.1.2 db.c:propagateDeletion
    ///
    /// `dirty` is true only where Valkey counts the deletion: the overwrite variant
    /// (`deleteExpiredKeyFromOverwriteAndPropagate`, `server.dirty++`). Lazy and active expiry
    /// (`deleteExpiredKeyAndPropagate`) never touch the counter.
    pub(super) fn key_deleted(&mut self, db: u32, key: Vec<u8>, event: Event, dirty: bool) {
        if dirty {
            self.rdb_changes_since_last_save += 1;
        }
        self.signal_modified_key(db, &key);
        self.notify_keyspace_event(event, &key, db);
        self.propagate_deletion(key);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    fn set(server: &mut Server, flags: &[u8]) {
        let args = vec![
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"notify-keyspace-events".to_vec(),
            flags.to_vec(),
        ];
        assert_eq!(server.config(&args), b"+OK\r\n");
    }

    #[test]
    fn keyspace_and_keyevent_channels_follow_notify_c() {
        let mut server = Server::new();
        server.capture_published = true;
        server.notify_keyspace_event(SET, b"k", 0);
        assert!(server.published.is_empty(), "off by default");
        set(&mut server, b"KEA");
        server.notify_keyspace_event(SET, b"k", 3);
        assert_eq!(
            server.published,
            vec![
                (b"__keyspace@3__:k".to_vec(), b"set".to_vec()),
                (b"__keyevent@3__:set".to_vec(), b"k".to_vec()),
            ]
        );
        server.published.clear();
        set(&mut server, b"E$");
        server.notify_keyspace_event(SET, b"k", 0);
        server.notify_keyspace_event(DEL, b"k", 0);
        assert_eq!(
            server.published,
            vec![(b"__keyevent@0__:set".to_vec(), b"k".to_vec())]
        );
        server.published.clear();
        set(&mut server, b"Kg");
        server.notify_keyspace_event(SET, b"k", 0);
        server.notify_keyspace_event(EXPIRE, b"k", 0);
        assert_eq!(
            server.published,
            vec![(b"__keyspace@0__:k".to_vec(), b"expire".to_vec())]
        );
    }

    pub(crate) fn run(server: &mut Server, client: &mut Client, parts: &[&[u8]]) -> Vec<u8> {
        server.process_command(client, Command(parts.iter().map(|p| p.to_vec()).collect()))
    }

    pub(crate) fn client() -> Client {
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
            mstate_inv_flags: 0,
            is_local: true,
            blocking: Default::default(),
        }
    }

    #[test]
    fn debug_is_gated_by_enable_debug_command() {
        let mut server = Server::new();
        let mut c = client();
        let parts: [&[u8]; 3] = [b"DEBUG", b"SET-ACTIVE-EXPIRE", b"1"];
        let reply = run(&mut server, &mut c, &parts);
        assert!(
            String::from_utf8_lossy(&reply).contains("DEBUG command not allowed"),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        // `local` admits the loopback test client.
        server
            .config
            .insert(b"enable-debug-command".to_vec(), b"local".to_vec());
        assert_eq!(run(&mut server, &mut c, &parts), b"+OK\r\n");
        server
            .config
            .insert(b"enable-debug-command".to_vec(), b"yes".to_vec());
        assert_eq!(run(&mut server, &mut c, &parts), b"+OK\r\n");
    }

    /// The events a command sequence fires, as `channel=message` for the keyevent channels.
    fn events(server: &Server) -> Vec<String> {
        server
            .published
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

    // The event names and classes of valkey-9.1.2 t_string.c, expire.c, db.c and bitops.c.
    #[test]
    fn string_commands_fire_the_valkey_events_in_order() {
        let mut server = Server::new();
        server.capture_published = true;
        set(&mut server, b"KEA");
        let mut c = client();
        let cases: &[(&[&[u8]], &[&str])] = &[
            (&[b"SET", b"k", b"v"], &["set:k"]),
            (&[b"SET", b"k", b"v", b"EX", b"100"], &["set:k", "expire:k"]),
            (&[b"SET", b"k", b"v", b"KEEPTTL"], &["set:k"]),
            (&[b"SETEX", b"k", b"100", b"v"], &["set:k", "expire:k"]),
            (&[b"SETNX", b"n", b"v"], &["set:n"]),
            (&[b"SETNX", b"n", b"v"], &[]),
            (&[b"GETSET", b"k", b"w"], &["set:k"]),
            (&[b"APPEND", b"k", b"x"], &["append:k"]),
            (&[b"SETRANGE", b"k", b"0", b"zz"], &["setrange:k"]),
            (&[b"INCR", b"i"], &["incrby:i"]),
            (&[b"DECR", b"i"], &["incrby:i"]),
            (&[b"INCRBYFLOAT", b"f", b"1.5"], &["incrbyfloat:f"]),
            (&[b"SETBIT", b"b", b"7", b"1"], &["setbit:b"]),
            (&[b"MSET", b"m1", b"1", b"m2", b"2"], &["set:m1", "set:m2"]),
            (&[b"EXPIRE", b"n", b"100"], &["expire:n"]),
            (&[b"PERSIST", b"n"], &["persist:n"]),
            (&[b"PERSIST", b"n"], &[]),
            (&[b"GETEX", b"n", b"EX", b"50"], &["expire:n"]),
            (&[b"GETEX", b"n", b"PERSIST"], &["persist:n"]),
            (
                &[b"RENAME", b"n", b"n2"],
                &["rename_from:n", "rename_to:n2"],
            ),
            (&[b"COPY", b"n2", b"n3"], &["copy_to:n3"]),
            (&[b"GETDEL", b"n3"], &["del:n3"]),
            (&[b"DEL", b"n2", b"missing", b"m1"], &["del:n2", "del:m1"]),
            (&[b"DEL", b"missing"], &[]),
            (&[b"EXPIRE", b"m2", b"-5"], &["expired:m2"]),
            (&[b"SET", b"gone", b"v"], &["set:gone"]),
            (&[b"SET", b"gone", b"v", b"PXAT", b"1"], &["expired:gone"]),
        ];
        for (command, expected) in cases {
            server.published.clear();
            run(&mut server, &mut c, command);
            assert_eq!(
                events(&server),
                *expected,
                "{}",
                String::from_utf8_lossy(&command.join(&b' '))
            );
        }
        // Both channels carry every event while K and E are set.
        server.published.clear();
        run(&mut server, &mut c, &[b"SET", b"x", b"y"]);
        assert_eq!(
            server.published,
            vec![
                (b"__keyspace@0__:x".to_vec(), b"set".to_vec()),
                (b"__keyevent@0__:set".to_vec(), b"x".to_vec()),
            ]
        );
    }

    // One path: modified-key signal, event, dirty and propagation; dirty moves even when
    // nobody would read the propagated command.
    #[test]
    fn the_hook_signals_the_key_and_counts_dirty_without_a_propagation_consumer() {
        let mut quiet = Server::new();
        quiet.capture_propagation = false;
        let mut c = client();
        run(&mut quiet, &mut c, &[b"SET", b"k", b"v"]);
        run(&mut quiet, &mut c, &[b"INCR", b"i"]);
        run(&mut quiet, &mut c, &[b"DEL", b"k"]);
        run(&mut quiet, &mut c, &[b"DEL", b"k"]); // nothing deleted: no change
        assert_eq!(quiet.rdb_changes_since_last_save, 3);
        assert_eq!(quiet.modified_key_signals, 3);
        assert!(quiet.propagated.is_empty());
        let mut loud = Server::new();
        run(&mut loud, &mut c, &[b"SET", b"k", b"v"]);
        assert_eq!(loud.rdb_changes_since_last_save, 1);
        assert_eq!(loud.propagated.last().unwrap()[0], b"SET".to_vec());
    }

    // port of valkey-9.1.2 db.c:deleteExpiredKeyAndPropagate (no dirty) and
    // db.c:deleteExpiredKeyFromOverwriteAndPropagate (dirty++)
    #[test]
    fn expiry_does_not_count_as_dirty_but_the_overwrite_variant_does() {
        let mut server = Server::new();
        let mut c = client();
        for k in [&b"a"[..], b"b", b"c"] {
            run(&mut server, &mut c, &[b"SET", k, b"v", b"PX", b"1"]);
        }
        assert_eq!(server.rdb_changes_since_last_save, 3);
        server.now_ms += 10;
        run(&mut server, &mut c, &[b"GET", b"a"]); // lazy expiry
        server.expire_cycle(true);
        assert_eq!(
            server.rdb_changes_since_last_save, 3,
            "expiry leaves dirty alone"
        );
        assert!(
            server
                .propagated
                .iter()
                .any(|c| c[0] == b"UNLINK".to_vec() || c[0] == b"DEL".to_vec())
        );
        run(&mut server, &mut c, &[b"SET", b"x", b"v"]);
        assert_eq!(server.rdb_changes_since_last_save, 4);
        run(&mut server, &mut c, &[b"SET", b"x", b"v", b"PXAT", b"1"]);
        assert_eq!(
            server.rdb_changes_since_last_save, 5,
            "the overwrite variant counts"
        );
    }

    // port of valkey-9.1.2 db.c:delGenericCommand: the del event of `a` fires inside the key
    // loop, before the expired event of the later key `b`.
    #[test]
    fn del_fires_each_key_event_after_its_deletion() {
        let mut server = Server::new();
        server.capture_published = true;
        set(&mut server, b"KEA");
        let mut c = client();
        run(&mut server, &mut c, &[b"SET", b"a", b"1"]);
        run(&mut server, &mut c, &[b"SET", b"b", b"1", b"PX", b"1"]);
        server.published.clear();
        server.now_ms += 10;
        assert_eq!(run(&mut server, &mut c, &[b"DEL", b"a", b"b"]), b":1\r\n");
        assert_eq!(events(&server), vec!["del:a", "expired:b"]);
    }

    #[test]
    fn multi_key_commands_count_dirty_per_key() {
        let mut server = Server::new();
        let mut c = client();
        run(
            &mut server,
            &mut c,
            &[b"MSET", b"a", b"1", b"b", b"2", b"c", b"3"],
        );
        assert_eq!(server.rdb_changes_since_last_save, 3);
        run(&mut server, &mut c, &[b"MSETNX", b"d", b"1", b"e", b"2"]);
        assert_eq!(server.rdb_changes_since_last_save, 5);
        run(&mut server, &mut c, &[b"DEL", b"a", b"b", b"zz"]);
        assert_eq!(server.rdb_changes_since_last_save, 7);
        run(&mut server, &mut c, &[b"UNLINK", b"c", b"d"]);
        assert_eq!(server.rdb_changes_since_last_save, 9);
    }

    #[test]
    fn expired_keys_notify_on_lazy_and_active_expiry() {
        let mut server = Server::new();
        server.capture_published = true;
        set(&mut server, b"KEA");
        server.now_ms = unix_ms();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"old", b"v", Some(server.now_ms - 1));
        let mut c = client();
        run(&mut server, &mut c, &[b"GET", b"old"]);
        assert_eq!(events(&server), vec!["expired:old"]);
        server.published.clear();
        server
            .store
            .db(0)
            .unwrap()
            .set(b"old2", b"v", Some(server.now_ms - 1));
        server.expire_cycle(true);
        assert_eq!(events(&server), vec!["expired:old2"]);
    }
}
