//! Real-code tests of the spine-view lifecycle (ADR-0008, review 2b H1 and M1): the executor must
//! not stall behind a view when it deletes or overwrites a visited list, and the abort, panic and
//! refused-push paths must free every leaf exactly once and return the orphan bytes to 0.
//!
//! The orphan counters are process-global. Every test here holds `Config` (a process-wide lock
//! shared with the other list tests), and the check script runs tests one process each (nextest).
use super::*;
use crate::list::*;
use crate::list_tests::{Config, push_all};
use encodings::quicklist as qlist;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) struct Gated(pub Arc<Mutex<Vec<Record>>>, pub Arc<AtomicBool>);
impl SnapshotSink for Gated {
    fn record(&mut self, record: Record) {
        self.0.lock().unwrap().push(record);
    }
    fn backpressured(&self) -> bool {
        self.1.load(Ordering::Acquire)
    }
}

pub(crate) fn body_of(db: &mut Db, key: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    db.object(key).unwrap().rdb_save(&mut body);
    body
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Del,
    Set,
}
#[derive(Clone, Copy, Debug)]
enum Claimant {
    /// The executor claims the list (LPUSH); the reader is held back through the op.
    ExecutorGated,
    /// The executor claims the list, the reader is released at once and the op follows (the
    /// review's probe).
    ExecutorProbe,
    /// The reader claims the list and is encoding the view when the op runs.
    Reader,
}

/// The review's probe: a 400k x 100 B list (30k in a debug build), a snapshot, then LPUSH and a
/// DEL or SET. The op must neither wait behind the view encode nor change the dumped bytes.
fn visited_list_op(op: Op, claimant: Claimant) -> std::time::Duration {
    let _cfg = Config::set(-2, 0);
    let (count, release) = if cfg!(miri) {
        (1000, false)
    } else if cfg!(debug_assertions) {
        (30_000, false)
    } else {
        (400_000, true)
    };
    let records = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(AtomicBool::new(matches!(claimant, Claimant::ExecutorGated)));
    let control = snapshot_thread::ThreadControl::with_clone_max(
        Box::new(Gated(records.clone(), gate.clone())),
        64 * 1024,
    );
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| vec![b'a' + (i % 20) as u8; 100])
        .collect();
    push_all(&mut db, b"a", &items, End::Tail);
    drop(items);
    assert_eq!(db.encoding(b"a"), Some(Encoding::Quicklist));
    let original = body_of(&mut db, b"a");
    let orphans0 = qlist::orphan_bytes();
    let view = db.start_thread_snapshot(control.clone());
    let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
    // A watchdog opens the gate after 5 s, so a stall regression is a failed time assertion
    // and not a hang.
    let watchdog = {
        let gate = gate.clone();
        let done = Arc::new(AtomicBool::new(false));
        let d2 = done.clone();
        let h = std::thread::spawn(move || {
            let t = std::time::Instant::now();
            while !d2.load(Ordering::Acquire) && t.elapsed() < std::time::Duration::from_secs(5) {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            gate.store(false, Ordering::Release);
        });
        (done, h)
    };
    match claimant {
        Claimant::Reader => {
            while control.views_attached() == 0 {
                std::thread::yield_now();
            }
        }
        _ => {
            push_all(&mut db, b"a", &[vec![b'h'; 100]], End::Head);
            assert_eq!(
                control.views_attached(),
                1,
                "the executor attaches the view"
            );
            if matches!(claimant, Claimant::ExecutorProbe) {
                gate.store(false, Ordering::Release);
            }
        }
    }
    assert_eq!(control.views_attached(), 1, "the list took the view path");
    let t = std::time::Instant::now();
    match op {
        Op::Del => assert!(db.delete(b"a")),
        Op::Set => db.set(b"a", b"overwritten", None),
    }
    let took = t.elapsed();
    eprintln!("visited-list {op:?} {claimant:?}: {took:?} ({count} elements)");
    if release && took < STALL_BOUND {
        assert_eq!(
            control.limit_waits(),
            0,
            "the executor waited on the retire limit"
        );
    }
    // Not a timing check, so it holds in every profile: only the entry shell was charged against
    // the retire limit, not the 10-40 MB value (whose shared leaves became orphans).
    assert!(
        control.retired_peak_bytes() < original.len() / 10,
        "the retire limit was charged {} B for a {} B list",
        control.retired_peak_bytes(),
        original.len()
    );
    watchdog.0.store(true, Ordering::Release);
    watchdog.1.join().unwrap();
    gate.store(false, Ordering::Release);
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    db.end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    let got = records.lock().unwrap().clone();
    assert_eq!(got.len(), 1);
    assert!(
        got[0].value == original,
        "the dump differs from the pre-image"
    );
    assert_eq!(control.open_views(), 0);
    assert_eq!(
        qlist::orphan_bytes(),
        orphans0,
        "orphan bytes did not return"
    );
    took
}

/// The old code waited for the view encode: 45 ms for a 40 MB list on an idle box, more under
/// load. The bound only asserts in a release build, as the other stall tests do. A descheduled
/// executor can overshoot once on a loaded host, so three attempts are allowed; a real stall
/// repeats every time.
///
/// The executor now frees every visited quicklist itself, even when the reader already finished
/// its view (the reader-claimant cases often do), so these ops include a synchronous 40 MB free
/// (3-8 ms here, like Valkey's DEL). The bound is therefore 15 ms; the stall is 45 ms and up.
/// `DEL_BOUND` is the 15 ms bound of the two-list test
/// (`del_of_a_finished_view_while_the_reader_encodes_another_list`, the only user), where the
/// free is the only work: it still catches the 45 ms stall the test guards against, while
/// allowing the ~3-5 ms cost of freeing a 40 MB list on the executor across platforms.
const STALL_BOUND: std::time::Duration = std::time::Duration::from_millis(15);
const DEL_BOUND: std::time::Duration = std::time::Duration::from_millis(15);

fn run(op: Op, claimant: Claimant) {
    let mut worst = std::time::Duration::ZERO;
    for _ in 0..3 {
        let took = visited_list_op(op, claimant);
        if cfg!(debug_assertions) || cfg!(miri) || took < STALL_BOUND {
            return;
        }
        worst = took;
    }
    panic!("{op:?} of a visited list stalled the executor for {worst:?} ({claimant:?})");
}

macro_rules! cases {
    ($($(#[$m:meta])* $name:ident: $op:expr, $claimant:expr;)*) => {$(
        #[test]
        $(#[$m])*
        fn $name() {
            run($op, $claimant);
        }
    )*};
}
cases! {
    miri_two_thread_del_of_a_visited_list_does_not_wait_executor_gated: Op::Del, Claimant::ExecutorGated;
    miri_two_thread_set_over_a_visited_list_does_not_wait_reader_claimant: Op::Set, Claimant::Reader;
    #[cfg(not(miri))]
    del_of_a_visited_list_does_not_wait_executor_probe: Op::Del, Claimant::ExecutorProbe;
    #[cfg(not(miri))]
    del_of_a_visited_list_does_not_wait_reader_claimant: Op::Del, Claimant::Reader;
    #[cfg(not(miri))]
    set_over_a_visited_list_does_not_wait_executor_gated: Op::Set, Claimant::ExecutorGated;
    #[cfg(not(miri))]
    set_over_a_visited_list_does_not_wait_executor_probe: Op::Set, Claimant::ExecutorProbe;
}

/// Passes the first record and parks the reader inside the second `record` call, so the reader
/// is busy (it cannot drain the retired queue) while the first list's view is already finished.
struct HoldSecond {
    seen: Arc<Mutex<Vec<Record>>>,
    parked: Arc<AtomicBool>,
    release: Arc<AtomicBool>,
}
impl SnapshotSink for HoldSecond {
    fn record(&mut self, record: Record) {
        let second = {
            let mut seen = self.seen.lock().unwrap();
            seen.push(record);
            seen.len() == 2
        };
        if second {
            self.parked.store(true, Ordering::Release);
            while !self.release.load(Ordering::Acquire) {
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
        }
    }
}

/// Review 2c, residual stall: two 400k x 100 B lists. The reader finished the view of the first
/// (`a` or `b`, whichever the scan met first) and is busy with the second. DEL of the first key
/// must not wait for the reader: the executor drops the visited list itself and the retire limit
/// is charged only the shell.
#[cfg(not(miri))]
#[test]
fn del_of_a_finished_view_while_the_reader_encodes_another_list() {
    let _cfg = Config::set(-2, 0);
    let count = if cfg!(debug_assertions) {
        30_000
    } else {
        400_000
    };
    let seen = Arc::new(Mutex::new(Vec::new()));
    let parked = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let control = snapshot_thread::ThreadControl::with_clone_max(
        Box::new(HoldSecond {
            seen: seen.clone(),
            parked: parked.clone(),
            release: release.clone(),
        }),
        64 * 1024,
    );
    let mut db = Db::new();
    let items: Vec<Vec<u8>> = (0..count)
        .map(|i| vec![b'a' + (i % 20) as u8; 100])
        .collect();
    push_all(&mut db, b"a", &items, End::Tail);
    push_all(&mut db, b"b", &items, End::Tail);
    drop(items);
    let size = body_of(&mut db, b"a").len();
    let view = db.start_thread_snapshot(control.clone());
    let reader = snapshot_thread::spawn(vec![view], control.clone(), None).unwrap();
    // A watchdog releases the reader after 5 s so a stall is a failed assertion, not a hang.
    let done = Arc::new(AtomicBool::new(false));
    let watchdog = {
        let (done, release) = (done.clone(), release.clone());
        std::thread::spawn(move || {
            let t = std::time::Instant::now();
            while !done.load(Ordering::Acquire) && t.elapsed() < std::time::Duration::from_secs(5) {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            release.store(true, Ordering::Release);
        })
    };
    while !parked.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    let first = seen.lock().unwrap()[0].key.clone();
    let t = std::time::Instant::now();
    assert!(db.delete(&first));
    let took = t.elapsed();
    eprintln!("DEL of a finished-view list, reader busy: {took:?} ({count} elements)");
    // Holds in every profile: only the shell was charged, not the value.
    assert!(
        control.retired_peak_bytes() < size / 10,
        "the retire limit was charged {} B for a {size} B list",
        control.retired_peak_bytes()
    );
    assert_eq!(
        control.limit_waits(),
        0,
        "the executor waited on the retire limit"
    );
    if !cfg!(debug_assertions) {
        assert!(took < DEL_BOUND, "DEL stalled the executor for {took:?}");
    }
    done.store(true, Ordering::Release);
    watchdog.join().unwrap();
    release.store(true, Ordering::Release);
    while !reader.is_scan_done() {
        std::thread::yield_now();
    }
    assert!(!control.is_aborted(), "unexpected abort");
    db.end_thread_snapshot();
    reader.stop();
    reader.join().unwrap();
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(control.open_views(), 0);
}
