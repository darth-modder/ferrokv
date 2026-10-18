//! A bounded model of the one-writer, one-reader snapshot hand-off.
//! IDs stand for allocated entries, so `freed` checks the reader-only retirement rule.
use loom::model::Builder;
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use loom::sync::{Arc, Mutex};
use loom::thread;

const VISITED: usize = 1;

struct Entry {
    value: AtomicUsize,
    header: AtomicUsize, // low bit: snapshot version; high bits: LRU
    freed: AtomicBool,
}

impl Entry {
    fn new(value: usize, visited: bool) -> Self {
        Self {
            value: AtomicUsize::new(value),
            header: AtomicUsize::new(usize::from(visited)),
            freed: AtomicBool::new(false),
        }
    }

    fn visited(&self) -> bool {
        self.header.load(Ordering::Acquire) & VISITED != 0
    }

    fn touch(&self) {
        let mut old = self.header.load(Ordering::Acquire);
        loop {
            match self.header.compare_exchange_weak(
                old,
                old.wrapping_add(2),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(now) => old = now,
            }
        }
    }

    fn mark(&self) -> bool {
        let mut old = self.header.load(Ordering::Acquire);
        loop {
            if old & VISITED != 0 {
                return false;
            }
            match self.header.compare_exchange_weak(
                old,
                old | VISITED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => old = now,
            }
        }
    }
}

struct Bucket {
    seq: AtomicUsize,
    slots: [AtomicUsize; 2],
    tag: AtomicUsize,
}

impl Bucket {
    // Same orderings as table.rs: Relaxed words, Release fence after the odd
    // increment, Release even increment; reader Acquire / Acquire fence / Relaxed.
    fn write(&self, f: impl FnOnce()) {
        self.seq.fetch_add(1, Ordering::Relaxed);
        fence(Ordering::Release);
        f();
        self.seq.fetch_add(1, Ordering::Release);
    }

    fn copy(&self, use_seqlock: bool, use_fence: bool) -> (usize, usize, usize) {
        loop {
            let before = self.seq.load(Ordering::Acquire);
            if use_seqlock && before & 1 != 0 {
                thread::yield_now();
                continue;
            }
            let a = self.slots[0].load(Ordering::Relaxed);
            let b = self.slots[1].load(Ordering::Relaxed);
            let tag = self.tag.load(Ordering::Relaxed);
            if use_fence {
                fence(Ordering::Acquire);
            }
            if !use_seqlock || before == self.seq.load(Ordering::Relaxed) {
                return (a, b, tag);
            }
        }
    }
}

struct State {
    bucket: Bucket,
    // 0 is null, 1 and 2 are the two pre-snapshot entries, 3 is a replacement,
    // and 4 is an insert after T. Arc keeps the model's storage alive so `freed`
    // can detect a forbidden dereference without invoking undefined behaviour.
    entries: Vec<Entry>,
    retired: Mutex<Vec<usize>>,
    executor_done: AtomicBool,
}

impl State {
    fn retire(&self, id: usize) {
        self.retired.lock().unwrap().push(id);
    }

    fn serialize(&self, id: usize, records: &mut Vec<(usize, usize)>) {
        if id == 0 {
            return;
        }
        let entry = &self.entries[id];
        assert!(!entry.freed.load(Ordering::Acquire), "use after free");
        if !entry.visited() {
            let value = entry.value.load(Ordering::Acquire);
            if entry.mark() {
                records.push((id, value));
            }
        }
    }

    fn drain(&self, records: &mut Vec<(usize, usize)>) {
        let retired = std::mem::take(&mut *self.retired.lock().unwrap());
        for id in retired {
            self.serialize(id, records);
            assert!(!self.entries[id].freed.swap(true, Ordering::AcqRel));
        }
    }
}

#[test]
fn loom_protocol() {
    let fault = std::env::var("LOOM_FAULT").unwrap_or_default();
    let mut builder = Builder::new();
    builder.preemption_bound = Some(2);
    builder.max_permutations = Some(20_000);
    builder.check(move || {
        let state = Arc::new(State {
            bucket: Bucket {
                seq: AtomicUsize::new(0),
                slots: [AtomicUsize::new(1), AtomicUsize::new(2)],
                tag: AtomicUsize::new(1),
            },
            entries: vec![
                Entry::new(0, true),
                Entry::new(10, false),
                Entry::new(20, false),
                Entry::new(30, true),
                Entry::new(40, true),
            ],
            retired: Mutex::new(Vec::new()),
            executor_done: AtomicBool::new(false),
        });
        let writer = {
            let state = Arc::clone(&state);
            let fault = fault.clone();
            thread::spawn(move || {
                // A header CAS touch can race the reader's version CAS.
                state.entries[1].touch();
                state.bucket.write(|| {
                    if state.entries[1].visited() {
                        state.entries[1].value.store(11, Ordering::Release);
                    } else if fault == "mutate" {
                        // RED: a snapshot-visible value is changed in place.
                        state.entries[1].value.store(11, Ordering::Release);
                    } else {
                        state.bucket.slots[0].store(3, Ordering::Relaxed);
                        thread::yield_now();
                        state.bucket.tag.store(3, Ordering::Relaxed);
                        // Publish retirement before making the sequence even.
                        state.retire(1);
                    }
                });
                state.bucket.write(|| {
                    state.bucket.slots[1].store(0, Ordering::Relaxed);
                    state.retire(2);
                });
                state.bucket.write(|| {
                    state.bucket.slots[1].store(4, Ordering::Relaxed);
                });
                state.executor_done.store(true, Ordering::Release);
            })
        };
        let reader = {
            let state = Arc::clone(&state);
            let fault = fault.clone();
            thread::spawn(move || {
                let (a, b, tag) = state.bucket.copy(fault != "seqlock", fault != "nofence");
                assert_eq!(tag, a, "torn bucket copy");
                let mut records = Vec::new();
                state.serialize(a, &mut records);
                state.serialize(b, &mut records);
                // The executor acknowledges traversal completion before the final drain.
                while !state.executor_done.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                state.drain(&mut records);
                records
            })
        };
        writer.join().unwrap();
        let mut records = reader.join().unwrap();
        records.sort_unstable();
        assert_eq!(records, vec![(1, 10), (2, 20)], "point-in-time image");
        // A CAS mark may not lose a concurrent LRU update.
        assert_ne!(
            state.entries[1].header.load(Ordering::Acquire) & !VISITED,
            0
        );
        assert!(state.entries[1].visited(), "lost version bit for A");
        assert!(state.entries[2].visited(), "lost version bit for B");
        assert!(state.entries[2].freed.load(Ordering::Acquire));
    });
}
