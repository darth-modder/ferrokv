#![forbid(unsafe_code)]
use keyspace::Db;
use keyspace::snapshot_stream::{crc64, load, verify_exact, writer};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

#[cfg(miri)]
const N: u32 = 128;
#[cfg(not(miri))]
const N: u32 = 10_000;

fn key(i: u32) -> Vec<u8> {
    format!("{i:016x}").into_bytes()
}

fn artifact_path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../artifacts/p0-5/test-files");
    std::fs::create_dir_all(&dir).expect("create test artifact directory");
    dir.join(format!("{name}-{}.bin", std::process::id()))
}

#[test]
fn crc_jones_check() {
    assert_eq!(crc64(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
}

#[test]
fn three_interleaved_snapshots_exactly_once() {
    let mut db = Db::new();
    let mut state = BTreeMap::new();
    for i in 0..N {
        let value = format!("initial-{i}").into_bytes();
        db.set(&key(i), &value, None);
        state.insert((0, key(i)), (value, None));
    }
    for round in 0..3 {
        let expected = state.clone();
        let path = artifact_path(&format!("snapshot-{round}"));
        let (sink, handle) = writer(&path, 64 * 1024).expect("create writer");
        db.start_snapshot(sink);
        for i in 0..N {
            let victim = (i.wrapping_mul(7919) + round * 101) % N;
            let replacement = format!("round-{round}-write-{i}").into_bytes();
            db.set(&key(victim), &replacement, None);
            state.insert((0, key(victim)), (replacement, None));
            if i % 7 == 0 {
                db.snapshot_step_budget(Duration::from_micros(50));
            }
        }
        db.finish_snapshot();
        handle.wait().expect("write complete");
        let records = load(&path).expect("load and check CRC");
        verify_exact(&records, &expected).expect("state at T, exactly once");
        std::fs::remove_file(path).expect("remove test snapshot");
    }
}

#[test]
fn flush_aborts_and_removes_partial_file() {
    let mut db = Db::new();
    db.set(b"key", b"value", None);
    let path = artifact_path("abort");
    let (sink, handle) = writer(&path, 1024).expect("writer");
    db.start_snapshot(sink);
    db.snapshot_step();
    db.flush();
    assert!(handle.wait().is_err());
    assert!(!path.exists());
}
