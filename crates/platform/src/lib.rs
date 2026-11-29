#![deny(unsafe_code)]

pub mod signals;

use std::io;
use std::path::Path;

/// Replaces `dst` with `tmp` and makes the replacement durable where the platform allows.
///
/// The caller must close all handles to `tmp` before calling this function. On Unix this
/// renames the file and syncs the destination's parent directory. On Windows it uses
/// `MoveFileExW` with `MOVEFILE_WRITE_THROUGH` and `MOVEFILE_REPLACE_EXISTING`.
pub fn durable_replace(tmp: &Path, dst: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::rename(tmp, dst)?;
        let parent = dst
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync_dir(parent)
    }

    #[cfg(windows)]
    {
        replace_windows(tmp, dst)
    }
}

/// Flushes directory metadata to stable storage on Unix.
///
/// On Windows this is a documented no-op: `FlushFileBuffers` requires a writable file handle,
/// and Windows does not document a portable directory-metadata flush equivalent to Unix `fsync`.
/// For replacement durability, use [`durable_replace`], whose `MoveFileExW` call requests
/// write-through.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(all(unix, not(miri)))]
    {
        std::fs::File::open(dir)?.sync_all()
    }

    // Miri does not model fsync on directory descriptors; the production Unix path above does.
    #[cfg(all(unix, miri))]
    {
        let _ = dir;
        Ok(())
    }

    #[cfg(windows)]
    {
        let _ = dir;
        Ok(())
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn replace_windows(tmp: &Path, dst: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };

    let mut tmp: Vec<u16> = tmp.as_os_str().encode_wide().collect();
    let mut dst: Vec<u16> = dst.as_os_str().encode_wide().collect();
    if tmp.contains(&0) || dst.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path contains a NUL character",
        ));
    }
    tmp.push(0);
    dst.push(0);

    // Replacing onto a target that another handle still has open (here: a second
    // writer renaming onto the same final path, whose destination handle or
    // in-flight replace is briefly visible) can fail with ERROR_ACCESS_DENIED (5)
    // or ERROR_SHARING_VIOLATION (32) even though the rename itself is valid.
    // `MoveFileExW` documents no atomic retry, so the standard practice for file
    // replacement on Windows is a bounded retry with short sleeps; any other error
    // (missing source, directory destination, ...) returns at once.
    const ERROR_ACCESS_DENIED: i32 = 5;
    const ERROR_SHARING_VIOLATION: i32 = 32;
    let mut attempt = 0;
    loop {
        // SAFETY: each path is encoded into an owned UTF-16 vector with a trailing NUL, and both
        // vectors remain alive and immutable for the duration of the call. MoveFileExW reads the
        // buffers synchronously. A zero return is converted immediately to the OS error, while a
        // nonzero return is success; no pointer or handle escapes this function.
        let moved = unsafe {
            MoveFileExW(
                tmp.as_ptr(),
                dst.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if moved != 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        let retryable = error
            .raw_os_error()
            .is_some_and(|code| code == ERROR_ACCESS_DENIED || code == ERROR_SHARING_VIOLATION);
        attempt += 1;
        if !retryable || attempt > 8 {
            return Err(error);
        }
        std::thread::sleep(std::time::Duration::from_millis(5 * attempt));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    struct TestDir(std::path::PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "platform-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).expect("create test directory");
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn durable_replace_replaces_existing_file() {
        let dir = TestDir::new();
        let tmp = dir.0.join("temporary");
        let dst = dir.0.join("destination");
        fs::write(&tmp, b"new").expect("write temporary file");
        fs::write(&dst, b"old").expect("write destination file");

        durable_replace(&tmp, &dst).expect("replace destination");

        assert_eq!(fs::read(&dst).expect("read destination"), b"new");
        assert!(!tmp.exists());
    }

    #[test]
    fn durable_replace_reports_missing_source() {
        let dir = TestDir::new();
        let missing = dir.0.join("missing");
        let dst = dir.0.join("destination");

        let error = durable_replace(&missing, &dst).expect_err("missing source must fail");

        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn durable_replace_reports_directory_destination() {
        let dir = TestDir::new();
        let tmp = dir.0.join("temporary");
        let dst = dir.0.join("destination");
        fs::write(&tmp, b"new").expect("write temporary file");
        fs::create_dir(&dst).expect("create destination directory");

        assert!(durable_replace(&tmp, &dst).is_err());
        assert_eq!(fs::read(&tmp).expect("temporary file remains"), b"new");
    }
}
