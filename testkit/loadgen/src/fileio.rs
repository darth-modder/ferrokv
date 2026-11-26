//! Atomic output files and test scratch locations.
//!
//! Every output file the load generator writes goes through a sibling temp file
//! and a rename, so a reader never sees a partial file (rig-design review L3).
//! Test scratch is resolved from the runtime `TMPDIR`, else the runtime
//! `CARGO_TARGET_TMPDIR`; the system temp directory is never used silently
//! (review M7).

use std::ffi::OsString;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};

/// A temporary sibling path used for an atomic write.
pub fn temp_path(path: &Path) -> PathBuf {
    let mut name: OsString = path.as_os_str().to_os_string();
    name.push(format!(".tmp.{}", std::process::id()));
    PathBuf::from(name)
}

/// Write `bytes` to `path` atomically: temp file, flush, sync, rename.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = temp_path(path);
    {
        let mut file = File::create(&tmp).map_err(|e| format!("create {}: {e}", tmp.display()))?;
        file.write_all(bytes)
            .map_err(|e| format!("write {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("sync {}: {e}", tmp.display()))?;
    }
    rename_replace(&tmp, path)
}

/// Rename `tmp` over `path`, replacing an existing file.
pub fn rename_replace(tmp: &Path, path: &Path) -> Result<(), String> {
    match std::fs::rename(tmp, path) {
        Ok(()) => Ok(()),
        Err(rename_error) => {
            // Windows does not replace an existing destination with `rename`.
            if path.exists() {
                std::fs::remove_file(path)
                    .map_err(|e| format!("remove {}: {e}", path.display()))?;
                std::fs::rename(tmp, path)
                    .map_err(|e| format!("rename {} -> {}: {e}", tmp.display(), path.display()))
            } else {
                Err(format!(
                    "rename {} -> {}: {rename_error}",
                    tmp.display(),
                    path.display()
                ))
            }
        }
    }
}

/// The directory for test scratch files.
///
/// The runtime `TMPDIR` wins; otherwise the runtime `CARGO_TARGET_TMPDIR`.
/// If neither is exported, the test binary's own directory (inside Cargo's
/// `target/`) is used. The system temp directory is never used silently.
pub fn scratch_base() -> Result<PathBuf, String> {
    for name in ["TMPDIR", "CARGO_TARGET_TMPDIR"] {
        if let Some(value) = std::env::var_os(name)
            && !value.is_empty()
        {
            return Ok(PathBuf::from(value));
        }
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(parent) = exe.parent()
    {
        return Ok(parent.join("loadgen-test-scratch"));
    }
    Err("test scratch needs TMPDIR, CARGO_TARGET_TMPDIR or a test binary path (the system temp directory is not used)".to_string())
}

/// Create a unique directory under [`scratch_base`].
pub fn scratch_dir(tag: &str) -> Result<PathBuf, String> {
    let dir = scratch_base()?.join(format!(
        "loadgen-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    Ok(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_write_replaces_and_leaves_no_temp() {
        let dir = scratch_dir("fileio").expect("scratch");
        let path = dir.join("out.json");
        write_atomic(&path, b"first").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        write_atomic(&path, b"second").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        assert!(!temp_path(&path).exists(), "temp file was left behind");
    }
}
