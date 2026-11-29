//! The single measurement clock: CLOCK_MONOTONIC in integer nanoseconds plus
//! the kernel boot id (rig-design §2.0, §2.1 item 1).
//!
//! Rust's `Instant` is CLOCK_MONOTONIC on Linux but exposes no raw value, so
//! `take()` calls `Instant::now()` and `clock_gettime(CLOCK_MONOTONIC)` back to
//! back and stores both. The inter-call gap is recorded as `delta_ns`, because
//! every absolute instant derived as `anchor_mono_ns + offset` is late by that
//! gap (review L2). A missing or failed clock is an error, never `0` (L1).
//!
//! On Windows the same role is played by `QueryPerformanceCounter`, per the
//! design's Windows note; `boot_id` is then unavailable and `None`.

use std::time::Instant;

/// The anchor pair: an `Instant` (for relative offsets) and the raw
/// CLOCK_MONOTONIC value that was read back to back with it.
#[derive(Debug, Clone)]
pub struct Anchor {
    pub instant: Instant,
    pub mono_ns: u64,
    /// The inter-call gap between `Instant::now()` and the clock read.
    pub delta_ns: u64,
    pub boot_id: Option<String>,
}

impl Anchor {
    /// Take `(Instant::now(), CLOCK_MONOTONIC ns)` back to back.
    ///
    /// An unsupported or failing clock is an error; absolute instants are never
    /// silently pinned to 0.
    pub fn take() -> Result<Self, String> {
        let instant = Instant::now();
        let mono_ns = now_mono_ns()
            .ok_or_else(|| "CLOCK_MONOTONIC is unavailable on this host".to_string())?;
        let delta_ns = instant.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let boot_id = read_boot_id();
        Ok(Self {
            instant,
            mono_ns,
            delta_ns,
            boot_id,
        })
    }

    /// The current offset from the anchor, in nanoseconds.
    pub fn offset_ns(&self) -> u64 {
        self.instant.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    /// Convert a record offset into an absolute CLOCK_MONOTONIC instant.
    pub fn absolute_ns(&self, offset_ns: u64) -> u64 {
        self.mono_ns.saturating_add(offset_ns)
    }
}

/// The current CLOCK_MONOTONIC value in nanoseconds, if the platform exposes
/// one. Linux uses `clock_gettime`; Windows uses `QueryPerformanceCounter`.
pub fn now_mono_ns() -> Option<u64> {
    imp::now_mono_ns()
}

fn read_boot_id() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty())
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use std::os::raw::c_long;

    #[repr(C)]
    struct Timespec {
        tv_sec: c_long,
        tv_nsec: c_long,
    }

    unsafe extern "C" {
        fn clock_gettime(clk_id: i32, tp: *mut Timespec) -> i32;
    }

    const CLOCK_MONOTONIC: i32 = 1;

    pub fn now_mono_ns() -> Option<u64> {
        let mut ts = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `clock_gettime` writes one `struct timespec` through the
        // valid, properly aligned `&mut ts`; CLOCK_MONOTONIC is a constant the
        // kernel always supports. The call has no other memory effects.
        let rc = unsafe { clock_gettime(CLOCK_MONOTONIC, &mut ts) };
        if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
            Some((ts.tv_sec as u64) * 1_000_000_000 + ts.tv_nsec as u64)
        } else {
            None
        }
    }
}

#[cfg(target_os = "windows")]
mod imp {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn QueryPerformanceCounter(out: *mut i64) -> i32;
        fn QueryPerformanceFrequency(out: *mut i64) -> i32;
    }

    pub fn now_mono_ns() -> Option<u64> {
        let mut frequency = 0i64;
        let mut counter = 0i64;
        // SAFETY: both calls write one `i64` through a valid, aligned pointer
        // and have no other memory effects. A zero return means failure.
        let rc_freq = unsafe { QueryPerformanceFrequency(&mut frequency) };
        let rc_counter = unsafe { QueryPerformanceCounter(&mut counter) };
        if rc_freq != 0 && rc_counter != 0 && frequency > 0 && counter >= 0 {
            let ns = (counter as u128) * 1_000_000_000u128 / frequency as u128;
            Some(ns.min(u64::MAX as u128) as u64)
        } else {
            None
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
mod imp {
    pub fn now_mono_ns() -> Option<u64> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchor_offsets_are_monotonic_and_bounded() {
        let anchor = Anchor::take().expect("clock");
        let first = anchor.offset_ns();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let second = anchor.offset_ns();
        assert!(second >= first);
        assert!(anchor.instant.elapsed().as_nanos() >= second as u128);
        // The inter-call gap is recorded, never assumed away (L2).
        assert!(anchor.delta_ns < 10_000_000, "delta {}", anchor.delta_ns);
        #[cfg(target_os = "linux")]
        {
            assert!(anchor.mono_ns > 0, "CLOCK_MONOTONIC must be available");
            assert!(anchor.boot_id.is_some(), "boot id must be readable");
        }
    }

    #[test]
    fn absolute_offset_is_anchor_plus_offset() {
        let anchor = Anchor::take().expect("clock");
        let offset = 123_456_789u64;
        assert_eq!(anchor.absolute_ns(offset), anchor.mono_ns + offset);
    }
}
