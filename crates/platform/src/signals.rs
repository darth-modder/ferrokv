//! SIGTERM/SIGINT and Windows console-control handling (valkey-9.1.2
//! `server.c:sigShutdownHandler`/`setupSignalHandlers`).
//!
//! The OS handler is deliberately tiny and async-signal-safe: it only stores
//! the signal number and, for a second SIGINT, an "exit immediately" flag.
//! Every side effect (logging, saving, joining the snapshot writer) runs on
//! the event-loop thread after [`pending`] or [`immediate_exit_requested`]
//! observes the request.
//!
//! On Windows a console control event runs on an OS-created thread, so it has
//! the same shape as a signal handler: it only sets the same atomics. A close
//! event gives the process roughly five seconds before Windows terminates it;
//! a final RDB save longer than that cannot complete (see the ADR report).

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

/// Logical SIGINT (Ctrl+C). Same numeric value as POSIX/SIGINT on every
/// supported platform; Windows console events are mapped to it below.
pub const SIGINT: i32 = 2;
/// Logical SIGTERM. Same numeric value as POSIX/SIGTERM.
pub const SIGTERM: i32 = 15;

static LAST_SIGNAL: AtomicI32 = AtomicI32::new(0);
/// Set once the event loop starts acting on a request, so a later SIGINT is
/// the "insist" case even after the request has been consumed.
static SHUTDOWN_IN_PROGRESS: AtomicBool = AtomicBool::new(false);
static IMMEDIATE_EXIT: AtomicBool = AtomicBool::new(false);

/// Records a shutdown signal. Called only from the OS handler.
fn record(sig: i32) {
    let previous = LAST_SIGNAL.swap(sig, Ordering::SeqCst);
    // valkey-9.1.2 server.c:sigShutdownHandler: a second SIGINT (or SIGINT
    // after any pending signal) means "exit now, without persisting".
    if sig == SIGINT && (previous != 0 || SHUTDOWN_IN_PROGRESS.load(Ordering::SeqCst)) {
        IMMEDIATE_EXIT.store(true, Ordering::SeqCst);
    }
}

/// The last shutdown signal received, or 0 when none is pending.
pub fn pending() -> i32 {
    LAST_SIGNAL.load(Ordering::SeqCst)
}

/// Marks that the event loop has begun the shutdown sequence.
pub fn begin_shutdown() {
    SHUTDOWN_IN_PROGRESS.store(true, Ordering::SeqCst);
}

/// A second SIGINT asked for an immediate exit.
pub fn immediate_exit_requested() -> bool {
    IMMEDIATE_EXIT.load(Ordering::SeqCst)
}

/// Clears a request that was not acted on (valkey-9.1.2 server.c:cancelShutdown).
///
/// A second-SIGINT insist is not part of the cancelled request: in Valkey the
/// signal handler wins and exits 1 even while `finishShutdown` is cancelling
/// the shutdown. Leave [`IMMEDIATE_EXIT`] for the caller to consume with
/// [`take_immediate_exit`], so a SIGINT that lands during the failed save is
/// not silently dropped.
pub fn clear() {
    // Clear the "in progress" latch first: a SIGINT that arrives between the
    // two stores still sees a pending signal (or is recorded as a new pending
    // request afterwards) and is never lost.
    SHUTDOWN_IN_PROGRESS.store(false, Ordering::SeqCst);
    LAST_SIGNAL.store(0, Ordering::SeqCst);
}

/// Consumes a second-SIGINT insist. Returns true when an immediate exit was
/// requested, exactly once.
pub fn take_immediate_exit() -> bool {
    IMMEDIATE_EXIT.swap(false, Ordering::SeqCst)
}

/// Installs the SIGTERM/SIGINT handlers (POSIX) or the console control handler
/// (Windows). Safe to call once at startup.
#[cfg(unix)]
#[allow(unsafe_code)]
pub fn install() -> std::io::Result<()> {
    use std::io;

    type Handler = extern "C" fn(i32);
    unsafe extern "C" {
        fn signal(signum: i32, handler: Handler) -> usize;
    }

    for signum in [SIGTERM, SIGINT] {
        // SAFETY: `signal` installs `handle` (an `extern "C" fn(i32)`, the
        // expected `sighandler_t`) for a valid POSIX signal number. The return
        // value is only compared against SIG_ERR; no pointer escapes.
        let previous = unsafe { signal(signum, handle) };
        if previous == usize::MAX {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(unix)]
extern "C" fn handle(sig: i32) {
    record(sig);
}

/// Windows console control events run on their own thread; the handler only
/// sets the same flags the POSIX handler sets.
#[cfg(windows)]
#[allow(unsafe_code)]
pub fn install() -> std::io::Result<()> {
    use windows_sys::Win32::System::Console::SetConsoleCtrlHandler;

    unsafe extern "system" fn console_handler(ctrl_type: u32) -> i32 {
        use windows_sys::Win32::System::Console::{
            CTRL_BREAK_EVENT, CTRL_C_EVENT, CTRL_CLOSE_EVENT, CTRL_LOGOFF_EVENT,
            CTRL_SHUTDOWN_EVENT,
        };
        match ctrl_type {
            CTRL_C_EVENT | CTRL_BREAK_EVENT => record(SIGINT),
            CTRL_CLOSE_EVENT | CTRL_LOGOFF_EVENT | CTRL_SHUTDOWN_EVENT => record(SIGTERM),
            _ => return 0,
        }
        // TRUE: the event is handled; do not run the default handler.
        1
    }

    // SAFETY: the callback is an `extern "system" fn(u32) -> i32` (the
    // documented PHANDLER_ROUTINE shape) that only touches atomics, and
    // `add = 1` registers it for this process. A zero return is an OS error.
    let ok = unsafe { SetConsoleCtrlHandler(Some(console_handler), 1) };
    if ok == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Other platforms have no supported handler; the event loop simply never
/// observes a request (the build is Linux/Windows only in CI).
#[cfg(not(any(unix, windows)))]
pub fn install() -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reset() {
        clear();
        take_immediate_exit();
    }

    #[test]
    fn a_second_sigint_requests_an_immediate_exit() {
        reset();
        record(SIGINT);
        assert_eq!(pending(), SIGINT);
        assert!(!immediate_exit_requested());
        record(SIGINT);
        assert!(immediate_exit_requested());
        reset();
    }

    #[test]
    fn sigint_after_another_signal_is_the_insist_case() {
        reset();
        record(SIGTERM);
        record(SIGINT);
        assert!(immediate_exit_requested());
        reset();
    }

    #[test]
    fn a_second_sigterm_is_not_the_insist_case() {
        reset();
        record(SIGTERM);
        record(SIGTERM);
        assert!(!immediate_exit_requested());
        reset();
    }

    #[test]
    fn begin_shutdown_keeps_a_later_sigint_immediate() {
        reset();
        record(SIGINT);
        begin_shutdown();
        record(SIGINT);
        assert!(immediate_exit_requested());
        reset();
    }

    /// A second SIGINT during a failed final save: the cancel path clears the
    /// pending request but must leave the insist for the caller to act on.
    #[test]
    fn clear_does_not_drop_a_second_sigint_insist() {
        reset();
        record(SIGTERM);
        begin_shutdown();
        record(SIGINT);
        clear();
        assert_eq!(pending(), 0);
        assert!(
            immediate_exit_requested(),
            "clear() must not drop the second-SIGINT insist"
        );
        assert!(take_immediate_exit());
        assert!(!take_immediate_exit());
        reset();
    }
}
