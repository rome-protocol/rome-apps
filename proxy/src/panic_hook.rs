//! Panic hook that withholds the panic payload (`redact_panic_payloads`).
//!
//! Rust's default panic hook prints the full payload to stderr before any
//! `catch_unwind` / `JoinError` handling runs. A payload is arbitrary error text,
//! which can include an upstream URL. With the setting on, this
//! hook replaces the default one and writes one line: a fixed text and the panic
//! location (code-controlled). Nothing is derived from the payload, and the hook
//! does not call `std::thread::current()` (it can panic during thread-local
//! teardown, and a panic inside a panic hook aborts the process). Panics are still contained exactly as before; only the printing
//! changes.
//!
//! The line is written straight to stderr, not through `tracing`: an installed
//! tracing dispatcher does not guarantee an output layer (for example with
//! OTEL stdout logging and tracing both off), and container logs merge stdout
//! and stderr, so emitting through both would duplicate the line.

use std::io::Write;
use std::panic::Location;

/// The one line the hook writes. Its only input is the code-controlled panic
/// location, so no payload text can reach it.
pub fn panic_line(location: Option<&Location<'_>>) -> String {
    match location {
        Some(l) => format!(
            "panic (payload withheld) at {}:{}:{}",
            l.file(),
            l.line(),
            l.column()
        ),
        None => "panic (payload withheld) at unknown location".to_string(),
    }
}

/// Replace the default panic hook with the payload-withholding one.
pub fn install() {
    std::panic::set_hook(Box::new(|info| {
        // The hook never reads `info.payload()` (or its Display): only
        // `info.location()`. No thread lookup: it can panic, which aborts.
        let line = panic_line(info.location());
        // Best effort: a failed write (closed stderr) must not panic again.
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_has_fixed_text_and_location_only() {
        // The signature takes no payload; a payload with a secret exists only here.
        let payload = "rpc failed: https://key@host/SECRET";
        let loc = Location::caller();
        let line = panic_line(Some(loc));
        assert_eq!(
            line,
            format!(
                "panic (payload withheld) at {}:{}:{}",
                loc.file(),
                loc.line(),
                loc.column()
            )
        );
        assert!(line.contains("panic_hook.rs"));
        for needle in [payload, "https://key@host/SECRET", "SECRET", "rpc failed", "://"] {
            assert!(!line.contains(needle), "line must not contain {needle}");
        }
    }

    #[test]
    fn line_without_location() {
        assert_eq!(panic_line(None), "panic (payload withheld) at unknown location");
    }
}
