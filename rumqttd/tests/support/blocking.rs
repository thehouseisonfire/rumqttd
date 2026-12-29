use std::{io, sync::mpsc, thread, time::Duration};

/// A successful broker start blocks its thread. Bound the whole operation,
/// including cleanup, without making the test runtime wait for a blocked task.
pub fn bounded(test: impl FnOnce() + Send + 'static) {
    let (done, result) = mpsc::channel();
    let handle = thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    if let Err(mpsc::RecvTimeoutError::Timeout) = result.recv_timeout(Duration::from_secs(10)) {
        panic!("broker operation timed out");
    }
    if let Err(panic) = handle.join() {
        std::panic::resume_unwind(panic);
    }
}

/// Some tests must rebind the exact same address to prove it was released.
/// Repeat the whole check with fresh OS-assigned ports on contention only.
pub fn retry_port_contention(mut check: impl FnMut() -> io::Result<()>) {
    for attempt in 1..=5 {
        let Err(error) = check() else { return };
        // The Prometheus builder flattens Hyper's bind error into a string.
        let message = error.to_string();
        let bind_failure = error.kind() == io::ErrorKind::AddrInUse
            || (message.starts_with("cannot start Prometheus at ")
                && message.contains("failed to create HTTP listener"));
        assert!(
            bind_failure && attempt < 5,
            "attempt {attempt} failed: {error}"
        );
    }
}
