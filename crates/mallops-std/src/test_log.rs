//! Log capture shared by the tests that assert on `tracing` output.

#[cfg(feature = "_mqtt")]
use std::sync::{Arc, Mutex};

/// A global INFO subscriber that discards everything, installed once: `tracing` caches the
/// interest of each callsite, so one first hit by a thread without a subscriber could otherwise
/// cache `Interest::never` and hide events from the thread-local subscriber of a capturing test.
pub(crate) fn global_sink() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let sink = tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .with_max_level(tracing::Level::INFO)
            .finish();
        tracing::subscriber::set_global_default(sink).unwrap();
    });
}

#[cfg(feature = "_mqtt")]
pub(crate) struct SharedBuf(Arc<Mutex<Vec<u8>>>);

#[cfg(feature = "_mqtt")]
impl std::io::Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Captures the events of this thread up to `level` until the guard is dropped.
#[cfg(feature = "_mqtt")]
pub(crate) fn capture_logs(
    level: tracing::Level,
) -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
    global_sink();
    let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&logs);
    let sub = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(level)
        .with_writer(move || SharedBuf(Arc::clone(&writer)))
        .finish();
    (logs, tracing::subscriber::set_default(sub))
}

#[cfg(all(test, feature = "_mqtt"))]
mod tests {
    use super::capture_logs;

    fn hit() {
        tracing::warn!("callsite marker");
    }

    #[test]
    fn capture_sees_a_callsite_first_hit_by_a_thread_without_a_subscriber() {
        let (logs, _guard) = capture_logs(tracing::Level::WARN);
        std::thread::spawn(hit).join().unwrap();
        hit();
        let log = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(log.contains("callsite marker"), "{log}");
    }
}
