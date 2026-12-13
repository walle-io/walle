//! Capturing what a test logs, through one global `tracing` subscriber that writes each thread's
//! events to that thread's own buffer.
//!
//! A scoped subscriber per test (`tracing::subscriber::with_default` or `set_default`) is flaky:
//! tracing caches each callsite's interest, and a callsite first hit by a test on another thread
//! while this thread's subscriber was being registered can cache `never` from a snapshot of the
//! dispatchers without it, so the event is skipped. Here the one dispatcher never changes after
//! its install, so no interest is ever computed without it; the interest cache is rebuilt before
//! each capture to cover a callsite registered during the install itself.
//!
//! Events are captured on the thread that starts the capture, at `INFO` and above. An async test
//! must run on a current-thread runtime (the `#[tokio::test]` default), so its spawned tasks log
//! on that thread too; a task on another thread (`spawn_blocking`, a multi-thread runtime) is
//! not captured. Do not install another global subscriber in a test binary that uses this.

use std::cell::RefCell;
use std::io;
use std::marker::PhantomData;
use std::sync::Once;

use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Level, Metadata};
use tracing_subscriber::Layer as _;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::{Context, Filter, SubscriberExt as _};

thread_local! {
    /// This thread's capture buffer; `None` while nothing captures on it.
    static CAPTURED: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
}

/// Runs `f` and returns what it logged on this thread.
pub fn capture(f: impl FnOnce()) -> String {
    let capture = Capture::start();
    f();
    capture.text()
}

/// Captures this thread's log output from [`Capture::start`] until it is dropped; for async
/// tests, whose body cannot be a closure. Not `Send`: it stays on the thread it captures.
#[must_use = "the capture ends when it is dropped"]
pub struct Capture {
    _thread: PhantomData<*const ()>,
}

impl Capture {
    /// Starts capturing this thread's events. Panics if a capture is already running on it.
    pub fn start() -> Capture {
        install();
        tracing::callsite::rebuild_interest_cache();
        CAPTURED.with_borrow_mut(|captured| {
            assert!(captured.is_none(), "a capture is already running");
            *captured = Some(Vec::new());
        });
        Capture {
            _thread: PhantomData,
        }
    }

    /// What was logged on this thread since the start, as formatted lines without colors.
    pub fn text(&self) -> String {
        CAPTURED.with_borrow(|captured| {
            String::from_utf8_lossy(captured.as_deref().unwrap_or_default()).into_owned()
        })
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        CAPTURED.set(None);
    }
}

fn capturing() -> bool {
    CAPTURED.with_borrow(Option::is_some)
}

/// Installs the global subscriber, once per process. Outside a capture its filter rejects
/// everything, so other tests pay no formatting.
fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let layer = tracing_subscriber::fmt::layer()
            .with_writer(Writer)
            .with_ansi(false)
            .with_filter(WhileCapturing);
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))
            .expect("walle_testkit::logs needs to be the test binary's only global subscriber");
    });
}

/// Enables `INFO` and above, only on a thread that captures. Its interest is never cached as
/// `always` or `never` (whether a thread captures changes from call to call), so every event is
/// asked about: an `enabled` check, cheap outside a capture.
struct WhileCapturing;

impl<S> Filter<S> for WhileCapturing {
    fn enabled(&self, meta: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        *meta.level() <= Level::INFO && capturing()
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        if *meta.level() <= Level::INFO {
            Interest::sometimes()
        } else {
            Interest::never()
        }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::INFO)
    }
}

/// Writes to this thread's capture buffer, or nowhere.
struct Writer;

impl io::Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        CAPTURED.with_borrow_mut(|captured| {
            if let Some(captured) = captured {
                captured.extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Writer {
    type Writer = Writer;

    fn make_writer(&'a self) -> Writer {
        Writer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captures_only_this_threads_events_while_capturing() {
        tracing::warn!("before the capture");
        let text = capture(|| {
            tracing::warn!("inside the capture");
            tracing::debug!("below info");
            std::thread::spawn(|| tracing::warn!("on another thread"))
                .join()
                .unwrap();
        });
        assert!(text.contains("WARN"), "{text}");
        assert!(text.contains("inside the capture"), "{text}");
        assert!(!text.contains("before the capture"), "{text}");
        assert!(!text.contains("below info"), "{text}");
        assert!(!text.contains("on another thread"), "{text}");
        let after = capture(|| {});
        assert!(after.is_empty(), "{after}");
    }

    #[tokio::test]
    async fn captures_spawned_tasks_on_a_current_thread_runtime() {
        let capture = Capture::start();
        tokio::spawn(async { tracing::warn!(key = 7, "from a task") })
            .await
            .unwrap();
        let text = capture.text();
        assert!(text.contains("from a task key=7"), "{text}");
    }
}
