//! A `tracing` writer that masks every formatted event, so no log line shows an interpolated
//! secret, whatever task logged it (an error from a long-running task is not masked where it is
//! raised).

use std::io::Write;
use std::sync::Arc;

use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::writer::BoxMakeWriter;

use crate::config::LogMasker;

/// `inner`, with each event masked by `masker` before it is written.
pub struct MaskingMakeWriter<M> {
    inner: M,
    masker: Arc<LogMasker>,
}

impl<M> MaskingMakeWriter<M> {
    pub fn new(inner: M, masker: LogMasker) -> Self {
        Self {
            inner,
            masker: Arc::new(masker),
        }
    }
}

impl<M> MaskingMakeWriter<M>
where
    M: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    /// This writer, boxed for the fmt layer.
    pub fn boxed(self) -> BoxMakeWriter {
        BoxMakeWriter::new(self)
    }
}

impl<'a, M: MakeWriter<'a>> MakeWriter<'a> for MaskingMakeWriter<M> {
    type Writer = MaskingWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        MaskingWriter::new(self.inner.make_writer(), &self.masker)
    }

    fn make_writer_for(&'a self, meta: &tracing::Metadata<'_>) -> Self::Writer {
        MaskingWriter::new(self.inner.make_writer_for(meta), &self.masker)
    }
}

/// The writer of one event. The fmt layer may write an event in several calls, and a secret can
/// straddle two of them, so the event is buffered and masked whole when the writer is dropped.
pub struct MaskingWriter<W: Write> {
    inner: W,
    masker: Arc<LogMasker>,
    buf: Vec<u8>,
}

impl<W: Write> MaskingWriter<W> {
    fn new(inner: W, masker: &Arc<LogMasker>) -> Self {
        Self {
            inner,
            masker: Arc::clone(masker),
            buf: Vec::new(),
        }
    }
}

impl<W: Write> Write for MaskingWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    /// The event is only complete at drop, so nothing is written (or flushed) before.
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<W: Write> Drop for MaskingWriter<W> {
    fn drop(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let text = String::from_utf8_lossy(&self.buf);
        let masked = self.masker.mask(&text);
        // A log line that cannot be written has nowhere to be reported.
        let _ = self
            .inner
            .write_all(masked.as_bytes())
            .and_then(|()| self.inner.flush());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::config::Config;

    /// Collects what the layer writes.
    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<u8>>>);

    impl Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("sink").extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Sink {
        type Writer = Sink;
        fn make_writer(&'a self) -> Sink {
            self.clone()
        }
    }

    fn masker(value: &str) -> LogMasker {
        let config = Config::parse_with_env(
            "system_db: postgres://u:${TOKEN}@db/sys\nsources: []\npipelines: []\n",
            |name| (name == "TOKEN").then(|| value.to_owned()),
        )
        .expect("config");
        config.log_masker().expect("a masker")
    }

    #[test]
    fn log_lines_are_masked() {
        let sink = Sink::default();
        let layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(MaskingMakeWriter::new(sink.clone(), masker("s3cretvalue")));
        let subscriber = tracing_subscriber::registry().with(layer);
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(error = "auth failed for https://u:s3cretvalue@h", "pull");
        });
        let out = String::from_utf8(sink.0.lock().expect("sink").clone()).expect("utf8");
        assert!(out.contains("${TOKEN}"), "{out}");
        assert!(!out.contains("s3cretvalue"), "{out}");
    }

    /// A secret split over two `write` calls is still masked.
    #[test]
    fn a_secret_split_across_writes_is_masked() {
        let sink = Sink::default();
        let make = MaskingMakeWriter::new(sink.clone(), masker("s3cretvalue"));
        {
            let mut w = make.make_writer();
            w.write_all(b"auth s3cr").expect("write");
            w.write_all(b"etvalue failed\n").expect("write");
        }
        let out = String::from_utf8(sink.0.lock().expect("sink").clone()).expect("utf8");
        assert_eq!(out, "auth ${TOKEN} failed\n");
    }
}
