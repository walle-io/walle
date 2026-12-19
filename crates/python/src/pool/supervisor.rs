//! The parent's side of one pool child ([`ChildProc`]) and the restart [`Backoff`] (plan 16e
//! W3, W4, W8, W9, W12).
//!
//! A child is `walle python-worker` ([`ChildSpec::program`] and [`ChildSpec::args`]), its stdin
//! one end of a Unix socketpair (PL2). [`ChildProc::spawn`] handshakes and loads it; then
//! [`ChildProc::request`] sends a message and waits for its answer, killing the child past a
//! deadline. Every error leaves the child dead and reaped: after an `Err`, the `ChildProc` only
//! answers `Err(Kill::Crash)`, and is replaced. The child's stdout and stderr are logged at
//! INFO and WARN, one thread each, with fields `pipeline` and `child` (its pid).
//!
//! Process control is std only (no `libc`): `Child::kill` is SIGKILL, a child's death signal
//! comes from `ExitStatusExt::signal`, and stopping closes the socket, which the child exits on
//! (PL1, PL3).

use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Read};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use walle_core::Kill;

use super::wire::{self, FrameError, FromChild, ToChild};
use crate::checks::LoadSpec;

/// The first restart delay.
pub const BACKOFF_START: Duration = Duration::from_secs(1);
/// The longest restart delay.
pub const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A child alive this long resets the delay to [`BACKOFF_START`].
pub const BACKOFF_RESET: Duration = Duration::from_secs(60);
/// How long a child has to answer `Hello` and `Load` together, from its start (R5).
pub const LOAD_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a stopped child has to exit after its socket closes, before SIGKILL (PL3).
pub const STOP_GRACE: Duration = Duration::from_secs(5);
/// How long a child whose socket ended has to exit before it is killed, to read its status.
const REAP_GRACE: Duration = Duration::from_secs(2);

/// How to start a pipeline's child.
#[derive(Debug, Clone)]
pub struct ChildSpec {
    /// The binary: walle itself.
    pub program: PathBuf,
    /// Its arguments: `python-worker`.
    pub args: Vec<OsString>,
    /// The Python environment the child starts its interpreter with.
    pub venv: PathBuf,
    /// The functions it imports.
    pub load: LoadSpec,
    /// The pipeline's id, for the logs.
    pub pipeline: String,
}

/// A running, loaded child.
#[derive(Debug)]
pub struct ChildProc {
    /// Shared with its [`Killer`]s, which may kill it while a request waits on its socket.
    process: Arc<Mutex<Child>>,
    /// Why a [`Killer`] killed it ([`kill_code`]), 0 if none did.
    killed: Arc<AtomicU8>,
    /// `None` once the child was killed, died or stopped.
    socket: Option<UnixStream>,
    pid: u32,
    pipeline: String,
    /// The functions' names, by index, for the logs.
    functions: Vec<String>,
    calls: u64,
    started: Instant,
}

impl ChildProc {
    /// Starts a child, handshakes (`Hello`), loads its functions (`Load`) and waits for
    /// `Loaded`, within [`LOAD_TIMEOUT`]. `Err` is why it could not: a failed import is the
    /// load error's message (`pipelines[i].functions[j] (<function>): <reason>`); past the
    /// timeout, `python worker did not load within <timeout>`. The child is reaped on `Err`.
    pub fn spawn(spec: &ChildSpec) -> Result<ChildProc, String> {
        Self::spawn_with_load_timeout(spec, LOAD_TIMEOUT)
    }

    /// [`ChildProc::spawn`] with another load timeout: for tests; walle uses [`LOAD_TIMEOUT`].
    #[doc(hidden)]
    pub fn spawn_with_load_timeout(
        spec: &ChildSpec,
        load_timeout: Duration,
    ) -> Result<ChildProc, String> {
        let (socket, theirs) =
            UnixStream::pair().map_err(|e| format!("python worker: socketpair: {e}"))?;
        let mut process = Command::new(&spec.program)
            .args(&spec.args)
            .stdin(Stdio::from(OwnedFd::from(theirs)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                format!(
                    "python worker: cannot start {}: {e}",
                    spec.program.display()
                )
            })?;
        let pid = process.id();
        if let Some(stdout) = process.stdout.take() {
            log_lines(stdout, &spec.pipeline, pid, Stream::Stdout);
        }
        if let Some(stderr) = process.stderr.take() {
            log_lines(stderr, &spec.pipeline, pid, Stream::Stderr);
        }
        let mut child = ChildProc {
            process: Arc::new(Mutex::new(process)),
            killed: Arc::new(AtomicU8::new(0)),
            socket: Some(socket),
            pid,
            pipeline: spec.pipeline.clone(),
            functions: spec
                .load
                .functions
                .iter()
                .map(|f| f.function.clone())
                .collect(),
            calls: 0,
            started: Instant::now(),
        };
        let deadline = Instant::now() + load_timeout;
        match child.load(spec, deadline) {
            Ok(()) => Ok(child),
            Err(Loading::TimedOut) => {
                child.kill_now();
                Err(format!(
                    "python worker did not load within {load_timeout:?}"
                ))
            }
            Err(Loading::Failed(e)) => {
                child.reap_or_kill();
                Err(e)
            }
        }
    }

    fn load(&mut self, spec: &ChildSpec, deadline: Instant) -> Result<(), Loading> {
        let hello = ToChild::Hello {
            version: wire::VERSION.to_owned(),
            protocol: wire::PROTOCOL,
        };
        match self.exchange(&hello, deadline)? {
            FromChild::Hello { version, protocol } => {
                wire::check_hello(&version, protocol).map_err(Loading::Failed)?
            }
            other => return Err(Loading::Failed(self.unexpected("Hello", &other))),
        }
        let load = ToChild::Load {
            venv: spec.venv.clone(),
            spec: spec.load.clone(),
        };
        match self.exchange(&load, deadline)? {
            FromChild::Loaded(Ok(())) => {}
            FromChild::Loaded(Err(e)) => {
                return Err(Loading::Failed(
                    e.into_load_error(spec.load.index).to_string(),
                ));
            }
            other => return Err(Loading::Failed(self.unexpected("Loaded", &other))),
        }
        // Requests set their own timeouts; none is left behind.
        if let Some(socket) = &self.socket {
            socket.set_read_timeout(None).ok();
            socket.set_write_timeout(None).ok();
        }
        Ok(())
    }

    /// One message and its answer during [`ChildProc::spawn`], by `deadline` (the whole
    /// load's, not per read).
    fn exchange(&mut self, message: &ToChild, deadline: Instant) -> Result<FromChild, Loading> {
        let socket = self.socket.as_mut().expect("open while loading");
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|r| !r.is_zero())
            .ok_or(Loading::TimedOut)?;
        socket
            .set_write_timeout(Some(remaining))
            .map_err(|e| Loading::Failed(e.to_string()))?;
        wire::write_frame(socket, message).map_err(Loading::of)?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|r| !r.is_zero())
            .ok_or(Loading::TimedOut)?;
        socket
            .set_read_timeout(Some(remaining))
            .map_err(|e| Loading::Failed(e.to_string()))?;
        match wire::read_frame::<FromChild>(socket) {
            Ok(Some(FromChild::Error(message))) => Err(Loading::Failed(message)),
            Ok(Some(answer)) => Ok(answer),
            Ok(None) => {
                let status = self.reap_or_kill();
                Err(Loading::Failed(format!(
                    "python worker exited while loading: {}",
                    describe(status)
                )))
            }
            Err(e) => Err(Loading::of(e)),
        }
    }

    /// Kills the child at once (SIGKILL) and reaps it, without logging a kill.
    fn kill_now(&mut self) {
        self.socket = None;
        let _ = self.process().kill();
        let _ = self.process().wait();
    }

    fn process(&self) -> MutexGuard<'_, Child> {
        self.process.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A handle that kills the child from another thread, even while a request waits on it
    /// (the pool's memory sampler, W9): the request then fails with the killer's reason.
    pub fn killer(&self) -> Killer {
        Killer {
            process: Arc::clone(&self.process),
            killed: Arc::clone(&self.killed),
        }
    }

    /// The reason a [`Killer`] killed the child with, if one did.
    fn killed_by(&self) -> Option<Kill> {
        kill_of(self.killed.load(Ordering::SeqCst))
    }

    fn unexpected(&self, expected: &str, got: &FromChild) -> String {
        format!("python worker: expected {expected}, got {got:?}")
    }

    /// The child's pid.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// How long ago the child started.
    pub fn age(&self) -> Duration {
        self.started.elapsed()
    }

    /// The calls (`Call`, `CallBatch`) the child answered: 0 while it is fresh (W9).
    pub fn calls_served(&self) -> u64 {
        self.calls
    }

    /// Sends a message that has no answer (`Schema`, `RouteFields`). `Err(Kill::Crash)` if
    /// the child is gone (it is reaped).
    pub fn send(&mut self, message: &ToChild) -> Result<(), Kill> {
        let Some(socket) = self.socket.as_mut() else {
            return Err(Kill::Crash);
        };
        socket.set_write_timeout(None).ok();
        match wire::write_frame(socket, message) {
            Ok(()) => Ok(()),
            Err(e) => {
                let kill = self.failed(e, "");
                Err(self.killed_by().unwrap_or(kill))
            }
        }
    }

    /// Sends a message that has an answer (`Recheck`, `Call`, `CallBatch`) and waits for it,
    /// up to `deadline` from now, if given. Past it the child is killed: `Err(Kill::Timeout)`.
    /// The child's end of stream (it died), a broken socket or a bad frame: the child is
    /// reaped (or killed) and its exit status logged at WARN: `Err(Kill::Crash)`. A
    /// [`FromChild::Error`] (a protocol error; the child exits after it) is a crash too.
    pub fn request(
        &mut self,
        message: &ToChild,
        deadline: Option<Duration>,
    ) -> Result<FromChild, Kill> {
        let answer = self.exchange_request(message, deadline);
        // Killed by a `Killer` meanwhile: its reason, whatever the socket showed.
        answer.map_err(|kill| self.killed_by().unwrap_or(kill))
    }

    fn exchange_request(
        &mut self,
        message: &ToChild,
        deadline: Option<Duration>,
    ) -> Result<FromChild, Kill> {
        let function = match message {
            ToChild::Call { function, .. } | ToChild::CallBatch { function, .. } => {
                self.functions.get(*function).cloned().unwrap_or_default()
            }
            _ => String::new(),
        };
        let Some(socket) = self.socket.as_mut() else {
            return Err(Kill::Crash);
        };
        let start = Instant::now();
        // A zero timeout is refused by the socket: the least is 1 ms.
        let timeout = deadline.map(|d| d.max(Duration::from_millis(1)));
        if let Err(e) = socket.set_write_timeout(timeout) {
            return Err(self.failed(e.into(), &function));
        }
        if let Err(e) = wire::write_frame(socket, message) {
            return Err(self.failed(e, &function));
        }
        let remaining = match timeout {
            Some(t) => match t.checked_sub(start.elapsed()) {
                Some(r) if !r.is_zero() => Some(r),
                _ => {
                    self.kill_for(Kill::Timeout, &function);
                    return Err(Kill::Timeout);
                }
            },
            None => None,
        };
        if let Err(e) = socket.set_read_timeout(remaining) {
            return Err(self.failed(e.into(), &function));
        }
        match wire::read_frame::<FromChild>(socket) {
            Ok(Some(FromChild::Error(error))) => {
                tracing::warn!(
                    pipeline = %self.pipeline,
                    child = self.pid,
                    function = %function,
                    error = %error,
                    "python worker refused a request"
                );
                Err(self.crashed(&function))
            }
            Ok(Some(answer)) => {
                if matches!(message, ToChild::Call { .. } | ToChild::CallBatch { .. }) {
                    self.calls += 1;
                }
                Ok(answer)
            }
            Ok(None) => Err(self.crashed(&function)),
            Err(e) => Err(self.failed(e, &function)),
        }
    }

    /// Why a frame could not be written or read: a timeout kills the child (`Timeout`); else
    /// the child is reaped, or killed if it is still running (`Crash`).
    fn failed(&mut self, error: FrameError, function: &str) -> Kill {
        if let FrameError::Io(e) = &error
            && matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            )
        {
            self.kill_for(Kill::Timeout, function);
            return Kill::Timeout;
        }
        let died = matches!(
            &error,
            FrameError::Io(e) if matches!(
                e.kind(),
                io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
            )
        );
        if died {
            return self.crashed(function);
        }
        tracing::warn!(
            pipeline = %self.pipeline,
            child = self.pid,
            function = %function,
            error = %error,
            "python worker socket failed"
        );
        self.kill_for(Kill::Crash, function);
        Kill::Crash
    }

    /// The child's socket ended under a request: it died, or a [`Killer`] killed it. Reaps it
    /// and logs its status.
    fn crashed(&mut self, function: &str) -> Kill {
        let status = self.reap_or_kill();
        if let Some(reason) = self.killed_by() {
            tracing::warn!(
                pipeline = %self.pipeline,
                child = self.pid,
                function = %function,
                reason = reason.as_str(),
                status = %describe(status),
                "python worker killed"
            );
            return reason;
        }
        tracing::warn!(
            pipeline = %self.pipeline,
            child = self.pid,
            function = %function,
            reason = Kill::Crash.as_str(),
            status = %describe(status),
            "python worker died during a call"
        );
        Kill::Crash
    }

    /// Kills the child (SIGKILL) for `reason` (a memory kill, by the pool) and reaps it.
    pub fn kill(&mut self, reason: Kill) {
        self.kill_for(reason, "");
    }

    fn kill_for(&mut self, reason: Kill, function: &str) {
        if self.socket.is_none() {
            return;
        }
        self.socket = None;
        let _ = self.process().kill();
        let status = self.process().wait().ok();
        tracing::warn!(
            pipeline = %self.pipeline,
            child = self.pid,
            function = %function,
            reason = reason.as_str(),
            status = %describe(status),
            "python worker killed"
        );
    }

    /// Closes the socket and waits up to [`REAP_GRACE`] for the child to exit, else kills it;
    /// its exit status, if it could be read.
    fn reap_or_kill(&mut self) -> Option<ExitStatus> {
        self.socket = None;
        self.wait_or_kill(REAP_GRACE)
    }

    fn wait_or_kill(&mut self, grace: Duration) -> Option<ExitStatus> {
        let start = Instant::now();
        loop {
            // Not the guard in the scrutinee: an arm locks it again.
            let exited = self.process().try_wait();
            match exited {
                Ok(Some(status)) => return Some(status),
                Ok(None) if start.elapsed() < grace => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(None) | Err(_) => {
                    let _ = self.process().kill();
                    return self.process().wait().ok();
                }
            }
        }
    }

    /// The child's resident memory in bytes (PL5): Linux `/proc/<pid>/statm`, macOS
    /// `ps -o rss= -p <pid>`. `None` if it cannot be read (the child is gone).
    pub fn rss(&self) -> Option<u64> {
        resident_memory(self.pid)
    }

    /// Stops the child (PL3): closes its socket, which it exits on, waits up to
    /// [`STOP_GRACE`], then kills it.
    pub fn stop(mut self) {
        if self.socket.take().is_some() {
            self.wait_or_kill(STOP_GRACE);
        }
    }
}

impl Drop for ChildProc {
    /// A child is never left behind: one not stopped yet is killed.
    fn drop(&mut self) {
        if self.socket.take().is_some() {
            let _ = self.process().kill();
            let _ = self.process().wait();
        }
    }
}

/// Kills a [`ChildProc`] from another thread ([`ChildProc::killer`]).
#[derive(Debug, Clone)]
pub struct Killer {
    process: Arc<Mutex<Child>>,
    killed: Arc<AtomicU8>,
}

impl Killer {
    /// Kills the child (SIGKILL) for `reason`; the request waiting on it, if any, fails with
    /// `reason`, and the child is reaped by its `ChildProc`. Nothing if it was reaped already.
    pub fn kill(&self, reason: Kill) {
        self.killed.store(kill_code(reason), Ordering::SeqCst);
        let _ = self
            .process
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .kill();
    }
}

fn kill_code(kill: Kill) -> u8 {
    match kill {
        Kill::Timeout => 1,
        Kill::Crash => 2,
        Kill::Memory => 3,
    }
}

fn kill_of(code: u8) -> Option<Kill> {
    match code {
        1 => Some(Kill::Timeout),
        2 => Some(Kill::Crash),
        3 => Some(Kill::Memory),
        _ => None,
    }
}

/// `exit code N`, `signal N (SIGNAME)`, or `unknown` when the status could not be read.
fn describe(status: Option<ExitStatus>) -> String {
    let Some(status) = status else {
        return "unknown".to_owned();
    };
    if let Some(code) = status.code() {
        return format!("exit code {code}");
    }
    match status.signal() {
        Some(signal) => match signal_name(signal) {
            Some(name) => format!("signal {signal} ({name})"),
            None => format!("signal {signal}"),
        },
        None => status.to_string(),
    }
}

/// The name of a signal a child commonly dies of.
fn signal_name(signal: i32) -> Option<&'static str> {
    Some(match signal {
        4 => "SIGILL",
        6 => "SIGABRT",
        8 => "SIGFPE",
        9 => "SIGKILL",
        11 => "SIGSEGV",
        13 => "SIGPIPE",
        15 => "SIGTERM",
        #[cfg(target_os = "linux")]
        7 => "SIGBUS",
        #[cfg(not(target_os = "linux"))]
        10 => "SIGBUS",
        _ => return None,
    })
}

/// Why a child did not load.
enum Loading {
    /// Past the load timeout.
    TimedOut,
    Failed(String),
}

impl Loading {
    fn of(error: FrameError) -> Loading {
        match &error {
            FrameError::Io(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                Loading::TimedOut
            }
            _ => Loading::Failed(error.to_string()),
        }
    }
}

#[derive(Clone, Copy)]
enum Stream {
    Stdout,
    Stderr,
}

/// The most of one line of a child's output walle keeps (R11): the rest of a longer line is
/// dropped, so output without line ends (a progress bar, `print(x, end="")`, binary writes)
/// cannot grow walle's own memory.
const LINE_CAP: usize = 64 * 1024;

/// What ends a logged line cut at [`LINE_CAP`].
const TRUNCATED: &str = "… (truncated)";

/// Logs each line of a child's `stream` on a thread of its own until it closes: stdout at
/// INFO, stderr at WARN. Lines end at `\n` or `\r`, and are cut at [`LINE_CAP`] bytes.
fn log_lines(stream: impl Read + Send + 'static, pipeline: &str, pid: u32, kind: Stream) {
    let owned = pipeline.to_owned();
    let name = match kind {
        Stream::Stdout => "walle-python-stdout",
        Stream::Stderr => "walle-python-stderr",
    };
    let spawned = std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            let pipeline = owned;
            let mut line = Vec::new();
            read_lines(BufReader::new(stream), &mut line, |text| match kind {
                Stream::Stdout => tracing::info!(pipeline = %pipeline, child = pid, "{text}"),
                Stream::Stderr => tracing::warn!(pipeline = %pipeline, child = pid, "{text}"),
            });
        });
    if let Err(e) = spawned {
        tracing::warn!(pipeline = %pipeline, child = pid, "cannot log the python worker's output: {e}");
    }
}

/// Each line of `reader` to `emit`, until it ends or fails, with `line` as the buffer (R11).
/// A line ends at `\n` or `\r`; empty lines (as between `\r` and `\n`) are skipped. A line
/// over [`LINE_CAP`] bytes keeps its first [`LINE_CAP`] bytes and ends with [`TRUNCATED`]; the
/// rest of it is read and dropped, so `line` never holds more than [`LINE_CAP`] bytes.
fn read_lines(mut reader: impl BufRead, line: &mut Vec<u8>, mut emit: impl FnMut(&str)) {
    let mut truncated = false;
    let mut flush = |line: &mut Vec<u8>, truncated: &mut bool| {
        if !line.is_empty() || *truncated {
            let text = String::from_utf8_lossy(line);
            match *truncated {
                true => emit(&format!("{text}{TRUNCATED}")),
                false => emit(&text),
            }
        }
        line.clear();
        *truncated = false;
    };
    loop {
        let buf = match reader.fill_buf() {
            Ok([]) => break,
            Ok(buf) => buf,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        let end = buf.iter().position(|&b| b == b'\n' || b == b'\r');
        let text = &buf[..end.unwrap_or(buf.len())];
        let room = LINE_CAP - line.len();
        if text.len() > room {
            truncated = true;
        }
        line.extend_from_slice(&text[..text.len().min(room)]);
        let used = end.map_or(buf.len(), |end| end + 1);
        reader.consume(used);
        if end.is_some() {
            flush(line, &mut truncated);
        }
    }
    flush(line, &mut truncated);
}

/// Process `pid`'s resident memory in bytes (PL5): Linux `/proc/<pid>/statm`, macOS
/// `ps -o rss= -p <pid>`. `None` if it cannot be read (the process is gone).
#[cfg(target_os = "linux")]
pub fn resident_memory(pid: u32) -> Option<u64> {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    Some(statm_pages(&statm)? * page_size())
}

/// Process `pid`'s resident memory in bytes (PL5): Linux `/proc/<pid>/statm`, macOS
/// `ps -o rss= -p <pid>`. `None` if it cannot be read (the process is gone).
#[cfg(not(target_os = "linux"))]
pub fn resident_memory(pid: u32) -> Option<u64> {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    ps_kib(&String::from_utf8_lossy(&out.stdout)).map(|kib| kib * 1024)
}

/// The resident pages in a `/proc/<pid>/statm`: its second field.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn statm_pages(statm: &str) -> Option<u64> {
    statm.split_whitespace().nth(1)?.parse().ok()
}

/// The resident KiB `ps -o rss=` printed.
#[cfg_attr(target_os = "linux", allow(dead_code))]
fn ps_kib(out: &str) -> Option<u64> {
    out.trim().parse().ok()
}

/// The page size, from the auxiliary vector's `AT_PAGESZ` (no `libc`); 4 KiB if unreadable.
#[cfg(target_os = "linux")]
fn page_size() -> u64 {
    use std::sync::OnceLock;
    static PAGE: OnceLock<u64> = OnceLock::new();
    *PAGE.get_or_init(|| {
        std::fs::read("/proc/self/auxv")
            .ok()
            .and_then(|auxv| auxv_page_size(&auxv))
            .unwrap_or(4096)
    })
}

/// `AT_PAGESZ` (6) in an auxiliary vector of native-endian `usize` pairs.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn auxv_page_size(auxv: &[u8]) -> Option<u64> {
    const AT_PAGESZ: u64 = 6;
    let (words, _) = auxv.as_chunks::<{ size_of::<usize>() }>();
    let mut words = words.iter().map(|w| usize::from_ne_bytes(*w) as u64);
    while let (Some(key), Some(value)) = (words.next(), words.next()) {
        if key == AT_PAGESZ {
            return Some(value);
        }
        if key == 0 {
            return None;
        }
    }
    None
}

/// The delay before restarting a pipeline's child (W8): 1 s, doubling to at most 30 s, back to
/// 1 s once a child lived 60 s.
#[derive(Debug, Clone)]
pub struct Backoff {
    next: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new()
    }
}

impl Backoff {
    pub fn new() -> Self {
        Backoff {
            next: BACKOFF_START,
        }
    }

    /// The delay before starting the replacement of a child that started at `started` and
    /// died (or failed to load) at `died`.
    pub fn delay(&mut self, started: Instant, died: Instant) -> Duration {
        if died.saturating_duration_since(started) >= BACKOFF_RESET {
            self.next = BACKOFF_START;
        }
        let delay = self.next;
        self.next = (self.next * 2).min(BACKOFF_MAX);
        delay
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    /// R11: output with no line end is cut at [`LINE_CAP`], the buffer never grows past it,
    /// and `\r` ends a line (a progress bar).
    #[test]
    fn lines_are_capped() {
        let mut out = vec![b'x'; 10 * LINE_CAP];
        out.extend_from_slice(b"\r10%\r20%\r\ndone\n\nlast");
        let mut line = Vec::new();
        let mut lines = Vec::new();
        read_lines(Cursor::new(out), &mut line, |l| lines.push(l.to_owned()));
        assert_eq!(lines.len(), 5, "{:?}", &lines[1..]);
        assert_eq!(lines[0], format!("{}{TRUNCATED}", "x".repeat(LINE_CAP)));
        assert_eq!(lines[1..], ["10%", "20%", "done", "last"]);
        assert!(line.capacity() <= 2 * LINE_CAP, "{}", line.capacity());
    }

    /// R11: a line of exactly [`LINE_CAP`] bytes is whole, not truncated.
    #[test]
    fn line_at_cap_is_whole() {
        let mut out = vec![b'y'; LINE_CAP];
        out.push(b'\n');
        let mut lines = Vec::new();
        read_lines(Cursor::new(out), &mut Vec::new(), |l| {
            lines.push(l.to_owned())
        });
        assert_eq!(lines, ["y".repeat(LINE_CAP)]);
    }

    use super::*;

    #[test]
    fn parses_resident_memory() {
        assert_eq!(statm_pages("12345 678 90 1 0 2 0\n"), Some(678));
        assert_eq!(statm_pages(""), None);
        assert_eq!(ps_kib("  20480\n"), Some(20480));
        assert_eq!(ps_kib(""), None);
    }

    #[test]
    fn reads_the_page_size_from_an_auxv() {
        let pairs: [usize; 6] = [33, 7, 6, 16384, 0, 0];
        let auxv: Vec<u8> = pairs.iter().flat_map(|w| w.to_ne_bytes()).collect();
        assert_eq!(auxv_page_size(&auxv), Some(16384));
        let none: Vec<u8> = [0usize, 0].iter().flat_map(|w| w.to_ne_bytes()).collect();
        assert_eq!(auxv_page_size(&none), None);
    }

    #[test]
    fn describes_exit_statuses() {
        assert_eq!(
            describe(Some(ExitStatus::from_raw(11))),
            "signal 11 (SIGSEGV)"
        );
        assert_eq!(describe(Some(ExitStatus::from_raw(2 << 8))), "exit code 2");
        assert_eq!(describe(None), "unknown");
    }
}
