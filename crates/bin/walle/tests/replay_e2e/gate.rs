//! A webhook receiver that can keep a request waiting for its answer, so that a test can act while
//! walle is known to be in the middle of a call.

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use tokio::sync::oneshot;
use tokio_util::task::AbortOnDropHandle;

use super::*;

/// What becomes of a request.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Answer {
    Accept,
    /// No answer until [`Gate::release`].
    Hold,
    /// An answer with this status.
    Refuse(u16),
}

/// A request as it arrived.
#[derive(Clone, Debug)]
pub struct Call {
    pub changes: Vec<Got>,
    pub answer: Answer,
}

impl Call {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.changes[0].header(name)
    }

    pub fn number(&self, name: &str) -> Option<u64> {
        let value = self.header(name)?;
        Some(value.parse().expect("a number"))
    }

    /// The epoch of the replay's run that sent it; `None`: live delivery did.
    pub fn run(&self) -> Option<u64> {
        self.number("walle-replay-epoch")
    }
}

type Rule = Box<dyn FnMut(&Call) -> Answer + Send>;

struct Inner {
    calls: Vec<Call>,
    rule: Rule,
    /// The calls that wait, by their place in `calls`.
    held: BTreeMap<usize, oneshot::Sender<()>>,
    /// The held calls whose caller went away before there was an answer.
    abandoned: Vec<usize>,
}

#[derive(Clone)]
pub struct Gate {
    inner: Arc<Mutex<Inner>>,
    url: String,
    _server: Arc<AbortOnDropHandle<()>>,
}

impl Gate {
    /// One that accepts everything.
    pub async fn start() -> Self {
        let inner = Arc::new(Mutex::new(Inner {
            calls: vec![],
            rule: Box::new(|_| Answer::Accept),
            held: BTreeMap::new(),
            abandoned: vec![],
        }));
        let app = Router::new()
            .fallback(receive)
            .with_state(Arc::clone(&inner));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("a port");
        let url = format!("http://{}", listener.local_addr().expect("an address"));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("the receiver");
        });
        Self {
            inner,
            url,
            _server: Arc::new(AbortOnDropHandle::new(server)),
        }
    }

    /// The config of a sink that sends here. Its timeout is longer than any test holds a call.
    pub fn config(&self) -> String {
        format!(r#"{{ url: "{}/gate", timeout_ms: 600000 }}"#, self.url)
    }

    /// What becomes of the requests from now on.
    pub fn rule(&self, rule: impl FnMut(&Call) -> Answer + Send + 'static) {
        self.inner.lock().unwrap().rule = Box::new(rule);
    }

    /// Holds the calls of the replay's run `epoch` (`None`: of any) once it has accepted `changes`
    /// more of it.
    pub fn hold_after(&self, epoch: Option<u64>, changes: usize) {
        let mut accepted = 0;
        self.rule(move |call| {
            if call.run().is_none() || epoch.is_some_and(|epoch| call.run() != Some(epoch)) {
                return Answer::Accept;
            }
            if accepted >= changes {
                return Answer::Hold;
            }
            accepted += call.changes.len();
            Answer::Accept
        });
    }

    pub fn calls(&self) -> Vec<Call> {
        self.inner.lock().unwrap().calls.clone()
    }

    /// Every change that arrived, whatever was answered: a receiver may have used it.
    pub fn got(&self) -> Vec<Got> {
        let calls = self.calls().into_iter();
        calls.flat_map(|call| call.changes).collect()
    }

    /// The calls that wait for an answer.
    pub fn held(&self) -> Vec<Call> {
        let inner = self.inner.lock().unwrap();
        inner
            .held
            .keys()
            .map(|at| inner.calls[*at].clone())
            .collect()
    }

    /// The held calls whose caller closed the connection instead of waiting on.
    pub fn abandoned(&self) -> Vec<Call> {
        let inner = self.inner.lock().unwrap();
        let of = |at: &usize| inner.calls[*at].clone();
        inner.abandoned.iter().map(of).collect()
    }

    /// Accepts the held calls that `which` selects.
    pub fn release(&self, which: impl Fn(&Call) -> bool) {
        let mut inner = self.inner.lock().unwrap();
        let held = std::mem::take(&mut inner.held);
        for (at, answer) in held {
            if which(&inner.calls[at]) {
                // The caller may be gone.
                let _ = answer.send(());
            } else {
                inner.held.insert(at, answer);
            }
        }
    }

    /// Accepts everything, also what waits.
    pub fn open(&self) {
        self.rule(|_| Answer::Accept);
        self.release(|_| true);
    }
}

/// A held call, for as long as its caller waits: the server drops it with the connection.
struct Waiting {
    inner: Arc<Mutex<Inner>>,
    at: usize,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        // Not after a panic of the test, which poisons it.
        if let Ok(mut inner) = self.inner.lock()
            && inner.held.remove(&self.at).is_some()
        {
            inner.abandoned.push(self.at);
        }
    }
}

async fn receive(
    State(shared): State<Arc<Mutex<Inner>>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let body: Json = serde_json::from_slice(&body).expect("a JSON body");
    let headers: BTreeMap<_, _> = (headers.iter())
        .map(|(name, value)| {
            let value = value.to_str().expect("a text header");
            (name.as_str().to_owned(), value.to_owned())
        })
        .collect();
    let changes = body["changes"].as_array().expect("changes").iter();
    let mut call = Call {
        changes: changes
            .map(|change| Got {
                headers: headers.clone(),
                change: change.clone(),
            })
            .collect(),
        answer: Answer::Accept,
    };
    let (released, _waiting) = {
        let mut inner = shared.lock().unwrap();
        call.answer = (inner.rule)(&call);
        let answer = call.answer;
        inner.calls.push(call);
        match answer {
            Answer::Accept => return StatusCode::OK,
            Answer::Refuse(status) => return StatusCode::from_u16(status).expect("a status"),
            Answer::Hold => {
                let (release, released) = oneshot::channel();
                let at = inner.calls.len() - 1;
                inner.held.insert(at, release);
                let inner = Arc::clone(&shared);
                (released, Waiting { inner, at })
            }
        }
    };
    // Dropped unanswered at the end of the test.
    match released.await {
        Ok(()) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}
