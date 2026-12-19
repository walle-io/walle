use std::sync::Mutex;
use std::time::Duration;

use walle_core::{
    CallKind, Change, Declared, Op, PythonError, PythonFunction, PythonOutput, PythonStep,
    RouteField, Specials, Undeclared,
};

type Call = Box<dyn Fn(&Change) -> Result<Vec<PythonOutput>, PythonError> + Send + Sync>;

/// What a fake batch function returns for one call (see [`PythonStep::call_batch`]).
pub type BatchResult = Result<Vec<Result<Vec<PythonOutput>, PythonError>>, PythonError>;

type BatchCall = Box<dyn Fn(&[Change]) -> BatchResult + Send + Sync>;

type OnHold = Box<dyn Fn(usize) + Send + Sync>;

enum Body {
    Change(Call),
    Batch(BatchCall),
}

struct Function {
    function: PythonFunction,
    tables: Option<Vec<String>>,
    ops: Option<Vec<Op>>,
    call: Body,
}

/// A [`PythonStep`] for tests, without Python: each function is a closure, called on the
/// worker's blocking thread (so it may block or loop to play a stuck call). A function takes
/// every table and op unless [`Self::tables`] or [`Self::ops`] narrow it; it never takes a
/// truncate or a message. Every call is logged.
#[derive(Default)]
pub struct FakePython {
    functions: Vec<Function>,
    /// `functions()`' answer, kept in step with `functions`.
    listed: Vec<PythonFunction>,
    calls: Mutex<Vec<(String, Change)>>,
    batch_calls: Mutex<Vec<(String, Vec<Change>)>>,
    /// [`PythonStep::degraded_reasons`]' answer, set by [`Self::set_degraded`].
    degraded: Mutex<Vec<String>>,
    /// [`PythonStep::kills_on_timeout`]' answer, set by [`Self::kills_on_timeout`].
    kills_on_timeout: bool,
    /// Every [`PythonStep::hold`] call, in order.
    holds: Mutex<Vec<usize>>,
    /// Called on every [`PythonStep::hold`], set by [`Self::on_hold`].
    on_hold: Option<OnHold>,
}

impl FakePython {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends the function `name` with `timeout`, taking every table and op.
    pub fn function(
        mut self,
        name: &str,
        timeout: Duration,
        call: impl Fn(&Change) -> Result<Vec<PythonOutput>, PythonError> + Send + Sync + 'static,
    ) -> Self {
        let function = PythonFunction {
            name: name.to_owned(),
            timeout,
            undeclared: None,
            kind: CallKind::Change,
        };
        self.listed.push(function.clone());
        self.functions.push(Function {
            function,
            tables: None,
            ops: None,
            call: Body::Change(Box::new(call)),
        });
        self
    }

    /// Appends the batch function `name` with `timeout`, taking every table and op: `call` gets
    /// each batch call's changes (one table's).
    pub fn batch_function(
        mut self,
        name: &str,
        timeout: Duration,
        call: impl Fn(&[Change]) -> BatchResult + Send + Sync + 'static,
    ) -> Self {
        let function = PythonFunction {
            name: name.to_owned(),
            timeout,
            undeclared: None,
            kind: CallKind::Batch {
                specials: Specials::Reject,
            },
        };
        self.listed.push(function.clone());
        self.functions.push(Function {
            function,
            tables: None,
            ops: None,
            call: Body::Batch(Box::new(call)),
        });
        self
    }

    /// The last function takes only changes of these tables (`<namespace>.<table>`).
    pub fn tables(mut self, tables: &[&str]) -> Self {
        self.last().tables = Some(tables.iter().map(|t| (*t).to_owned()).collect());
        self
    }

    /// The last function declares only these ops; the others of its tables are `undeclared`.
    pub fn ops(mut self, ops: &[Op], undeclared: Option<Undeclared>) -> Self {
        self.last().ops = Some(ops.to_vec());
        self.last().function.undeclared = undeclared;
        let listed = self.last().function.clone();
        *self.listed.last_mut().expect("a function") = listed;
        self
    }

    /// Every per-change call so far, in order: the function's name and the change it was given.
    pub fn calls(&self) -> Vec<(String, Change)> {
        self.calls.lock().unwrap().clone()
    }

    /// Every batch call so far, in order: the function's name and the changes it was given.
    pub fn batch_calls(&self) -> Vec<(String, Vec<Change>)> {
        self.batch_calls.lock().unwrap().clone()
    }

    /// From now on [`PythonStep::degraded_reasons`] answers `reasons` (as a function loaded
    /// unchecked or failing its type check would).
    pub fn set_degraded(&self, reasons: &[&str]) {
        *self.degraded.lock().unwrap() = reasons.iter().map(|r| (*r).to_owned()).collect();
    }

    /// Whether the step claims to kill its own calls past their timeout
    /// ([`PythonStep::kills_on_timeout`]). The fake never kills a call itself: a function plays a
    /// kill by returning [`PythonError::killed`].
    pub fn kills_on_timeout(mut self, kills: bool) -> Self {
        self.kills_on_timeout = kills;
        self
    }

    /// Calls `f` with each partition count the worker reports through [`PythonStep::hold`]:
    /// to play a step that releases its waiting calls on `hold(0)` (a process pool, R7).
    pub fn on_hold(mut self, f: impl Fn(usize) + Send + Sync + 'static) -> Self {
        self.on_hold = Some(Box::new(f));
        self
    }

    /// Every partition count the worker reported through [`PythonStep::hold`], in order.
    pub fn holds(&self) -> Vec<usize> {
        self.holds.lock().unwrap().clone()
    }

    fn last(&mut self) -> &mut Function {
        self.functions.last_mut().expect("a function")
    }
}

/// One output: `change` as it is, setting nothing else.
pub fn python_out(change: Change) -> PythonOutput {
    PythonOutput {
        change,
        route: None,
        key: None,
    }
}

impl PythonStep for FakePython {
    fn functions(&self) -> &[PythonFunction] {
        &self.listed
    }

    fn declares(&self, function: usize, change: &Change) -> Declared {
        let f = &self.functions[function];
        if matches!(change.op, Op::Truncate | Op::Message) {
            return Declared::NotItsTable;
        }
        let table = format!("{}.{}", change.namespace, change.table);
        if f.tables.as_ref().is_some_and(|t| !t.contains(&table)) {
            return Declared::NotItsTable;
        }
        if f.ops.as_ref().is_some_and(|ops| !ops.contains(&change.op)) {
            return Declared::Undeclared;
        }
        Declared::Yes
    }

    fn degraded_reasons(&self) -> Vec<String> {
        self.degraded.lock().unwrap().clone()
    }

    fn kills_on_timeout(&self) -> bool {
        self.kills_on_timeout
    }

    fn hold(&self, partitions: usize) {
        self.holds.lock().unwrap().push(partitions);
        if let Some(f) = &self.on_hold {
            f(partitions);
        }
    }

    fn call(
        &self,
        function: usize,
        change: &Change,
        _route_fields: &[RouteField],
    ) -> Result<Vec<PythonOutput>, PythonError> {
        let f = &self.functions[function];
        self.calls
            .lock()
            .unwrap()
            .push((f.function.name.clone(), change.clone()));
        match &f.call {
            Body::Change(call) => call(change),
            Body::Batch(_) => Err(PythonError::failed(format!(
                "{}: a batch function called per change",
                f.function.name
            ))),
        }
    }

    fn call_batch(
        &self,
        function: usize,
        changes: &[Change],
        _route_fields: &[RouteField],
    ) -> BatchResult {
        let f = &self.functions[function];
        self.batch_calls
            .lock()
            .unwrap()
            .push((f.function.name.clone(), changes.to_vec()));
        match &f.call {
            Body::Batch(call) => call(changes),
            Body::Change(_) => Err(PythonError::failed(format!(
                "{}: a per-change function called per batch",
                f.function.name
            ))),
        }
    }
}
