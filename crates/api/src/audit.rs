//! Auditing of mutations (D12) and of sign-ins and sign-outs (D16): [`ApiContext::mutate`],
//! [`SignInAudit`], the `walle::audit` events and `walle.api.audit` counter, and the hourly
//! pruner.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use walle_core::audit::{AuditResult, AuditStore, NewAuditEvent};

use crate::auth::PrincipalKind;
use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::ApiError;
use crate::state::ApiState;

/// The `tracing` target of every audit event.
pub const TARGET: &str = "walle::audit";

/// The detail of the `503` a mutation gets when its `started` row cannot be stored.
pub const UNAVAILABLE: &str = "audit log unavailable";

/// The `walle.api.audit{action,result}` counter on `meter`.
pub fn events_counter(meter: &Meter) -> Counter<u64> {
    meter
        .u64_counter("walle.api.audit")
        .with_description("Audited API mutations, by action and result")
        .build()
}

/// The `actor_kind` of a principal of `kind`.
pub fn kind_name(kind: PrincipalKind) -> &'static str {
    match kind {
        PrincipalKind::Anonymous => "anonymous",
        PrincipalKind::Token => "token",
        PrincipalKind::Proxy => "proxy",
        PrincipalKind::Oidc => "oidc",
    }
}

/// Why a sign-in that reached walle with a valid flow did not succeed (D16).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInError {
    /// No role (D13): recorded `denied`, status 403.
    Denied(String),
    /// Anything else that went wrong (the code exchange, an invalid ID token, the session store):
    /// recorded `error` with the status of the answer.
    Error { status: StatusCode, detail: String },
}

/// A sign-in or sign-out being audited (D16): its `started` row is stored by
/// [`SignInAudit::begin`], before the session is created or ended, and its outcome by
/// [`SignInAudit::finish`]. Each outcome is also a `walle::audit` event and counted in
/// `walle.api.audit{action,result}`. Resource `global`; `params` hold `{token_id}` for tokens
/// or `{iss, sub, groups, role}` for OIDC, never a secret.
pub struct SignInAudit {
    state: ApiState,
    peer: SocketAddr,
    id: i64,
    event: NewAuditEvent,
}

impl SignInAudit {
    /// Stores the `started` row of `action` (`sign_in` or `sign_out`). When that fails the
    /// caller must not go on: `503 audit log unavailable`, so no sign-in goes unaudited.
    pub async fn begin(
        state: &ApiState,
        peer: SocketAddr,
        request_id: &str,
        action: &str,
        actor: &str,
        actor_kind: &str,
        params: serde_json::Value,
    ) -> Result<Self, ApiError> {
        let event = NewAuditEvent {
            actor: actor.to_owned(),
            actor_kind: actor_kind.to_owned(),
            action: action.to_owned(),
            resource: Resource::Global.to_string(),
            request_id: request_id.to_owned(),
            source_addr: peer.ip().to_canonical(),
            params,
        };
        match state.audit.begin(event.clone()).await {
            Ok(id) => Ok(Self {
                state: state.clone(),
                peer,
                id,
                event,
            }),
            Err(error) => {
                tracing::error!(
                    %error,
                    action,
                    request_id,
                    "cannot store the audit row; {action} refused"
                );
                Err(ApiError::Unavailable(UNAVAILABLE.into()))
            }
        }
    }

    /// Records the outcome: `ok` with the answer's status, or the [`SignInError`]. A failure to
    /// record is logged, and the row stays `started`.
    pub async fn finish(self, outcome: Result<StatusCode, SignInError>) {
        let (result, status, detail) = match outcome {
            Ok(status) => (AuditResult::Ok, status, None),
            Err(SignInError::Denied(detail)) => {
                (AuditResult::Denied, StatusCode::FORBIDDEN, Some(detail))
            }
            Err(SignInError::Error { status, detail }) => {
                (AuditResult::Error, status, Some(detail))
            }
        };
        let status = status.as_u16();
        if let Err(error) = self
            .state
            .audit
            .finish(self.id, result, status, detail.as_deref())
            .await
        {
            tracing::error!(
                %error,
                audit_id = self.id,
                action = %self.event.action,
                request_id = %self.event.request_id,
                "cannot record the outcome in the audit log; its row stays started"
            );
        }
        emit(&self.state, &self.event, result, status, self.peer);
    }
}

/// Audits a sign-in of `actor` (D16): [`SignInAudit::begin`], then [`SignInAudit::finish`]
/// with `outcome` (`ok` is status 200). `Err` is the `503` of a `started` row that could not be
/// stored.
pub async fn record_sign_in(
    state: &ApiState,
    peer: SocketAddr,
    request_id: &str,
    actor: &str,
    actor_kind: &str,
    params: serde_json::Value,
    outcome: Result<(), SignInError>,
) -> Result<(), ApiError> {
    let audit = SignInAudit::begin(
        state, peer, request_id, "sign_in", actor, actor_kind, params,
    )
    .await?;
    audit.finish(outcome.map(|()| StatusCode::OK)).await;
    Ok(())
}

/// [`record_sign_in`] for a sign-out: action `sign_out`.
pub async fn record_sign_out(
    state: &ApiState,
    peer: SocketAddr,
    request_id: &str,
    actor: &str,
    actor_kind: &str,
    params: serde_json::Value,
    outcome: Result<(), SignInError>,
) -> Result<(), ApiError> {
    let audit = SignInAudit::begin(
        state, peer, request_id, "sign_out", actor, actor_kind, params,
    )
    .await?;
    audit.finish(outcome.map(|()| StatusCode::OK)).await;
    Ok(())
}

/// The `walle::audit` event and the `walle.api.audit` count of one outcome.
fn emit(
    state: &ApiState,
    event: &NewAuditEvent,
    result: AuditResult,
    status: u16,
    peer: SocketAddr,
) {
    tracing::info!(
        target: TARGET,
        actor = %event.actor,
        action = %event.action,
        resource = %event.resource,
        result = %result,
        status,
        request_id = %event.request_id,
        peer = %peer,
        "api mutation"
    );
    state.audit_events.add(
        1,
        &[
            KeyValue::new("action", event.action.clone()),
            KeyValue::new("result", result.as_str()),
        ],
    );
}

impl ApiContext {
    /// Runs the mutation `op` of `action` on `resource`, audited (D12). In order:
    /// 1. authorize: a denial spends one of the caller's mutation budget (beyond it, `429` as in
    ///    step 2 and no row, so denials cannot flood the audit log), is stored as one `denied`
    ///    row whose params hold an id list's `count` but not its `ids`, and answers `403` (still
    ///    `403`, with an error logged, when that row cannot be stored); `op` is not run
    /// 2. the caller's mutation rate limit: beyond it, `429` (logged and counted, not audited)
    /// 3. store a `started` row: when that fails, `503 audit log unavailable` and `op` is never
    ///    polled, so no mutation is ever unaudited
    /// 4. await `op`
    /// 5. record `ok` (status 200) or `error` (the error's status, its message as `detail`).
    ///    A failure to record is logged; the response is unchanged, and the row stays
    ///    `started`.
    ///
    /// Steps 4 and 5 run in a task of their own, so a client that disconnects, or the request
    /// timeout, cannot stop a mutation between its change and its audit result: the handler
    /// stops waiting, the task does not. An `op` that panics is recorded as `error` `500`.
    ///
    /// Each outcome is also a `tracing` event on target `walle::audit` and the counter
    /// `walle.api.audit{action,result}`.
    ///
    /// `params` are the request's parameters as stored in the audit log. They must never hold
    /// payloads (row data, keys, changes): callers build them from their request DTOs' ids,
    /// flags and filter text only.
    pub async fn mutate<T: Send + 'static>(
        &self,
        action: Action,
        resource: Resource,
        params: serde_json::Value,
        op: impl Future<Output = Result<T, ApiError>> + Send + 'static,
    ) -> Result<T, ApiError> {
        self.mutate_with_status(action, resource, params, StatusCode::OK, op)
            .await
    }

    /// [`ApiContext::mutate`] for an operation whose success answers `success` (e.g. `201`),
    /// which is the status its `ok` row records.
    ///
    /// The op runs detached from the request, in its tracing span and with its request id, so
    /// the audit row is authoritative, not the response: a request timeout can answer `503`
    /// while the row later records `ok`.
    pub async fn mutate_with_status<T: Send + 'static>(
        &self,
        action: Action,
        resource: Resource,
        params: serde_json::Value,
        success: StatusCode,
        op: impl Future<Output = Result<T, ApiError>> + Send + 'static,
    ) -> Result<T, ApiError> {
        let event = NewAuditEvent {
            actor: self.principal.subject.clone(),
            actor_kind: kind_name(self.principal.kind).into(),
            action: action.as_str().into(),
            resource: resource.to_string(),
            request_id: self.request_id.clone(),
            source_addr: self.peer.ip().to_canonical(),
            params,
        };

        if let Err(denied) = self
            .state
            .authorizer
            .authorize(&self.principal, action, &resource)
        {
            self.check_mutation_rate(action, &resource)?;
            let event = NewAuditEvent {
                params: denied_params(event.params),
                ..event
            };
            let detail = denied.to_string();
            if let Err(error) = self.state.audit.record_denied(event.clone(), &detail).await {
                tracing::error!(
                    %error,
                    action = %action,
                    resource = %resource,
                    request_id = %self.request_id,
                    "cannot record a denied mutation in the audit log"
                );
            }
            self.emit(&event, AuditResult::Denied, 403);
            return Err(ApiError::Forbidden(detail));
        }

        self.check_mutation_rate(action, &resource)?;

        let id = match self.state.audit.begin(event.clone()).await {
            Ok(id) => id,
            Err(error) => {
                tracing::error!(
                    %error,
                    action = %action,
                    resource = %resource,
                    request_id = %self.request_id,
                    "cannot store the audit row; mutation refused"
                );
                return Err(ApiError::Unavailable(UNAVAILABLE.into()));
            }
        };

        let (context, task_event, task_resource) = (self.clone(), event.clone(), resource.clone());
        let task = tokio::spawn(crate::error::with_request_id(
            async move {
                let outcome = op.await;
                let (result, status, detail) = match &outcome {
                    Ok(_) => (AuditResult::Ok, success.as_u16(), None),
                    Err(error) => (
                        AuditResult::Error,
                        error.status().as_u16(),
                        Some(error.audit_detail(action)),
                    ),
                };
                let detail = detail.as_deref();
                context
                    .finish(
                        id,
                        &task_event,
                        action,
                        &task_resource,
                        result,
                        status,
                        detail,
                    )
                    .await;
                outcome
            }
            .instrument(tracing::Span::current()),
        ));
        match task.await {
            Ok(outcome) => outcome,
            Err(failed) => {
                match failed.is_cancelled() {
                    true => tracing::error!(
                        action = %action,
                        "api mutation cancelled by the runtime shutting down"
                    ),
                    false => {
                        tracing::error!(error = %failed, action = %action, "api mutation panicked")
                    }
                }
                let error = ApiError::Internal;
                let detail = error.to_string();
                self.finish(
                    id,
                    &event,
                    action,
                    &resource,
                    AuditResult::Error,
                    error.status().as_u16(),
                    Some(&detail),
                )
                .await;
                Err(error)
            }
        }
    }

    /// Takes one mutation from the caller's budget; beyond it, `429`, logged and counted.
    pub(crate) fn check_mutation_rate(
        &self,
        action: Action,
        resource: &Resource,
    ) -> Result<(), ApiError> {
        let Err(retry_after) = self.state.limits.check_mutation(&self.principal.subject) else {
            return Ok(());
        };
        tracing::warn!(
            actor = %self.principal.subject,
            action = %action,
            resource = %resource,
            request_id = %self.request_id,
            peer = %self.peer,
            retry_after = %humantime::format_duration(retry_after),
            "api mutation over the rate limit"
        );
        self.state
            .rate_limited
            .add(1, &[KeyValue::new("limit", "mutations")]);
        Err(ApiError::TooManyRequests { retry_after })
    }

    /// Records the outcome of the audit row `id` and emits it; a failure to record is logged.
    #[allow(clippy::too_many_arguments)]
    async fn finish(
        &self,
        id: i64,
        event: &NewAuditEvent,
        action: Action,
        resource: &Resource,
        result: AuditResult,
        status: u16,
        detail: Option<&str>,
    ) {
        if let Err(error) = self.state.audit.finish(id, result, status, detail).await {
            tracing::error!(
                %error,
                audit_id = id,
                action = %action,
                resource = %resource,
                request_id = %self.request_id,
                "cannot record the mutation's outcome in the audit log; its row stays started"
            );
        }
        self.emit(event, result, status);
    }

    fn emit(&self, event: &NewAuditEvent, result: AuditResult, status: u16) {
        emit(&self.state, event, result, status, self.peer);
    }
}

/// The params of a `denied` row: `params` without an `ids` list, which becomes its `count`, so
/// a denied caller cannot make each row hold a long list.
fn denied_params(mut params: serde_json::Value) -> serde_json::Value {
    if let Some(object) = params.as_object_mut()
        && let Some(serde_json::Value::Array(ids)) = object.remove("ids")
    {
        object.entry("count").or_insert(ids.len().into());
    }
    params
}

/// When the pruner first runs after it is spawned.
pub const PRUNE_FIRST: Duration = Duration::from_secs(60);

/// How often the pruner runs after that.
pub const PRUNE_EVERY: Duration = Duration::from_secs(60 * 60);

/// Deletes the audit rows older than `retention`, 1 minute after the call and then hourly,
/// until `shutdown` fires (a prune in progress is abandoned). Every API instance runs one; the
/// `DELETE` is idempotent. A failed prune is logged and retried at the next run.
pub fn spawn_pruner(
    store: Arc<dyn AuditStore>,
    retention: Duration,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut next = tokio::time::Instant::now() + PRUNE_FIRST;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep_until(next) => {}
            }
            let before = unix_micros(SystemTime::now())
                .saturating_sub(i64::try_from(retention.as_micros()).unwrap_or(i64::MAX));
            tokio::select! {
                () = shutdown.cancelled() => return,
                pruned = store.prune(before) => match pruned {
                    Ok(0) => {}
                    Ok(rows) => tracing::info!(rows, "pruned the audit log"),
                    Err(error) => tracing::warn!(%error, "cannot prune the audit log"),
                },
            }
            next += PRUNE_EVERY;
        }
    })
}

fn unix_micros(at: SystemTime) -> i64 {
    at.duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use tokio::sync::Notify;
    use walle_core::audit::{AuditError, AuditEvent, AuditFilter};
    use walle_testkit::MemoryAudit;

    use super::*;
    use crate::auth::{Principal, Role};
    use crate::error::Problem;
    use crate::state::ApiState;

    /// [`MemoryAudit`] whose `begin`, `finish` or `record_denied` can be made to fail.
    #[derive(Default)]
    struct Flaky {
        inner: MemoryAudit,
        fail_begin: AtomicBool,
        fail_finish: AtomicBool,
        fail_denied: AtomicBool,
        prunes: Mutex<Vec<i64>>,
    }

    fn down() -> AuditError {
        AuditError::Backend("system DB unavailable".into())
    }

    #[async_trait]
    impl AuditStore for Flaky {
        async fn begin(&self, e: NewAuditEvent) -> Result<i64, AuditError> {
            match self.fail_begin.load(Ordering::SeqCst) {
                true => Err(down()),
                false => self.inner.begin(e).await,
            }
        }

        async fn finish(
            &self,
            id: i64,
            result: AuditResult,
            status: u16,
            detail: Option<&str>,
        ) -> Result<(), AuditError> {
            match self.fail_finish.load(Ordering::SeqCst) {
                true => Err(down()),
                false => self.inner.finish(id, result, status, detail).await,
            }
        }

        async fn record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError> {
            match self.fail_denied.load(Ordering::SeqCst) {
                true => Err(down()),
                false => self.inner.record_denied(e, detail).await,
            }
        }

        async fn list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, AuditError> {
            self.inner.list(f).await
        }

        async fn prune(&self, before: i64) -> Result<u64, AuditError> {
            self.prunes.lock().unwrap().push(before);
            self.inner.prune(before).await
        }
    }

    /// A fake operation that counts how often it is polled.
    struct Op {
        polls: Arc<AtomicUsize>,
    }

    impl Op {
        fn new() -> Self {
            Self {
                polls: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn run<T>(
            &self,
            outcome: Result<T, ApiError>,
        ) -> impl Future<Output = Result<T, ApiError>> + use<T> {
            let polls = self.polls.clone();
            let mut outcome = Some(outcome);
            std::future::poll_fn(move |_| {
                polls.fetch_add(1, Ordering::SeqCst);
                std::task::Poll::Ready(outcome.take().expect("polled after ready"))
            })
        }

        fn polls(&self) -> usize {
            self.polls.load(Ordering::SeqCst)
        }
    }

    fn context(store: Arc<Flaky>, role: Role) -> ApiContext {
        let mut state = ApiState::for_tests();
        state.audit = store;
        ApiContext {
            principal: Principal {
                subject: "token:ci-bot".into(),
                kind: PrincipalKind::Token,
                role: Some(role),
                permissions: BTreeSet::new(),
                groups: Vec::new(),
                session: None,
            },
            peer: "[::ffff:10.1.2.3]:4000".parse().unwrap(),
            request_id: "req-1".into(),
            state,
        }
    }

    fn params() -> serde_json::Value {
        serde_json::json!({ "ids": [7] })
    }

    async fn rows(store: &Flaky) -> Vec<AuditEvent> {
        store
            .list(AuditFilter {
                after: None,
                limit: 100,
                actor: None,
                action: None,
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn ok_mutation_writes_started_then_ok() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let op = Op::new();
        let polls = op.polls.clone();
        let audit = store.clone();
        // The started row is there before the operation runs.
        let checked = async move {
            let started = rows(&audit).await;
            assert_eq!(started.len(), 1);
            assert_eq!(started[0].result, AuditResult::Started);
            assert_eq!(polls.load(Ordering::SeqCst), 0);
            Ok::<_, ApiError>("done")
        };
        let value = context
            .mutate(
                Action::PausePipeline,
                Resource::Pipeline("orders".into()),
                params(),
                checked,
            )
            .await
            .unwrap();
        assert_eq!(value, "done");
        assert_eq!(
            context
                .mutate(Action::SkipDlq, Resource::Global, params(), op.run(Ok(1)))
                .await
                .unwrap(),
            1
        );
        assert_eq!(op.polls(), 1);

        let events = rows(&store).await;
        assert_eq!(events.len(), 2);
        let pause = &events[1];
        assert_eq!(pause.result, AuditResult::Ok);
        assert_eq!(pause.status, Some(200));
        assert_eq!(pause.detail, None);
        assert_eq!(pause.actor, "token:ci-bot");
        assert_eq!(pause.actor_kind, "token");
        assert_eq!(pause.action, "pause_pipeline");
        assert_eq!(pause.resource, "pipeline:orders");
        assert_eq!(pause.request_id, "req-1");
        assert_eq!(
            pause.source_addr,
            "10.1.2.3".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(pause.params, params());
        assert_eq!(events[0].action, "skip_dlq");
        assert_eq!(events[0].resource, "global");
    }

    #[tokio::test]
    async fn failing_op_records_error_and_status() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Admin);
        let op = Op::new();
        let error = context
            .mutate::<()>(
                Action::ResumePipeline,
                Resource::Pipeline("orders".into()),
                params(),
                op.run(Err(ApiError::Conflict(
                    "pipeline orders is not paused".into(),
                ))),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error}");
        assert_eq!(op.polls(), 1);
        let event = &rows(&store).await[0];
        assert_eq!(event.result, AuditResult::Error);
        assert_eq!(event.status, Some(409));
        assert_eq!(
            event.detail.as_deref(),
            Some("pipeline orders is not paused")
        );
    }

    #[tokio::test]
    async fn denied_is_recorded_and_op_not_run() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Viewer);
        let op = Op::new();
        let error = context
            .mutate(
                Action::DiscardDlq,
                Resource::Pipeline("orders".into()),
                params(),
                op.run(Ok(())),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status(), StatusCode::FORBIDDEN);
        let message = error.to_string();
        assert!(message.contains("discard_dlq"), "{message}");
        assert_eq!(op.polls(), 0);
        let events = rows(&store).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].result, AuditResult::Denied);
        assert_eq!(events[0].status, Some(403));
        assert_eq!(events[0].detail.as_deref(), Some(message.as_str()));

        // A denial the store cannot record is still a 403.
        store.fail_denied.store(true, Ordering::SeqCst);
        let error = context
            .mutate(
                Action::DiscardDlq,
                Resource::Global,
                params(),
                op.run(Ok(())),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status(), StatusCode::FORBIDDEN);
        assert_eq!(op.polls(), 0);
    }

    #[tokio::test]
    async fn mutation_refused_when_audit_insert_fails() {
        let store = Arc::new(Flaky::default());
        store.fail_begin.store(true, Ordering::SeqCst);
        let context = context(store.clone(), Role::Operator);
        let op = Op::new();
        let error = context
            .mutate(
                Action::StartBackfill,
                Resource::Global,
                params(),
                op.run(Ok(())),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error.to_string(), "audit log unavailable");
        assert_eq!(op.polls(), 0, "the mutation ran without an audit row");
        assert!(rows(&store).await.is_empty());
    }

    #[tokio::test]
    async fn finish_failure_keeps_response() {
        let store = Arc::new(Flaky::default());
        store.fail_finish.store(true, Ordering::SeqCst);
        let context = context(store.clone(), Role::Operator);
        let op = Op::new();
        let value = context
            .mutate(Action::RetryDlq, Resource::Global, params(), op.run(Ok(5)))
            .await
            .unwrap();
        assert_eq!(value, 5);
        let error = context
            .mutate::<()>(
                Action::RetryDlq,
                Resource::Global,
                params(),
                op.run(Err(ApiError::Internal)),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Internal), "{error}");
        let events = rows(&store).await;
        assert!(
            events.iter().all(|e| e.result == AuditResult::Started),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn dropped_request_still_finishes_audit() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let (running, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let op = {
            let (running, release) = (running.clone(), release.clone());
            async move {
                running.notify_one();
                release.notified().await;
                Ok::<_, ApiError>(())
            }
        };
        let request = tokio::spawn(async move {
            context
                .mutate(
                    Action::RetryDlq,
                    Resource::Pipeline("orders".into()),
                    params(),
                    op,
                )
                .await
        });
        // The op runs, so its started row is stored; then the client goes away.
        running.notified().await;
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        assert_eq!(rows(&store).await[0].result, AuditResult::Started);

        release.notify_one();
        let finished = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let event = rows(&store).await.remove(0);
                if event.result != AuditResult::Started {
                    return event;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the audit row is finished");
        assert_eq!(finished.result, AuditResult::Ok);
        assert_eq!(finished.status, Some(200));
    }

    #[tokio::test]
    async fn success_status_is_recorded() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let op = Op::new();
        context
            .mutate_with_status(
                Action::StartBackfill,
                Resource::Global,
                params(),
                StatusCode::CREATED,
                op.run(Ok(())),
            )
            .await
            .unwrap();
        let event = &rows(&store).await[0];
        assert_eq!(event.result, AuditResult::Ok);
        assert_eq!(event.status, Some(201));
    }

    #[tokio::test]
    async fn panicking_op_is_recorded_as_error() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let error = context
            .mutate::<()>(Action::RetryDlq, Resource::Global, params(), async {
                panic!("the op broke")
            })
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Internal), "{error}");
        let event = &rows(&store).await[0];
        assert_eq!(event.result, AuditResult::Error);
        assert_eq!(event.status, Some(500));
    }

    #[tokio::test]
    async fn mutations_over_the_limit_are_429_and_not_audited() {
        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let op = Op::new();
        for _ in 0..10 {
            context
                .mutate(Action::SkipDlq, Resource::Global, params(), op.run(Ok(())))
                .await
                .unwrap();
        }
        let error = context
            .mutate(Action::SkipDlq, Resource::Global, params(), op.run(Ok(())))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::TooManyRequests { .. }), "{error}");
        assert_eq!(op.polls(), 10);
        assert_eq!(rows(&store).await.len(), 10);
    }

    /// One captured `tracing` event: its target and its fields as text.
    type Captured = Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>;

    struct Capture(Captured);

    struct Fields(Vec<(String, String)>);

    impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.push((field.name().into(), format!("{value:?}")));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.push((field.name().into(), value.into()));
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut fields = Fields(Vec::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((event.metadata().target().into(), fields.0));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn audit_event_is_logged() {
        use tracing_subscriber::layer::SubscriberExt as _;
        let captured = Captured::default();
        let subscriber = tracing_subscriber::registry().with(Capture(captured.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);
        // With a single live dispatcher, tracing-core asks the registering thread's default
        // when a callsite is first hit, so a test on another thread could disable the callsite
        // for good. A second live dispatcher makes it ask every dispatcher instead.
        let _second = tracing::Dispatch::new(tracing_subscriber::registry());
        tracing::callsite::rebuild_interest_cache();

        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let op = Op::new();
        context
            .mutate(
                Action::PausePipeline,
                Resource::Pipeline("orders".into()),
                params(),
                op.run(Ok(())),
            )
            .await
            .unwrap();
        context
            .mutate(Action::Tail, Resource::Global, params(), op.run(Ok(())))
            .await
            .unwrap_err();

        let events: Vec<_> = captured
            .lock()
            .unwrap()
            .iter()
            .filter(|(target, _)| target == TARGET)
            .map(|(_, fields)| fields.clone())
            .collect();
        assert_eq!(events.len(), 2, "{events:?}");
        let field = |event: &Vec<(String, String)>, name: &str| {
            event
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.clone())
                .unwrap_or_else(|| panic!("{name} in {event:?}"))
        };
        let ok = &events[0];
        assert_eq!(field(ok, "actor"), "token:ci-bot");
        assert_eq!(field(ok, "action"), "pause_pipeline");
        assert_eq!(field(ok, "resource"), "pipeline:orders");
        assert_eq!(field(ok, "result"), "ok");
        assert_eq!(field(ok, "status"), "200");
        assert_eq!(field(ok, "request_id"), "req-1");
        assert_eq!(field(ok, "peer"), "[::ffff:10.1.2.3]:4000");
        let denied = &events[1];
        assert_eq!(field(denied, "action"), "tail");
        assert_eq!(field(denied, "result"), "denied");
        assert_eq!(field(denied, "status"), "403");
        // The params never reach the log.
        assert!(events.iter().flatten().all(|(name, _)| name != "params"));
    }

    /// One event's message and the `request_id` of each span it is in, innermost first.
    type SpannedEvent = (String, Vec<String>);

    /// Records every event with the `request_id`s of the spans it is in.
    #[derive(Clone, Default)]
    struct SpanCapture(Arc<Mutex<Vec<SpannedEvent>>>);

    struct RequestId(String);

    impl<S> tracing_subscriber::Layer<S> for SpanCapture
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            id: &tracing::span::Id,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut fields = Fields(Vec::new());
            attrs.record(&mut fields);
            if let Some((_, value)) = fields.0.into_iter().find(|(n, _)| n == "request_id") {
                ctx.span(id)
                    .unwrap()
                    .extensions_mut()
                    .insert(RequestId(value));
            }
        }

        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut fields = Fields(Vec::new());
            event.record(&mut fields);
            let message = fields
                .0
                .into_iter()
                .find(|(n, _)| n == "message")
                .map(|(_, v)| v)
                .unwrap_or_default();
            let ids = ctx
                .event_scope(event)
                .into_iter()
                .flatten()
                .filter_map(|span| span.extensions().get::<RequestId>().map(|r| r.0.clone()))
                .collect();
            self.0.lock().unwrap().push((message, ids));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn op_runs_in_the_request_span_with_its_request_id() {
        use tracing_subscriber::layer::SubscriberExt as _;
        let captured = SpanCapture::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
        let _second = tracing::Dispatch::new(tracing_subscriber::registry());
        tracing::callsite::rebuild_interest_cache();

        let store = Arc::new(Flaky::default());
        let context = context(store.clone(), Role::Operator);
        let op = async {
            tracing::info!("inside the op");
            // A problem built in the op carries the request's id.
            Ok::<_, ApiError>(Problem::new(StatusCode::CONFLICT, None).request_id)
        };
        let span = tracing::info_span!("http.request", request_id = "req-1");
        let built = crate::error::with_request_id_for_tests(
            "req-1",
            context
                .mutate(Action::RetryDlq, Resource::Global, params(), op)
                .instrument(span),
        )
        .await
        .unwrap();
        assert_eq!(built, "req-1");
        let events = captured.0.lock().unwrap().clone();
        let inside = events
            .iter()
            .find(|(message, _)| message == "inside the op")
            .unwrap_or_else(|| panic!("the op's log in {events:?}"));
        assert_eq!(inside.1, ["req-1"], "{events:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn pruner_runs_after_one_minute_then_hourly() {
        let store = Arc::new(Flaky::default());
        let retention = Duration::from_secs(90 * 24 * 60 * 60);
        let shutdown = CancellationToken::new();
        let pruner = spawn_pruner(store.clone(), retention, shutdown.clone());
        let prunes = || store.prunes.lock().unwrap().clone();

        tokio::time::sleep(Duration::from_secs(59)).await;
        assert!(prunes().is_empty());
        tokio::time::sleep(Duration::from_secs(2)).await;
        let first = prunes();
        assert_eq!(first.len(), 1);
        let expected = unix_micros(SystemTime::now()) - retention.as_micros() as i64;
        assert!(
            (expected - first[0]).abs() < 60_000_000,
            "{} is not about 90 days ago",
            first[0]
        );

        tokio::time::sleep(PRUNE_EVERY - Duration::from_secs(2)).await;
        assert_eq!(prunes().len(), 1);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(prunes().len(), 2);
        tokio::time::sleep(PRUNE_EVERY).await;
        assert_eq!(prunes().len(), 3);

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(1), pruner)
            .await
            .expect("the pruner stops")
            .unwrap();
    }
}
