//! What a principal may do (D9, D10): the actions, the role each needs, and the route table that
//! names the action of every route.
//!
//! Every handler authorizes once, through [`crate::context::ApiContext::authorize`].

use std::fmt;

use crate::auth::{Permission, Principal, Role};

/// Everything a route can do. Each needs a role, and some also `data:read` ([`required`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Action {
    ReadMeta,
    ReadStatus,
    ReadSchemas,
    ReadDlq,
    ReadDlqData,
    RetryDlq,
    SkipDlq,
    DiscardDlq,
    ReadBackfills,
    ReadBackfillData,
    StartBackfill,
    CancelBackfill,
    ReadReplays,
    ReadReplayData,
    StartReplay,
    CancelReplay,
    PausePipeline,
    ResumePipeline,
    Tail,
    DryRunPipeline,
    ExportSamples,
    ReadAudit,
}

impl Action {
    pub const ALL: &[Action] = &[
        Self::ReadMeta,
        Self::ReadStatus,
        Self::ReadSchemas,
        Self::ReadDlq,
        Self::ReadDlqData,
        Self::RetryDlq,
        Self::SkipDlq,
        Self::DiscardDlq,
        Self::ReadBackfills,
        Self::ReadBackfillData,
        Self::StartBackfill,
        Self::CancelBackfill,
        Self::ReadReplays,
        Self::ReadReplayData,
        Self::StartReplay,
        Self::CancelReplay,
        Self::PausePipeline,
        Self::ResumePipeline,
        Self::Tail,
        Self::DryRunPipeline,
        Self::ExportSamples,
        Self::ReadAudit,
    ];

    /// The name, for messages, logs and the audit log: snake_case, but `replay.start` and
    /// `replay.cancel`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadMeta => "read_meta",
            Self::ReadStatus => "read_status",
            Self::ReadSchemas => "read_schemas",
            Self::ReadDlq => "read_dlq",
            Self::ReadDlqData => "read_dlq_data",
            Self::RetryDlq => "retry_dlq",
            Self::SkipDlq => "skip_dlq",
            Self::DiscardDlq => "discard_dlq",
            Self::ReadBackfills => "read_backfills",
            Self::ReadBackfillData => "read_backfill_data",
            Self::StartBackfill => "start_backfill",
            Self::CancelBackfill => "cancel_backfill",
            Self::ReadReplays => "read_replays",
            Self::ReadReplayData => "read_replay_data",
            Self::StartReplay => "replay.start",
            Self::CancelReplay => "replay.cancel",
            Self::PausePipeline => "pause_pipeline",
            Self::ResumePipeline => "resume_pipeline",
            Self::Tail => "tail",
            Self::DryRunPipeline => "dry_run_pipeline",
            Self::ExportSamples => "export_samples",
            Self::ReadAudit => "read_audit",
        }
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What an action applies to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Resource {
    Global,
    Source(String),
    Pipeline(String),
    Backfill(String),
    Replay(String),
}

/// `global`, `source:<id>`, `pipeline:<id>`, `backfill:<id>` or `replay:<id>`, as the audit log
/// records it.
impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Global => f.write_str("global"),
            Self::Source(id) => write!(f, "source:{id}"),
            Self::Pipeline(id) => write!(f, "pipeline:{id}"),
            Self::Backfill(id) => write!(f, "backfill:{id}"),
            Self::Replay(id) => write!(f, "replay:{id}"),
        }
    }
}

/// The lowest role `action` needs, and whether it also needs `data:read` (the action table, D9).
pub fn required(action: Action) -> (Role, bool) {
    use Action::*;
    match action {
        ReadMeta | ReadStatus | ReadSchemas | ReadDlq | ReadBackfills | ReadReplays => {
            (Role::Viewer, false)
        }
        ReadDlqData | ReadBackfillData | ReadReplayData | Tail | ExportSamples => {
            (Role::Viewer, true)
        }
        RetryDlq | SkipDlq | DiscardDlq | StartBackfill | CancelBackfill | StartReplay
        | CancelReplay | PausePipeline | ResumePipeline => (Role::Operator, false),
        DryRunPipeline => (Role::Operator, true),
        ReadAudit => (Role::Admin, false),
    }
}

/// The action that returns the same data with `data:read` on top, when there is one. A route
/// whose action has a data variant answers without the data when the caller lacks `data:read`.
pub fn data_variant(action: Action) -> Option<Action> {
    match action {
        Action::ReadDlq => Some(Action::ReadDlqData),
        Action::ReadBackfills => Some(Action::ReadBackfillData),
        Action::ReadReplays => Some(Action::ReadReplayData),
        _ => None,
    }
}

/// A refusal: the action, and the grant that is missing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{action} is not allowed: {reason}")]
pub struct Denied {
    pub action: Action,
    pub reason: String,
}

/// The one place that decides whether a principal may do something.
pub trait Authorizer: Send + Sync {
    /// `resource` is what the action applies to. [`RoleAuthorizer`] ignores it; it is there for a
    /// later authorizer that scopes principals to some sources or pipelines, which then needs no
    /// handler changes.
    fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: &Resource,
    ) -> Result<(), Denied>;
}

/// Decides by role and `data:read` alone, per [`required`].
#[derive(Debug, Clone, Copy, Default)]
pub struct RoleAuthorizer;

impl Authorizer for RoleAuthorizer {
    fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        _resource: &Resource,
    ) -> Result<(), Denied> {
        let (needs, data) = required(action);
        let deny = |reason: String| Err(Denied { action, reason });
        match principal.role {
            None => return deny("no role is granted".into()),
            Some(role) if role < needs => {
                return deny(format!(
                    "it needs the {needs} role, and the caller is {role}"
                ));
            }
            Some(_) => {}
        }
        if data && !principal.has(Permission::DataRead) {
            return deny(format!("it needs the {} permission", Permission::DataRead));
        }
        Ok(())
    }
}

/// The action of every route: `(method, OpenAPI path template, action)`. A route is added here
/// with its handler; `every_route_has_an_action` fails on a route that is missing.
pub const ROUTES: &[(&str, &str, Action)] = &[
    ("GET", "/api/v1/me", Action::ReadMeta),
    ("GET", "/api/v1/openapi.json", Action::ReadMeta),
    ("GET", "/api/v1/audit", Action::ReadAudit),
    ("GET", "/api/v1/instances", Action::ReadStatus),
    ("GET", "/api/v1/cluster", Action::ReadStatus),
    ("GET", "/api/v1/sources", Action::ReadStatus),
    ("GET", "/api/v1/sources/{source}", Action::ReadStatus),
    ("GET", "/api/v1/pipelines", Action::ReadStatus),
    ("GET", "/api/v1/pipelines/{pipeline}", Action::ReadStatus),
    ("GET", "/api/v1/log", Action::ReadStatus),
    (
        "GET",
        "/api/v1/pipelines/{pipeline}/discards",
        Action::ReadDlq,
    ),
    ("GET", "/api/v1/pipelines/{pipeline}/dlq", Action::ReadDlq),
    (
        "GET",
        "/api/v1/pipelines/{pipeline}/dlq/{id}",
        Action::ReadDlq,
    ),
    (
        "GET",
        "/api/v1/pipelines/{pipeline}/dlq/tombstones",
        Action::ReadDlq,
    ),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/dlq/retry",
        Action::RetryDlq,
    ),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/dlq/skip",
        Action::SkipDlq,
    ),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/dlq/discard",
        Action::DiscardDlq,
    ),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/pause",
        Action::PausePipeline,
    ),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/resume",
        Action::ResumePipeline,
    ),
    ("GET", "/api/v1/backfills", Action::ReadBackfills),
    ("GET", "/api/v1/backfills/{id}", Action::ReadBackfills),
    ("POST", "/api/v1/backfills", Action::StartBackfill),
    (
        "POST",
        "/api/v1/backfills/{id}/cancel",
        Action::CancelBackfill,
    ),
    ("GET", "/api/v1/replays", Action::ReadReplays),
    ("GET", "/api/v1/replays/{id}", Action::ReadReplays),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/replays",
        Action::StartReplay,
    ),
    ("POST", "/api/v1/replays/{id}/cancel", Action::CancelReplay),
    (
        "GET",
        "/api/v1/sources/{source}/schemas",
        Action::ReadSchemas,
    ),
    ("GET", "/api/v1/pipelines/{pipeline}/tail", Action::Tail),
    (
        "POST",
        "/api/v1/pipelines/{pipeline}/dry-run",
        Action::DryRunPipeline,
    ),
    (
        "GET",
        "/api/v1/pipelines/{pipeline}/samples",
        Action::ExportSamples,
    ),
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::auth::{Permission, Principal, PrincipalKind, Role};

    /// The action table (D9), written out independently of `required`.
    const TABLE: &[(Action, Role, bool)] = &[
        (Action::ReadMeta, Role::Viewer, false),
        (Action::ReadStatus, Role::Viewer, false),
        (Action::ReadSchemas, Role::Viewer, false),
        (Action::ReadDlq, Role::Viewer, false),
        (Action::ReadDlqData, Role::Viewer, true),
        (Action::RetryDlq, Role::Operator, false),
        (Action::SkipDlq, Role::Operator, false),
        (Action::DiscardDlq, Role::Operator, false),
        (Action::ReadBackfills, Role::Viewer, false),
        (Action::ReadBackfillData, Role::Viewer, true),
        (Action::StartBackfill, Role::Operator, false),
        (Action::CancelBackfill, Role::Operator, false),
        (Action::ReadReplays, Role::Viewer, false),
        (Action::ReadReplayData, Role::Viewer, true),
        (Action::StartReplay, Role::Operator, false),
        (Action::CancelReplay, Role::Operator, false),
        (Action::PausePipeline, Role::Operator, false),
        (Action::ResumePipeline, Role::Operator, false),
        (Action::Tail, Role::Viewer, true),
        (Action::DryRunPipeline, Role::Operator, true),
        (Action::ExportSamples, Role::Viewer, true),
        (Action::ReadAudit, Role::Admin, false),
    ];

    fn principal(role: Option<Role>, data_read: bool) -> Principal {
        Principal {
            subject: "someone".into(),
            kind: PrincipalKind::Token,
            role,
            permissions: match data_read {
                true => BTreeSet::from([Permission::DataRead]),
                false => BTreeSet::new(),
            },
            groups: Vec::new(),
            session: None,
        }
    }

    fn allowed(role: Option<Role>, data_read: bool, action: Action) -> bool {
        RoleAuthorizer
            .authorize(&principal(role, data_read), action, &Resource::Global)
            .is_ok()
    }

    #[test]
    fn role_matrix() {
        assert_eq!(TABLE.len(), Action::ALL.len());
        for action in Action::ALL {
            let &(_, needs, data) = TABLE
                .iter()
                .find(|(a, _, _)| a == action)
                .unwrap_or_else(|| panic!("{action} is not in the table"));
            assert_eq!(required(*action), (needs, data), "{action}");
            for role in [
                None,
                Some(Role::Viewer),
                Some(Role::Operator),
                Some(Role::Admin),
            ] {
                for data_read in [false, true] {
                    let expected = role.is_some_and(|r| r >= needs) && (!data || data_read);
                    assert_eq!(
                        allowed(role, data_read, *action),
                        expected,
                        "{action} for {role:?} with data:read {data_read}"
                    );
                }
            }
        }
        assert!(!allowed(Some(Role::Admin), false, Action::Tail));
        assert!(!allowed(Some(Role::Admin), false, Action::ReadDlqData));
        assert!(allowed(Some(Role::Viewer), true, Action::Tail));
        assert!(!allowed(None, true, Action::ReadMeta));
        assert!(allowed(Some(Role::Admin), false, Action::ReadAudit));
        assert!(!allowed(Some(Role::Operator), true, Action::ReadAudit));
    }

    #[test]
    fn resource_display() {
        assert_eq!(Resource::Global.to_string(), "global");
        assert_eq!(Resource::Source("main".into()).to_string(), "source:main");
        assert_eq!(
            Resource::Pipeline("orders".into()).to_string(),
            "pipeline:orders"
        );
        assert_eq!(
            Resource::Backfill("bf-42".into()).to_string(),
            "backfill:bf-42"
        );
        assert_eq!(
            Resource::Replay("rp-1-a".into()).to_string(),
            "replay:rp-1-a"
        );
    }

    #[test]
    fn denied_names_action_and_missing_grant() {
        let denied = RoleAuthorizer
            .authorize(
                &principal(Some(Role::Viewer), true),
                Action::PausePipeline,
                &Resource::Pipeline("orders".into()),
            )
            .unwrap_err();
        assert_eq!(denied.action, Action::PausePipeline);
        let message = denied.to_string();
        assert!(message.contains("pause_pipeline"), "{message}");
        assert!(message.contains("operator"), "{message}");

        let message = RoleAuthorizer
            .authorize(
                &principal(Some(Role::Admin), false),
                Action::Tail,
                &Resource::Global,
            )
            .unwrap_err()
            .to_string();
        assert!(message.contains("tail"), "{message}");
        assert!(message.contains("data:read"), "{message}");

        let message = RoleAuthorizer
            .authorize(&principal(None, true), Action::ReadMeta, &Resource::Global)
            .unwrap_err()
            .to_string();
        assert!(message.contains("read_meta"), "{message}");
        assert!(message.contains("no role"), "{message}");
    }
}
