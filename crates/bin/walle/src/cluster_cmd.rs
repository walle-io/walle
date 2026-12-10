//! `walle cluster status`: the mode of each instance, the members of each scope, every lease
//! (holder hostname, epoch, age, expiry) and warnings (items without a holder for more than two
//! `lease_ttl`s, members of one scope running different configs, instances in both modes).
//!
//! Read-only: like `walle log`, it connects to the system DB only, and `main` refuses a system DB
//! that is not current before [`connect_and_run_cluster`] runs. [`status`] is pure, so the
//! warnings are testable without a database; `walle check --connect` uses the same rules.

use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::time::Duration;

use serde::Serialize;
use walle_core::cluster::{ClusterMode, ClusterView, LeaseError, LeaseName, MemberId};
use walle_core::instances::{InstanceError, InstanceListing, InstanceRegistry, is_stale};
use walle_log_sql::{PgInstances, cluster_view};

use crate::config::{Config, SystemBackend};

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct ClusterArgs {
    #[command(subcommand)]
    pub action: ClusterAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum ClusterAction {
    /// The mode of each instance, the members of each scope, every lease and what needs
    /// attention (read-only).
    Status {
        /// Print the status as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum ClusterCmdError {
    /// Leases and membership live in Postgres only (S4).
    #[error("walle cluster needs a Postgres system DB; this one is SQLite ({})", .0.display())]
    Sqlite(std::path::PathBuf),
    #[error("system DB: {0}")]
    Connect(#[from] sqlx::Error),
    #[error("instance registry: {0}")]
    Instances(#[from] InstanceError),
    #[error("{0}")]
    Leases(#[from] LeaseError),
    #[error("cannot write the status: {0}")]
    Write(#[from] std::io::Error),
}

/// What `walle cluster status --json` prints.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ClusterStatus {
    /// Every registered instance, live or stale, by id (so by start time).
    pub instances: Vec<InstanceStatus>,
    /// Every scope with its members, by scope.
    pub members: Vec<ScopeStatus>,
    /// Every lease row, by name.
    pub leases: Vec<LeaseStatus>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct InstanceStatus {
    pub id: String,
    pub hostname: String,
    pub mode: ClusterMode,
    pub roles: Vec<String>,
    /// Seconds since its last heartbeat.
    pub last_seen_secs: f64,
    /// Not seen for over 30 s (a crashed process whose row is not pruned yet).
    pub stale: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ScopeStatus {
    /// `readers` or `workers:<pipeline>`.
    pub scope: String,
    pub members: Vec<MemberStatus>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MemberStatus {
    /// The member's instance id.
    pub member: String,
    /// From the instance registry; `None` when it has no row there.
    pub hostname: Option<String>,
    /// The items it can take (its sources, or the pipeline's partitions).
    pub items: Vec<String>,
    /// The digest of the config it runs this scope with.
    pub digest: String,
    /// Seconds until its membership expires; negative once expired.
    pub expires_in_secs: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LeaseStatus {
    /// `reader:<source>` or `partition:<pipeline>:<n>`.
    pub name: String,
    /// The holder's instance id; `None` once released.
    pub holder: Option<String>,
    pub holder_hostname: Option<String>,
    pub epoch: u64,
    /// Seconds since it was acquired.
    pub age_secs: f64,
    /// Seconds until it expires; negative once expired (then nobody holds it, whatever
    /// `holder` says, until someone acquires it).
    pub expires_in_secs: f64,
}

/// Connects to `config`'s system DB, reads the instance registry and the cluster tables, and
/// prints [`status`] to `out`.
pub async fn connect_and_run_cluster(
    config: &Config,
    action: ClusterAction,
    out: &mut dyn Write,
) -> Result<(), ClusterCmdError> {
    refuse_sqlite(config)?;
    let ClusterAction::Status { json } = action;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&config.system_db)
        .await?;
    let listing = PgInstances::from_pool(pool.clone()).await?.list().await?;
    let view = cluster_view(&pool).await?;
    pool.close().await;
    let status = status(&listing, &view, config.cluster_settings().lease_ttl);
    if json {
        let text = serde_json::to_string_pretty(&status).map_err(std::io::Error::other)?;
        writeln!(out, "{text}")?;
    } else {
        write!(out, "{}", render(&status))?;
    }
    Ok(())
}

/// Refuse a SQLite system DB: it has no cluster (`main` checks this before the migration gate,
/// so the operator sees this rather than a migration error).
pub fn refuse_sqlite(config: &Config) -> Result<(), ClusterCmdError> {
    match config.system_backend() {
        SystemBackend::Sqlite(url) => Err(ClusterCmdError::Sqlite(url.path)),
        SystemBackend::Postgres => Ok(()),
    }
}

/// The status of the cluster from the instance registry's `listing` and the cluster tables'
/// `view`, judged with `lease_ttl` (the operator's config).
pub fn status(listing: &InstanceListing, view: &ClusterView, lease_ttl: Duration) -> ClusterStatus {
    let hostnames: BTreeMap<String, String> = listing
        .instances
        .iter()
        .map(|i| (i.id.to_string(), i.hostname.clone()))
        .collect();
    let hostname = |member: &MemberId| hostnames.get(&member.to_string()).cloned();
    let instances = listing
        .instances
        .iter()
        .map(|i| InstanceStatus {
            id: i.id.to_string(),
            hostname: i.hostname.clone(),
            mode: i.cluster_mode(),
            roles: i.roles.clone(),
            last_seen_secs: secs(listing.now - i.last_seen),
            stale: is_stale(listing.now, i.last_seen),
        })
        .collect();
    let mut scopes: BTreeMap<&str, Vec<MemberStatus>> = BTreeMap::new();
    for row in &view.members {
        scopes.entry(&row.scope).or_default().push(MemberStatus {
            member: row.member.to_string(),
            hostname: hostname(&row.member),
            items: row.items.clone(),
            digest: row.digest.clone(),
            expires_in_secs: secs(row.expires_at - view.now),
        });
    }
    let members = scopes
        .into_iter()
        .map(|(scope, members)| ScopeStatus {
            scope: scope.to_owned(),
            members,
        })
        .collect();
    let leases = view
        .leases
        .iter()
        .map(|row| LeaseStatus {
            name: row.name.clone(),
            holder: row.holder.map(|h| h.to_string()),
            holder_hostname: row.holder.as_ref().and_then(hostname),
            epoch: row.epoch,
            age_secs: secs(view.now - row.acquired_at),
            expires_in_secs: secs(row.expires_at - view.now),
        })
        .collect();
    let mut warnings: Vec<String> = unheld(view, lease_ttl)
        .into_iter()
        .map(|(name, since)| {
            format!(
                "{name} has had no holder for {}",
                humantime::format_duration(whole_secs(since))
            )
        })
        .collect();
    warnings.extend(drift(view, &hostnames));
    let modes: HashSet<ClusterMode> = listing
        .instances
        .iter()
        .filter(|i| i.does_work() && !is_stale(listing.now, i.last_seen))
        .map(|i| i.cluster_mode())
        .collect();
    if modes.len() > 1 {
        warnings.push(
            "live instances run in both cluster modes (single and distributed); see Upgrades -> \
             single to distributed"
                .to_owned(),
        );
    }
    ClusterStatus {
        instances,
        members,
        leases,
        warnings,
    }
}

/// The leases of items some live member can take (every item of its membership) that nobody
/// has held for more than two `lease_ttl`s, with how long: released or expired rows since their
/// expiry, items without a row since the earliest live member listing them joined.
pub(crate) fn unheld(view: &ClusterView, lease_ttl: Duration) -> Vec<(String, Duration)> {
    let rows: BTreeMap<&str, _> = view.leases.iter().map(|l| (l.name.as_str(), l)).collect();
    // Lease key -> when the earliest live member listing it joined.
    let mut listed: BTreeMap<String, i64> = BTreeMap::new();
    for member in view.members.iter().filter(|m| m.expires_at >= view.now) {
        for item in &member.items {
            if let Some(name) = item_lease(&member.scope, item) {
                let since = listed.entry(name.as_key()).or_insert(member.joined_at);
                *since = (*since).min(member.joined_at);
            }
        }
    }
    let limit = i64::try_from(lease_ttl.as_micros() * 2).unwrap_or(i64::MAX);
    listed
        .into_iter()
        .filter_map(|(key, joined)| {
            let since = match rows.get(key.as_str()) {
                Some(row) if row.holder.is_some() && row.expires_at >= view.now => return None,
                Some(row) => row.expires_at.max(joined),
                None => joined,
            };
            let unheld = view.now - since;
            (unheld > limit).then(|| (key, micros(unheld)))
        })
        .collect()
}

/// One warning per scope whose live members publish different config digests.
fn drift(view: &ClusterView, hostnames: &BTreeMap<String, String>) -> Vec<String> {
    let mut digests: BTreeMap<&str, BTreeMap<&str, Vec<String>>> = BTreeMap::new();
    for member in view.members.iter().filter(|m| m.expires_at >= view.now) {
        let id = member.member.to_string();
        let name = hostnames
            .get(&id)
            .map_or_else(|| id.clone(), |h| format!("{id} ({h})"));
        digests
            .entry(&member.scope)
            .or_default()
            .entry(&member.digest)
            .or_default()
            .push(name);
    }
    digests
        .into_iter()
        .filter(|(_, by_digest)| by_digest.len() > 1)
        .map(|(scope, by_digest)| {
            let groups: Vec<String> = by_digest
                .into_iter()
                .map(|(digest, members)| {
                    format!(
                        "{} on {}",
                        &digest[..digest.len().min(12)],
                        members.join(", ")
                    )
                })
                .collect();
            format!(
                "scope {scope}: members run different configs (config drift): {}",
                groups.join("; ")
            )
        })
        .collect()
}

/// The lease of `item` in `scope`: `reader:<item>` in `readers`, `partition:<pipeline>:<item>`
/// in `workers:<pipeline>`.
pub(crate) fn item_lease(scope: &str, item: &str) -> Option<LeaseName> {
    if scope == "readers" {
        return Some(LeaseName::Reader {
            source: item.to_owned(),
        });
    }
    let pipeline = scope.strip_prefix("workers:")?;
    Some(LeaseName::Partition {
        pipeline: pipeline.to_owned(),
        partition: item.parse().ok()?,
    })
}

fn secs(micros: i64) -> f64 {
    // Rounded to milliseconds: enough for a status, and stable in JSON.
    (micros as f64 / 1_000.0).round() / 1_000.0
}

fn micros(micros: i64) -> Duration {
    Duration::from_micros(u64::try_from(micros).unwrap_or(0))
}

fn whole_secs(d: Duration) -> Duration {
    Duration::from_secs(d.as_secs())
}

fn signed(secs: f64) -> String {
    let d = humantime::format_duration(Duration::from_secs(secs.abs().round() as u64));
    if secs < 0.0 {
        format!("{d} ago")
    } else {
        format!("in {d}")
    }
}

/// The text form of `status`.
fn render(status: &ClusterStatus) -> String {
    let mut text = String::from("instances:\n");
    if status.instances.is_empty() {
        text.push_str("  (none)\n");
    }
    for i in &status.instances {
        text.push_str(&format!(
            "  {} {} mode {} roles {} last seen {}s ago{}\n",
            i.id,
            i.hostname,
            i.mode,
            i.roles.join(","),
            i.last_seen_secs.round(),
            if i.stale { " (stale)" } else { "" }
        ));
    }
    text.push_str("members:\n");
    if status.members.is_empty() {
        text.push_str("  (none)\n");
    }
    for scope in &status.members {
        text.push_str(&format!("  {}:\n", scope.scope));
        for m in &scope.members {
            text.push_str(&format!(
                "    {} {} items {} digest {} expires {}\n",
                m.member,
                m.hostname.as_deref().unwrap_or("?"),
                m.items.join(","),
                &m.digest[..m.digest.len().min(12)],
                signed(m.expires_in_secs)
            ));
        }
    }
    text.push_str("leases:\n");
    if status.leases.is_empty() {
        text.push_str("  (none)\n");
    }
    for l in &status.leases {
        let holder = match (&l.holder, l.expires_in_secs >= 0.0) {
            (Some(h), true) => format!(
                "held by {} ({})",
                l.holder_hostname.as_deref().unwrap_or("?"),
                h
            ),
            (Some(_), false) => "expired".to_owned(),
            (None, _) => "released".to_owned(),
        };
        text.push_str(&format!(
            "  {} {holder} epoch {} age {}s expires {}\n",
            l.name,
            l.epoch,
            l.age_secs.round(),
            signed(l.expires_in_secs)
        ));
    }
    text.push_str("warnings:\n");
    if status.warnings.is_empty() {
        text.push_str("  (none)\n");
    }
    for w in &status.warnings {
        text.push_str(&format!("  {w}\n"));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;
    use walle_core::cluster::{ChangeSignal, LeaseRow, MemberRow};
    use walle_core::health::Readiness;
    use walle_core::instances::{ClusterReport, Instance, InstanceReport, Totals};

    const S: i64 = 1_000_000;
    const NOW: i64 = 1_000_000 * S;

    #[tokio::test]
    async fn cluster_refuses_sqlite() {
        let config =
            Config::parse_with_env("system_db: sqlite:///var/lib/walle/walle.db\n", |_| None)
                .unwrap();
        let expected = "walle cluster needs a Postgres system DB; this one is SQLite \
                        (/var/lib/walle/walle.db)";
        assert_eq!(refuse_sqlite(&config).unwrap_err().to_string(), expected);
        let mut out = Vec::new();
        let error =
            connect_and_run_cluster(&config, ClusterAction::Status { json: false }, &mut out)
                .await
                .unwrap_err();
        assert_eq!(error.to_string(), expected);
        assert!(out.is_empty());
        let postgres = Config::parse_with_env("system_db: postgres://u@h/db\n", |_| None).unwrap();
        refuse_sqlite(&postgres).unwrap();
    }
    const TTL: Duration = Duration::from_secs(10);

    fn id(n: u128) -> MemberId {
        MemberId(Uuid::from_u128(n))
    }

    fn instance(n: u128, host: &str, mode: Option<ClusterMode>, last_seen: i64) -> Instance {
        Instance {
            id: Uuid::from_u128(n),
            hostname: host.into(),
            version: "0".into(),
            roles: vec!["reader".into(), "worker".into()],
            started_at: 0,
            last_seen,
            config_digest: String::new(),
            report: InstanceReport {
                readiness: Readiness::new().report(),
                totals: Totals::default(),
                slots: Vec::new(),
                paused: BTreeMap::new(),
                pipelines: Vec::new(),
                blocked: None,
                log: None,
                cluster: mode.map(|mode| ClusterReport {
                    mode,
                    ..ClusterReport::default()
                }),
            },
        }
    }

    fn member(scope: &str, n: u128, items: &[&str], digest: &str, joined_at: i64) -> MemberRow {
        MemberRow {
            scope: scope.into(),
            member: id(n),
            joined_at,
            expires_at: NOW + 10 * S,
            items: items.iter().map(|i| (*i).into()).collect(),
            digest: digest.into(),
        }
    }

    fn lease(name: &str, holder: Option<u128>, acquired_at: i64, expires_at: i64) -> LeaseRow {
        LeaseRow {
            name: name.into(),
            holder: holder.map(id),
            epoch: 7,
            acquired_at,
            expires_at,
        }
    }

    fn view(members: Vec<MemberRow>, leases: Vec<LeaseRow>) -> ClusterView {
        ClusterView {
            token: ChangeSignal::new().token(),
            members,
            leases,
            now: NOW,
        }
    }

    #[test]
    fn items_name_their_leases() {
        assert_eq!(
            item_lease("workers:orders", "2").map(|n| n.as_key()),
            Some("partition:orders:2".into())
        );
        assert_eq!(item_lease("workers:orders", "x"), None);
        assert_eq!(item_lease("other", "x"), None);
    }

    #[test]
    fn healthy_cluster_has_no_warnings_and_names_holders() {
        let listing = InstanceListing {
            now: NOW,
            instances: vec![instance(1, "h1", Some(ClusterMode::Distributed), NOW - S)],
        };
        let view = view(
            vec![
                member("readers", 1, &["main"], "r", NOW - 60 * S),
                member("workers:orders", 1, &["0", "1"], "w", NOW - 60 * S),
            ],
            vec![
                lease("partition:orders:0", Some(1), NOW - 30 * S, NOW + 9 * S),
                lease("partition:orders:1", Some(1), NOW - 30 * S, NOW + 9 * S),
                lease("reader:main", Some(1), NOW - 30 * S, NOW + 9 * S),
            ],
        );
        let status = status(&listing, &view, TTL);
        assert_eq!(status.warnings, Vec::<String>::new());
        assert_eq!(status.instances[0].mode, ClusterMode::Distributed);
        assert!(!status.instances[0].stale);
        assert_eq!(status.members.len(), 2);
        assert_eq!(status.members[0].members[0].hostname.as_deref(), Some("h1"));
        let reader = &status.leases[2];
        assert_eq!(reader.holder_hostname.as_deref(), Some("h1"));
        assert_eq!((reader.age_secs, reader.expires_in_secs), (30.0, 9.0));
    }

    #[test]
    fn items_unheld_for_two_ttls_are_warned_about() {
        let view = view(
            vec![member(
                "workers:orders",
                1,
                &["0", "1", "2", "3"],
                "w",
                NOW - 60 * S,
            )],
            vec![
                // Released 25 s ago: over 2 x 10 s.
                lease("partition:orders:0", None, NOW - 90 * S, NOW - 25 * S),
                // Expired 15 s ago: under.
                lease("partition:orders:1", Some(1), NOW - 90 * S, NOW - 15 * S),
                // Held.
                lease("partition:orders:2", Some(1), NOW - 90 * S, NOW + 5 * S),
                // No row, listed for 60 s: over.
                // A row nobody lists any more: ignored.
                lease("partition:gone:0", None, NOW - 900 * S, NOW - 800 * S),
            ],
        );
        let unheld = unheld(&view, TTL);
        assert_eq!(
            unheld,
            vec![
                ("partition:orders:0".to_owned(), Duration::from_secs(25)),
                ("partition:orders:3".to_owned(), Duration::from_secs(60)),
            ]
        );
        let listing = InstanceListing {
            now: NOW,
            instances: Vec::new(),
        };
        let warnings = status(&listing, &view, TTL).warnings;
        assert_eq!(
            warnings,
            [
                "partition:orders:0 has had no holder for 25s",
                "partition:orders:3 has had no holder for 1m"
            ]
        );
    }

    #[test]
    fn a_member_that_just_joined_is_not_warned_about() {
        let view = view(
            vec![member("readers", 1, &["main"], "r", NOW - 5 * S)],
            Vec::new(),
        );
        assert_eq!(unheld(&view, TTL), vec![]);
    }

    #[test]
    fn config_drift_and_mixed_modes_are_warned_about() {
        let listing = InstanceListing {
            now: NOW,
            instances: vec![
                instance(1, "h1", Some(ClusterMode::Distributed), NOW - S),
                instance(2, "h2", None, NOW - S),
                // Stale: ignored.
                instance(3, "h3", Some(ClusterMode::Single), NOW - 60 * S),
            ],
        };
        let view = view(
            vec![
                member("workers:orders", 1, &[], "aaaaaaaaaaaaaaaa", NOW),
                member("workers:orders", 2, &[], "bbbbbbbbbbbbbbbb", NOW),
                member("readers", 1, &[], "same", NOW),
                member("readers", 2, &[], "same", NOW),
            ],
            Vec::new(),
        );
        let status = status(&listing, &view, TTL);
        assert_eq!(status.warnings.len(), 2, "{:?}", status.warnings);
        let drift = &status.warnings[0];
        assert!(drift.starts_with("scope workers:orders: members run different configs"));
        assert!(drift.contains("aaaaaaaaaaaa on 00000000-0000-0000-0000-000000000001 (h1)"));
        assert!(drift.contains("bbbbbbbbbbbb on 00000000-0000-0000-0000-000000000002 (h2)"));
        assert!(status.warnings[1].contains("both cluster modes"));
        assert!(status.instances[2].stale);
        assert_eq!(status.instances[1].mode, ClusterMode::Single);
    }

    #[test]
    fn text_names_holders_and_released_leases() {
        let listing = InstanceListing {
            now: NOW,
            instances: vec![instance(1, "h1", Some(ClusterMode::Distributed), NOW - S)],
        };
        let view = view(
            Vec::new(),
            vec![
                lease("reader:main", Some(1), NOW - 30 * S, NOW + 9 * S),
                lease("reader:old", None, NOW - 30 * S, NOW - 9 * S),
            ],
        );
        let text = render(&status(&listing, &view, TTL));
        assert!(
            text.contains(
                "reader:main held by h1 (00000000-0000-0000-0000-000000000001) epoch 7 age 30s expires in 9s"
            ),
            "{text}"
        );
        assert!(
            text.contains("reader:old released epoch 7 age 30s expires 9s ago"),
            "{text}"
        );
        assert!(text.contains("members:\n  (none)\n"), "{text}");
    }
}
