//! `LeaseStore` on Postgres, in schema `walle` of walle's system DB (tables `walle.leases` and
//! `walle.members`, migration `0016_cluster.sql`).
//!
//! Every time is the database's `clock_timestamp()`, travelling as unix microseconds, and every
//! epoch is `greatest(stored + 1, db clock in unix milliseconds, floor + 1)` (D3). Each operation
//! is one statement, so one round trip.
//!
//! **Changes.** A membership insert, a release and a leave send `NOTIFY walle_cluster` in their
//! own statement, so a waiter never hears of a change before it can read it. A renewal of an
//! existing membership does not notify. [`PgLeases::wait_change`] listens on a connection of its
//! own (outside the pool, `application_name` [`LISTENER_APPLICATION`]), read by a background task
//! that bumps a version every waiter compares with its own [`ChangeToken`]. The listener's
//! `recv` may reconnect internally without an error, and notifications sent in that gap are
//! missed (after an error the version is bumped, as a precaution), so callers must also poll
//! with timeouts.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgListener, PgPool, PgPoolOptions, PgRow};
use sqlx::{Connection, Row};
use tokio::task::JoinHandle;
use uuid::Uuid;
use walle_core::cluster::{
    ChangeSignal, ChangeToken, ClusterView, FencingFloor, Grant, LeaseError, LeaseName, LeaseRow,
    LeaseStore, MemberId, MemberRow, Membership, Renewal, check_scopes,
};

use crate::postgres::migrate;

/// `LISTEN`/`NOTIFY` channel; the payload is the lease name or member scope (informational).
pub const CLUSTER_CHANNEL: &str = "walle_cluster";
/// `application_name` of the listener connection.
pub const LISTENER_APPLICATION: &str = "walle-cluster-listener";

/// Postgres-backed `LeaseStore`.
pub struct PgLeases {
    pool: PgPool,
    changes: Arc<ChangeSignal>,
    listener: JoinHandle<()>,
}

impl Drop for PgLeases {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl PgLeases {
    /// Use an existing pool, apply walle's migrations if they are not applied yet, and start
    /// listening for changes. The pool's connections are left unchanged; the listener has one
    /// connection of its own.
    pub async fn from_pool(pool: PgPool) -> Result<PgLeases, LeaseError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;

        let options: PgConnectOptions = (*pool.connect_options())
            .clone()
            .application_name(LISTENER_APPLICATION);
        // One connection, never retired: the listener reconnects through this pool.
        let listener_pool = PgPoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .connect_lazy_with(options);
        let mut listener = PgListener::connect_with(&listener_pool)
            .await
            .map_err(backend)?;
        listener.listen(CLUSTER_CHANNEL).await.map_err(backend)?;
        // One task owns the listener and fans every notification out through the signal.
        let changes = Arc::new(ChangeSignal::new());
        let signal = changes.clone();
        let listener = tokio::spawn(async move {
            loop {
                if let Err(error) = listener.recv().await {
                    tracing::warn!(%error, "cluster listener failed; retrying");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                // After a failure too: notifications may have been lost meanwhile.
                signal.notify();
            }
        });
        Ok(PgLeases {
            pool,
            changes,
            listener,
        })
    }
}

impl PgLeases {
    /// Deletes the leases of replays that have ended and that nobody holds: every renewal reads
    /// every lease row, and there is a new one for each replay. Nothing is lost with a row: an
    /// ended replay never runs again, and its epochs are in its record. A row somebody has locked
    /// is left for the next call.
    async fn forget_ended_replays(&self) -> Result<(), LeaseError> {
        sqlx::query(
            "DELETE FROM walle.leases WHERE name IN ( \
                 SELECT l.name FROM walle.leases AS l \
                 JOIN walle.replays AS r ON l.name = 'replay:' || r.id \
                 WHERE r.state NOT IN ('pending', 'running') \
                   AND (l.holder IS NULL OR l.expires_at < clock_timestamp()) \
                 FOR UPDATE OF l SKIP LOCKED)",
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }
}

/// Every member and lease row of the system DB behind `pool`, read once and only read: the
/// [`LeaseStore::list`] of a process that is not a member (`walle cluster status`, `walle check
/// --connect`). Starts no listener, and its token is never newer than any change.
pub async fn cluster_view(pool: &PgPool) -> Result<ClusterView, LeaseError> {
    read_view(pool, ChangeSignal::new().token()).await
}

async fn read_view(pool: &PgPool, token: ChangeToken) -> Result<ClusterView, LeaseError> {
    // The rows first, then the clock, so the clock is never older than a row read (as in
    // `PgInstances::list`).
    let mut tx = pool.begin().await.map_err(backend)?;
    let members = sqlx::query(
        "SELECT scope, member::text AS member, \
                (extract(epoch FROM joined_at) * 1000000)::int8 AS joined_at, \
                (extract(epoch FROM expires_at) * 1000000)::int8 AS expires_at, \
                items, digest \
         FROM walle.members ORDER BY scope, member",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?
    .iter()
    .map(member_row)
    .collect::<Result<_, _>>()?;
    let leases = sqlx::query(
        "SELECT name, holder::text AS holder, epoch, \
                (extract(epoch FROM acquired_at) * 1000000)::int8 AS acquired_at, \
                (extract(epoch FROM expires_at) * 1000000)::int8 AS expires_at \
         FROM walle.leases ORDER BY name",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?
    .iter()
    .map(lease_row)
    .collect::<Result<_, _>>()?;
    let now: i64 =
        sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::int8")
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
    tx.commit().await.map_err(backend)?;
    Ok(ClusterView {
        token,
        members,
        leases,
        now,
    })
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> LeaseError {
    LeaseError::Backend(Box::new(e))
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

fn epoch_of(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

fn member_row(row: &PgRow) -> Result<MemberRow, LeaseError> {
    Ok(MemberRow {
        scope: row.try_get("scope").map_err(backend)?,
        member: MemberId(
            Uuid::parse_str(&row.try_get::<String, _>("member").map_err(backend)?)
                .map_err(backend)?,
        ),
        joined_at: row.try_get("joined_at").map_err(backend)?,
        expires_at: row.try_get("expires_at").map_err(backend)?,
        items: row.try_get("items").map_err(backend)?,
        digest: row.try_get("digest").map_err(backend)?,
    })
}

fn lease_row(row: &PgRow) -> Result<LeaseRow, LeaseError> {
    Ok(LeaseRow {
        name: row.try_get("name").map_err(backend)?,
        holder: row
            .try_get::<Option<String>, _>("holder")
            .map_err(backend)?
            .map(|h| Uuid::parse_str(&h).map(MemberId).map_err(backend))
            .transpose()?,
        epoch: epoch_of(row.try_get("epoch").map_err(backend)?),
        acquired_at: row.try_get("acquired_at").map_err(backend)?,
        expires_at: row.try_get("expires_at").map_err(backend)?,
    })
}

#[async_trait]
impl LeaseStore for PgLeases {
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError> {
        // The floor is one scalar per fencing domain; the other parameters stay empty.
        let (mut writers, mut group, mut partition, mut replay) = (Vec::new(), None, None, None);
        match name.fencing_floor() {
            FencingFloor::Writers(names) => writers = names,
            FencingFloor::Consumer {
                group: grp,
                partition: p,
            } => {
                group = Some(grp);
                partition = Some(i32::try_from(p).map_err(backend)?);
            }
            FencingFloor::Replay { id } => replay = Some(id),
        }
        let epoch: Option<i64> = sqlx::query_scalar(
            "INSERT INTO walle.leases AS l (name, holder, epoch, acquired_at, expires_at) \
             SELECT $1, $2::uuid, \
                    greatest( \
                        (extract(epoch FROM clock_timestamp()) * 1000)::int8, \
                        coalesce((SELECT max(epoch) FROM walle.writer_epochs \
                                  WHERE writer = ANY($4)), 0) + 1, \
                        coalesce((SELECT epoch FROM walle.consumer_offsets \
                                  WHERE grp = $5 AND partition = $6), 0) + 1, \
                        coalesce((SELECT greatest(r.epoch, \
                                      (SELECT max(c.epoch) FROM walle.consumer_offsets AS c \
                                       WHERE c.grp = r.pipeline || '~' || r.id)) \
                                  FROM walle.replays AS r WHERE r.id = $7), 0) + 1), \
                    clock_timestamp(), \
                    clock_timestamp() + $3 * interval '1 microsecond' \
             ON CONFLICT (name) DO UPDATE SET \
                 holder = excluded.holder, \
                 epoch = greatest(l.epoch + 1, excluded.epoch), \
                 acquired_at = excluded.acquired_at, \
                 expires_at = excluded.expires_at \
             WHERE l.holder IS NULL OR l.expires_at < clock_timestamp() \
             RETURNING epoch",
        )
        .bind(name.as_key())
        .bind(member.0.to_string())
        .bind(micros(ttl))
        .bind(&writers)
        .bind(group)
        .bind(partition)
        .bind(replay)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        Ok(epoch.map(|epoch| Grant {
            name: name.clone(),
            epoch: epoch_of(epoch),
            ttl,
        }))
    }

    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError> {
        check_scopes(memberships)?;
        let token = self.changes.token();
        let keys: Vec<String> = held.iter().map(|(n, _)| n.as_key()).collect();
        let epochs: Vec<i64> = held
            .iter()
            .map(|(_, e)| i64::try_from(*e).unwrap_or(i64::MAX))
            .collect();
        let scopes: Vec<&str> = memberships.iter().map(|m| m.scope.as_str()).collect();
        let memberships_json = serde_json::Value::Array(
            memberships
                .iter()
                .map(
                    |m| serde_json::json!({"scope": m.scope, "items": m.items, "digest": m.digest}),
                )
                .collect(),
        );
        // One statement. The final query reads the tables as they were before it ran, so the
        // rows it changed come from the `RETURNING` of the changing CTEs instead. `kind`
        // tells the result rows apart; `scopes` is the part of the member table the caller sees.
        let rows = sqlx::query(
            "WITH t AS MATERIALIZED (SELECT clock_timestamp() AS now), \
             renewed AS ( \
                 UPDATE walle.leases AS l SET expires_at = t.now + $4 * interval '1 microsecond' \
                 FROM unnest($2::text[], $3::int8[]) AS h(name, epoch), t \
                 WHERE l.name = h.name AND l.holder = $1::uuid AND l.epoch = h.epoch \
                 RETURNING l.*), \
             upserted AS ( \
                 INSERT INTO walle.members AS m (scope, member, joined_at, expires_at, items, digest) \
                 SELECT x.scope, $1::uuid, t.now, t.now + $4 * interval '1 microsecond', x.items, x.digest \
                 FROM jsonb_to_recordset($5::jsonb) AS x(scope text, items text[], digest text), t \
                 ON CONFLICT (scope, member) DO UPDATE SET \
                     expires_at = excluded.expires_at, items = excluded.items, \
                     digest = excluded.digest \
                 RETURNING m.*, (xmax = 0) AS inserted), \
             cleaned AS ( \
                 DELETE FROM walle.members AS m USING t \
                 WHERE m.member <> $1::uuid AND m.expires_at < t.now - $4 * 6 * interval '1 microsecond' \
                 RETURNING 1), \
             notified AS ( \
                 SELECT pg_notify('walle_cluster', scope) FROM upserted WHERE inserted) \
             SELECT 'now' AS kind, (extract(epoch FROM t.now) * 1000000)::int8 AS num, \
                    NULL::text AS scope, NULL::text AS member, \
                    NULL::int8 AS joined_at, NULL::int8 AS expires_at, \
                    NULL::text[] AS items, NULL::text AS digest, \
                    NULL::text AS name, NULL::text AS holder, NULL::int8 AS epoch, \
                    NULL::int8 AS acquired_at, \
                    (SELECT count(*) FROM notified) + (SELECT count(*) FROM cleaned) AS ignored \
             FROM t \
             UNION ALL \
             SELECT 'renewed', NULL, name, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0 \
             FROM renewed \
             UNION ALL \
             SELECT 'member', NULL, scope, member::text, \
                    (extract(epoch FROM joined_at) * 1000000)::int8, \
                    (extract(epoch FROM expires_at) * 1000000)::int8, \
                    items, digest, NULL, NULL, NULL, NULL, 0 \
             FROM upserted \
             UNION ALL \
             SELECT 'member', NULL, m.scope, m.member::text, \
                    (extract(epoch FROM m.joined_at) * 1000000)::int8, \
                    (extract(epoch FROM m.expires_at) * 1000000)::int8, \
                    m.items, m.digest, NULL, NULL, NULL, NULL, 0 \
             FROM walle.members AS m, t \
             WHERE m.scope = ANY($6) AND m.member <> $1::uuid \
                   AND m.expires_at >= t.now - $4 * 6 * interval '1 microsecond' \
             UNION ALL \
             SELECT 'lease', NULL, NULL, NULL, NULL, \
                    (extract(epoch FROM expires_at) * 1000000)::int8, NULL, NULL, \
                    name, holder::text, epoch, \
                    (extract(epoch FROM acquired_at) * 1000000)::int8, 0 \
             FROM renewed \
             UNION ALL \
             SELECT 'lease', NULL, NULL, NULL, NULL, \
                    (extract(epoch FROM l.expires_at) * 1000000)::int8, NULL, NULL, \
                    l.name, l.holder::text, l.epoch, \
                    (extract(epoch FROM l.acquired_at) * 1000000)::int8, 0 \
             FROM walle.leases AS l \
             WHERE l.name NOT IN (SELECT name FROM renewed)",
        )
        .bind(member.0.to_string())
        .bind(&keys)
        .bind(&epochs)
        .bind(micros(ttl))
        .bind(memberships_json)
        .bind(&scopes)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;

        let mut now = 0;
        let mut renewed_keys: Vec<String> = Vec::new();
        let mut members = Vec::new();
        let mut leases = Vec::new();
        for row in &rows {
            match row.try_get::<String, _>("kind").map_err(backend)?.as_str() {
                "now" => now = row.try_get("num").map_err(backend)?,
                "renewed" => renewed_keys.push(row.try_get("scope").map_err(backend)?),
                "member" => members.push(member_row(row)?),
                _ => leases.push(lease_row(row)?),
            }
        }
        members.sort_by(|a, b| (&a.scope, a.member).cmp(&(&b.scope, b.member)));
        leases.sort_by(|a, b| a.name.cmp(&b.name));
        let (renewed, lost) = held
            .iter()
            .map(|(name, _)| name.clone())
            .partition(|name| renewed_keys.contains(&name.as_key()));
        Ok(Renewal {
            token,
            renewed,
            lost,
            members,
            leases,
            now,
        })
    }

    async fn release(
        &self,
        member: &MemberId,
        name: &LeaseName,
        epoch: u64,
    ) -> Result<(), LeaseError> {
        sqlx::query(
            "WITH released AS ( \
                 UPDATE walle.leases SET holder = NULL, expires_at = clock_timestamp() \
                 WHERE name = $1 AND holder = $2::uuid AND epoch = $3 \
                 RETURNING name) \
             SELECT pg_notify('walle_cluster', name) FROM released",
        )
        .bind(name.as_key())
        .bind(member.0.to_string())
        .bind(i64::try_from(epoch).unwrap_or(i64::MAX))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        if matches!(name, LeaseName::Replay { .. }) {
            self.forget_ended_replays().await?;
        }
        Ok(())
    }

    async fn withdraw(&self, member: &MemberId) -> Result<(), LeaseError> {
        sqlx::query(
            "WITH left_scopes AS ( \
                 DELETE FROM walle.members WHERE member = $1::uuid RETURNING scope) \
             SELECT pg_notify('walle_cluster', scope) FROM left_scopes",
        )
        .bind(member.0.to_string())
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn leave(&self, member: &MemberId) -> Result<(), LeaseError> {
        sqlx::query(
            "WITH left_scopes AS ( \
                 DELETE FROM walle.members WHERE member = $1::uuid RETURNING scope AS what), \
             released AS ( \
                 UPDATE walle.leases SET holder = NULL, expires_at = clock_timestamp() \
                 WHERE holder = $1::uuid RETURNING name AS what) \
             SELECT pg_notify('walle_cluster', what) \
             FROM (SELECT what FROM left_scopes UNION ALL SELECT what FROM released) AS changed",
        )
        .bind(member.0.to_string())
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn list(&self) -> Result<ClusterView, LeaseError> {
        let token = self.changes.token();
        read_view(&self.pool, token).await
    }

    fn change_token(&self) -> ChangeToken {
        self.changes.token()
    }

    async fn wait_change(&self, since: ChangeToken, timeout: Duration) -> Result<bool, LeaseError> {
        if self.listener.is_finished() {
            return Err(backend(std::io::Error::other("cluster listener stopped")));
        }
        Ok(self.changes.wait(since, timeout).await)
    }
}
