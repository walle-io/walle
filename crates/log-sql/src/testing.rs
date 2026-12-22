//! Test support (cargo feature `testing`, off by default): logs as an older walle wrote them, and
//! test hooks no production path calls.

use sqlx::migrate::MigrateError;
use sqlx::{Connection, PgConnection, PgPool};
use walle_core::Change;
use walle_core::log::{LogError, Offset};

use crate::PgLog;
use crate::postgres::{BEGIN, Dedupe, backend, migrator, offset_param, skip_replayed};

/// The last migration before log namespaces (0017).
const BEFORE_NAMESPACES: i64 = 16;

/// Build, in the empty system DB at `url`, a log of `partitions` partitions as walle wrote it
/// before migration 0017 (one shared range): apply the migrations up to 0016 only and append each
/// `(writer, partition, changes)` in order as one batch, with the 0016 statements (the head, the
/// batch, and the writer's `writer_positions` row, so replay dedupe applies as it did). 0017 is
/// left unapplied: the next [`PgLog::connect`] performs the upgrade.
pub async fn seed_shared_range(
    url: &str,
    partitions: u32,
    appends: &[(String, u32, Vec<Change>)],
) -> Result<(), LogError> {
    let count = i32::try_from(partitions).map_err(backend)?;
    let mut conn = PgConnection::connect(url).await.map_err(backend)?;
    sqlx::raw_sql(
        "SET client_min_messages = warning; CREATE SCHEMA IF NOT EXISTS walle; \
         SET search_path = walle",
    )
    .execute(&mut conn)
    .await
    .map_err(backend)?;
    migrator()
        .run_to(BEFORE_NAMESPACES, &mut conn)
        .await
        .map_err(backend)?;
    let mut tx = conn.begin_with(BEGIN).await.map_err(backend)?;
    // 0016's log initialization: the partition count, then a head and a start per partition.
    sqlx::query("INSERT INTO walle.log_meta (partitions) VALUES ($1)")
        .bind(count)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    sqlx::query(
        "INSERT INTO walle.log_heads (partition, next_offset) \
         SELECT p, 0 FROM generate_series(0, $1 - 1) AS p",
    )
    .bind(count)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    sqlx::query(
        "INSERT INTO walle.log_starts (partition, start_offset) \
         SELECT p, 0 FROM generate_series(0, $1 - 1) AS p",
    )
    .bind(count)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    for (writer, partition, changes) in appends {
        if *partition >= partitions {
            return Err(LogError::NoSuchPartition(*partition));
        }
        let p = *partition as i32;
        let (head, next_byte): (i64, i64) = sqlx::query_as(
            "SELECT next_offset, next_byte FROM walle.log_heads WHERE partition = $1 FOR UPDATE",
        )
        .bind(p)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let last: Option<Dedupe> = sqlx::query_as(
            "SELECT position, keys FROM walle.writer_positions \
             WHERE writer = $1 AND partition = $2 FOR UPDATE",
        )
        .bind(writer)
        .bind(p)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let replay = skip_replayed(last, changes.clone());
        let (kept, Some((position, keys))) = (replay.kept, replay.state) else {
            continue;
        };
        let end = head + kept.len() as i64;
        let payload = serde_json::to_vec(&kept).map_err(backend)?;
        let length = i64::try_from(payload.len()).map_err(backend)?;
        sqlx::query(
            "UPDATE walle.log_heads SET next_offset = $2, next_byte = $3 WHERE partition = $1",
        )
        .bind(p)
        .bind(end)
        .bind(next_byte + length)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.log_batches (partition, start_offset, end_offset, payload, start_byte) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(p)
        .bind(head)
        .bind(end)
        .bind(payload)
        .bind(next_byte)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.writer_positions (writer, partition, position, keys) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (writer, partition) \
             DO UPDATE SET position = EXCLUDED.position, keys = EXCLUDED.keys",
        )
        .bind(writer)
        .bind(p)
        .bind(position)
        .bind(keys)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    }
    tx.commit().await.map_err(backend)?;
    conn.close().await.map_err(backend)
}

/// Delete the whole batches of shared partition `partition` that end at or before `to` and move
/// its log start past them, ignoring what consumer groups still need (what retention does once
/// every group read past them).
pub async fn trim_shared_unchecked(
    log: &PgLog,
    partition: u32,
    to: Offset,
) -> Result<(), LogError> {
    let p = log.check(partition)?;
    sqlx::query(
        "WITH deleted AS ( \
             DELETE FROM walle.log_batches WHERE partition = $1 AND end_offset <= $2 \
             RETURNING end_offset) \
         UPDATE walle.log_starts \
         SET start_offset = GREATEST(start_offset, \
                                     COALESCE((SELECT max(end_offset) FROM deleted), 0)) \
         WHERE partition = $1",
    )
    .bind(p)
    .bind(offset_param(to))
    .execute(log.read_pool())
    .await
    .map_err(backend)?;
    Ok(())
}

/// Apply walle's migrations with a version up to and including `version` only, as an older binary
/// would have left the system DB, with the `search_path` [`PgLog::connect`] uses (schema `walle`).
/// A later [`PgLog::connect`] applies the rest.
pub async fn migrate_up_to(pool: &PgPool, version: i64) -> Result<(), MigrateError> {
    // Detached: the migration changes the connection's settings, so it must not return to `pool`.
    let mut conn = pool.acquire().await?.detach();
    sqlx::raw_sql(
        "SET client_min_messages = warning; CREATE SCHEMA IF NOT EXISTS walle; \
         SET search_path = walle",
    )
    .execute(&mut conn)
    .await?;
    migrator().run_to(version, &mut conn).await?;
    conn.close().await?;
    Ok(())
}

/// Append `n` batches of one entry and one byte to physical partition `physical` of `log`, one a
/// minute, the last one now.
pub async fn seed_minutes(log: &PgLog, physical: u32, n: i64) -> Result<(), LogError> {
    let mut tx = log.read_pool().begin_with(BEGIN).await.map_err(backend)?;
    for statement in [
        "INSERT INTO walle.log_batches \
             (partition, start_offset, end_offset, start_byte, payload, created_at) \
         SELECT h.partition, h.next_offset + i, h.next_offset + i + 1, h.next_byte + i, '\\x00', \
                now() - ($2 - 1 - i) * interval '1 minute' \
         FROM walle.log_heads h, generate_series(0, $2 - 1) AS i WHERE h.partition = $1",
        "UPDATE walle.log_heads SET next_offset = next_offset + $2, next_byte = next_byte + $2 \
         WHERE partition = $1",
    ] {
        sqlx::query(statement)
            .bind(offset_param(Offset(physical.into())) as i32)
            .bind(n)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
    }
    tx.commit().await.map_err(backend)
}

/// How many rows of the log's batches one `replay_holds` under `keep` reads.
pub async fn replay_holds_rows_read(
    log: &PgLog,
    keep: std::time::Duration,
) -> Result<i64, LogError> {
    let mut tx = log.read_pool().begin_with(BEGIN).await.map_err(backend)?;
    sqlx::query(crate::retention::REPLAY_HOLDS)
        .bind(i64::try_from(keep.as_micros()).unwrap_or(i64::MAX))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    sqlx::query_scalar(
        "SELECT (seq_tup_read + COALESCE(idx_tup_fetch, 0))::int8 \
         FROM pg_stat_xact_user_tables WHERE relid = 'walle.log_batches'::regclass",
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(backend)
}
