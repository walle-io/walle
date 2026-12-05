//! Starting table backfills (D18): the validation and creation `walle backfill start` and
//! `POST /api/v1/backfills` share. Both only record intent in the system DB; the source's
//! reader picks a backfill up within a poll interval. Nothing here connects to the source.

use std::collections::HashSet;

use walle_core::SourceId;
use walle_core::backfill::{Backfill, BackfillError, BackfillStore, NewBackfill};

use crate::catalog::Catalog;

/// What starting a backfill needs to know about a configured source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceInfo {
    pub id: String,
    /// Ids of the pipelines reading the source.
    pub pipelines: Vec<String>,
}

impl SourceInfo {
    /// The sources of `catalog`, each with the pipelines that read it.
    pub fn from_catalog(catalog: &Catalog) -> Vec<Self> {
        catalog
            .sources
            .iter()
            .map(|s| Self {
                id: s.description.id.clone(),
                pipelines: catalog
                    .pipelines
                    .iter()
                    .filter(|p| p.description.source == s.description.id)
                    .map(|p| p.description.id.clone())
                    .collect(),
            })
            .collect()
    }
}

/// A request to start backfills, as `walle backfill start` and the API's body give it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartRequest {
    pub source: String,
    /// `schema.table`, one backfill each.
    pub tables: Vec<String>,
    /// A SQL boolean expression restricting the copied rows (checked by the reader).
    pub filter: Option<String>,
    /// Deliver only to these pipelines of the source; empty is every pipeline.
    pub pipelines: Vec<String>,
    /// Key columns to read the tables in, in order (checked by the reader); `None` resolves the
    /// primary key, else the replica identity index.
    pub key: Option<Vec<String>>,
    /// Key ranges to read each table in at once, 1 to [`MAX_PARALLELISM`]; `None` is the source's
    /// `backfill.parallelism`. A value above the source's `backfill.max_connections` is accepted:
    /// reads are capped by the source's connection permits, so the extra ranges wait their turn.
    pub parallelism: Option<u32>,
}

/// The most key ranges one backfill may read at once.
pub const MAX_PARALLELISM: u32 = 64;

#[derive(Debug, thiserror::Error)]
pub enum OpError {
    #[error("unknown source {0:?}")]
    UnknownSource(String),
    #[error("pipeline {pipeline:?} does not read source {source_id:?}")]
    UnknownPipeline { pipeline: String, source_id: String },
    #[error("table {0:?}: expected schema.table")]
    BadTable(String),
    #[error("table {0:?} is given more than once")]
    DuplicateTable(String),
    #[error("give at least one table")]
    NoTables,
    #[error("key: {0}")]
    BadKey(String),
    #[error("parallelism: {0} is not between 1 and {MAX_PARALLELISM}")]
    BadParallelism(u32),
}

/// A store failure while creating the backfills of a start. Those before it exist: `create` is
/// not idempotent, so a caller reports them rather than retrying the whole start.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct StartError {
    /// The backfills created before the failure, in plan order.
    pub created: Vec<Backfill>,
    pub error: BackfillError,
}

/// Checks every input of `req` against `sources` and returns the backfills to create, one per
/// table in request order. Nothing is created here, so a bad input fails before the first
/// backfill exists.
pub fn plan_start(sources: &[SourceInfo], req: &StartRequest) -> Result<Vec<NewBackfill>, OpError> {
    let info = sources
        .iter()
        .find(|s| s.id == req.source)
        .ok_or_else(|| OpError::UnknownSource(req.source.clone()))?;
    for p in &req.pipelines {
        if !info.pipelines.contains(p) {
            return Err(OpError::UnknownPipeline {
                pipeline: p.clone(),
                source_id: req.source.clone(),
            });
        }
    }
    if req.tables.is_empty() {
        return Err(OpError::NoTables);
    }
    let mut seen = HashSet::new();
    let mut parsed = Vec::with_capacity(req.tables.len());
    for t in &req.tables {
        let (namespace, name) = parse_table(t)?;
        if !seen.insert((namespace, name)) {
            return Err(OpError::DuplicateTable(t.clone()));
        }
        parsed.push((namespace, name));
    }
    if let Some(key) = &req.key {
        check_key(key)?;
    }
    if let Some(n) = req.parallelism
        && !(1..=MAX_PARALLELISM).contains(&n)
    {
        return Err(OpError::BadParallelism(n));
    }
    let pipelines = (!req.pipelines.is_empty()).then(|| req.pipelines.clone());
    Ok(parsed
        .into_iter()
        .map(|(namespace, name)| NewBackfill {
            source_id: SourceId(req.source.clone()),
            namespace: namespace.to_owned(),
            table: name.to_owned(),
            filter: req.filter.clone(),
            pipelines: pipelines.clone(),
            initial: None,
            key: req.key.clone(),
            parallelism: req.parallelism,
        })
        .collect())
}

/// A declared key names at least one column, none empty or twice. Whether a unique index has
/// them is the reader's to check, against the source.
fn check_key(key: &[String]) -> Result<(), OpError> {
    if key.is_empty() {
        return Err(OpError::BadKey("name at least one column".into()));
    }
    for (i, column) in key.iter().enumerate() {
        if column.is_empty() {
            return Err(OpError::BadKey("a column name is empty".into()));
        }
        if key[..i].contains(column) {
            return Err(OpError::BadKey(format!("column {column:?} is given twice")));
        }
    }
    Ok(())
}

/// Creates `plan` in order; the first failure stops it, and [`StartError`] names the ones
/// already created.
pub async fn start(
    store: &dyn BackfillStore,
    plan: Vec<NewBackfill>,
) -> Result<Vec<Backfill>, StartError> {
    let mut created = Vec::with_capacity(plan.len());
    for new in plan {
        match store.create(new).await {
            Ok(backfill) => created.push(backfill),
            Err(error) => return Err(StartError { created, error }),
        }
    }
    Ok(created)
}

/// `schema.table`, both parts non-empty and without further dots. Quoted identifiers are not
/// supported: the names are matched against the catalog as given.
pub fn parse_table(text: &str) -> Result<(&str, &str), OpError> {
    match text.split_once('.') {
        Some((namespace, table))
            if !namespace.is_empty() && !table.is_empty() && !table.contains('.') =>
        {
            Ok((namespace, table))
        }
        _ => Err(OpError::BadTable(text.to_owned())),
    }
}
