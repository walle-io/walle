//! `GET /api/v1/sources/{source}/schemas`: the table schema history of a source (D18). Read only;
//! `walle schemas forget` stays CLI-only, since it needs walle stopped.

use axum::Json;
use axum::extract::{Path, Query};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use walle_core::SourceId;
use walle_core::schema::{Column, TableSchema};

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::{ApiError, ProblemResponses};
use crate::ops::backfill::parse_table;

/// One column of a schema version.
#[derive(Debug, Serialize, ToSchema)]
pub struct ColumnView {
    pub name: String,
    /// The source's type name, e.g. `int4`, `text`, `timestamptz`, `_int4`.
    pub type_name: String,
    pub nullable: bool,
    /// Whether the column is part of the table's key.
    pub primary_key: bool,
}

/// One distinct column set a source has shown for a table.
///
/// From [`TableSchema`]: `namespace`, `table` and `version` as they are; `columns` from
/// `columns` (`primary_key` is `key_ordinal` being set; the reader's own `source` facts are left
/// out); `first_position` and `last_position` from the fields of the same names. The registry
/// keeps no timestamp, so the positions say when: the first change seen with this version, and
/// the greatest position the stream switched to it.
#[derive(Debug, Serialize, ToSchema)]
pub struct SchemaVersionView {
    pub namespace: String,
    pub table: String,
    /// From 1, per table.
    pub version: u32,
    pub columns: Vec<ColumnView>,
    /// The source position of the first change seen with this version, e.g. `0/16B3748:0` for
    /// Postgres.
    pub first_position: String,
    /// The greatest position at which the stream switched to this version; equal to
    /// `first_position` until the version is seen again.
    pub last_position: String,
}

impl From<Column> for ColumnView {
    fn from(c: Column) -> Self {
        Self {
            name: c.name,
            type_name: c.type_name,
            nullable: c.nullable,
            primary_key: c.key_ordinal.is_some(),
        }
    }
}

impl From<TableSchema> for SchemaVersionView {
    fn from(s: TableSchema) -> Self {
        Self {
            namespace: s.namespace,
            table: s.table,
            version: s.version,
            columns: s.columns.into_iter().map(Into::into).collect(),
            first_position: s.first_position.to_string(),
            last_position: s.last_position.to_string(),
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SchemasQuery {
    /// Only this table's versions, as `schema.table`.
    pub table: Option<String>,
}

/// Every schema version of the source's tables, ordered by schema, table and version.
#[utoipa::path(
    get,
    path = "/api/v1/sources/{source}/schemas",
    operation_id = "list_schemas",
    tag = "schemas",
    params(("source" = String, Path, description = "The source id from the config"), SchemasQuery),
    responses(
        (status = 200, description = "The schema versions", body = [SchemaVersionView]),
        (status = 400, description = "`table` is not `schema.table`", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No source has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn history(
    context: ApiContext,
    Path(source): Path<String>,
    Query(query): Query<SchemasQuery>,
) -> Result<Json<Vec<SchemaVersionView>>, ApiError> {
    context.authorize(Action::ReadSchemas, Resource::Source(source.clone()))?;
    if !context
        .state
        .catalog
        .sources
        .iter()
        .any(|s| s.description.id == source)
    {
        return Err(ApiError::NotFound {
            kind: "source",
            id: source,
        });
    }
    let table = query
        .table
        .as_deref()
        .map(|t| parse_table(t).map_err(|e| ApiError::BadRequest(e.to_string())))
        .transpose()?;
    let versions = context
        .state
        .schemas
        .history(&SourceId(source))
        .await
        .map_err(|error| {
            tracing::error!(%error, "cannot read the schema history");
            ApiError::Unavailable("schema registry unavailable".into())
        })?;
    Ok(Json(
        versions
            .into_iter()
            .filter(|v| table.is_none_or(|(ns, t)| v.namespace == ns && v.table == t))
            .map(Into::into)
            .collect(),
    ))
}
