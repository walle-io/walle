//! The schema etl decodes a table with: the union of its current catalog schema and every
//! registered schema version a resumed stream can still replay.
//!
//! walle seeds one schema per table (at etl's initial snapshot) and etl matches each `RELATION`
//! message against it by column name, decoding the named subset in schema order. A union of
//! every column set the replay can show therefore decodes all of them: changes from before a
//! `DROP COLUMN` still find the dropped column, changes from before a `RENAME COLUMN` find the
//! old name, and later changes find the new one.
//!
//! Columns are keyed by name and sorted by (`attnum`, first appearance), so a renamed column's
//! old and new names both sit at its `attnum` (one `RELATION` names only one of them). A name
//! that appears at two `attnum`s (a column dropped and re-added) cannot be represented and is
//! refused. A name whose type differs between versions becomes `text`, so every version's values
//! decode as their text form. Such a column is registered with the fact `"fallback": true`, and
//! a fallback sighting is no type of its own: once the version with the old type is no longer
//! replayable, the catalog type wins again.

use std::collections::{BTreeSet, HashMap};

use etl::schema::{ColumnSchema, TableSchema, Type};
use etl_postgres::type_utils::convert_type_oid_to_type;
use walle_core::{Position, schema::TableSchema as Registered};

use crate::seed::{CatalogTable, table_schema};

/// The `Column.source` fact marking a column registered as `text` only because of the union's
/// type fallback.
pub(crate) const TEXT_FALLBACK_FACT: &str = "fallback";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum UnionError {
    #[error(
        "column {column:?} of {table} appears at two positions in the schema versions the \
         stream can replay (dropped and re-added while older changes are unacknowledged)"
    )]
    NameReused { table: String, column: String },
    #[error("registered schema of {table} lacks the source facts of column {column:?}")]
    MissingSourceFacts { table: String, column: String },
}

/// A union schema plus the columns it decodes as `text` only because their type differs between
/// versions.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UnionSchema {
    pub schema: TableSchema,
    pub text_fallback: BTreeSet<String>,
}

/// The registered versions of one table a stream resuming at `resume` can replay: the version
/// in effect at `resume` (the greatest `last_position <= resume`: the stream's last switch to a
/// column set before `resume`) plus every version the stream switches to after it
/// (`last_position > resume`). Selecting by the latest sighting keeps a column set sighted again
/// after a schema change and its revert (A, B, A) replayable alongside the one in between. `None`
/// (no slot yet, or nothing pending on it) selects none. The result keeps the order of
/// `versions_of_one_table`, which is version order.
pub(crate) fn replayable<'a>(
    versions_of_one_table: &'a [Registered],
    resume: Option<&Position>,
) -> Vec<&'a Registered> {
    let Some(resume) = resume else {
        return Vec::new();
    };
    let in_effect = versions_of_one_table
        .iter()
        .filter(|v| v.last_position <= *resume)
        .max_by(|a, b| a.last_position.cmp(&b.last_position))
        .map(|v| v.version);
    versions_of_one_table
        .iter()
        .filter(|v| v.last_position > *resume || Some(v.version) == in_effect)
        .collect()
}

/// One sighting of a column name, in a registered version or the catalog.
struct Sighting {
    attnum: i32,
    type_oid: u32,
    typmod: i32,
    nullable: bool,
    /// Registered as `text` by the type fallback: says nothing about the column's real type.
    fallback: bool,
}

/// The union of `catalog` and `replayable` (oldest first); see the module docs. Primary-key
/// ordinals (by `attnum`) and defaults come from the catalog; the snapshot id stays etl's
/// initial one.
pub(crate) fn union_schema(
    catalog: &CatalogTable,
    replayable: &[&Registered],
) -> Result<UnionSchema, UnionError> {
    let table = format!("{}.{}", catalog.schema_name, catalog.table_name);
    let mut schema = table_schema(catalog.clone());
    let pk_ordinals: HashMap<i32, i32> = catalog
        .primary_key_attnums
        .iter()
        .zip(1..)
        .map(|(&attnum, ordinal)| (attnum, ordinal))
        .collect();

    // Every sighting per name, names in order of first appearance (registered versions oldest
    // first, then the catalog).
    let mut order: Vec<String> = Vec::new();
    let mut sightings: HashMap<String, Vec<Sighting>> = HashMap::new();
    let mut sight = |name: &str, sighting: Sighting| {
        if !sightings.contains_key(name) {
            order.push(name.to_owned());
        }
        sightings.entry(name.to_owned()).or_default().push(sighting);
    };
    for version in replayable {
        for column in &version.columns {
            let fact = |key: &str| column.source.get(key).and_then(serde_json::Value::as_i64);
            let missing = || UnionError::MissingSourceFacts {
                table: table.clone(),
                column: column.name.clone(),
            };
            let attnum = fact("attnum").and_then(|v| i32::try_from(v).ok());
            let type_oid = fact("type_oid").and_then(|v| u32::try_from(v).ok());
            let typmod = fact("typmod").and_then(|v| i32::try_from(v).ok());
            let (Some(attnum), Some(type_oid), Some(typmod)) = (attnum, type_oid, typmod) else {
                return Err(missing());
            };
            let fallback = column
                .source
                .get(TEXT_FALLBACK_FACT)
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            sight(
                &column.name,
                Sighting {
                    attnum,
                    type_oid,
                    typmod,
                    nullable: column.nullable,
                    fallback,
                },
            );
        }
    }
    for column in &schema.column_schemas {
        sight(
            &column.name,
            Sighting {
                attnum: column.ordinal_position,
                type_oid: column.typ.oid(),
                typmod: column.modifier,
                nullable: column.nullable,
                fallback: false,
            },
        );
    }

    let mut current: HashMap<String, ColumnSchema> = std::mem::take(&mut schema.column_schemas)
        .into_iter()
        .map(|c| (c.name.clone(), c))
        .collect();
    let mut columns = Vec::with_capacity(order.len());
    let mut text_fallback = BTreeSet::new();
    for (first_appearance, name) in order.into_iter().enumerate() {
        let seen = &sightings[&name];
        let attnum = seen[0].attnum;
        if seen.iter().any(|s| s.attnum != attnum) {
            return Err(UnionError::NameReused {
                table,
                column: name,
            });
        }
        let nullable = seen.iter().any(|s| s.nullable);
        let real: Vec<&Sighting> = seen.iter().filter(|s| !s.fallback).collect();
        let fallback = match real.split_first() {
            Some((first, rest)) => rest.iter().any(|s| s.type_oid != first.type_oid),
            None => true,
        };
        let latest = real.last().copied().unwrap_or(&seen[seen.len() - 1]);
        let mut column = current.remove(&name).unwrap_or_else(|| {
            ColumnSchema::new(
                name.clone(),
                convert_type_oid_to_type(latest.type_oid),
                latest.typmod,
                attnum,
                nullable,
            )
            .with_primary_key_ordinal_position(pk_ordinals.get(&attnum).copied())
        });
        column.nullable = nullable;
        if fallback {
            column.typ = Type::TEXT;
            column.modifier = -1;
            // A default of another type says nothing about the text column.
            column.default_expression = None;
            text_fallback.insert(name);
        }
        columns.push(((attnum, first_appearance), column));
    }
    columns.sort_by_key(|(order, _)| *order);
    schema.column_schemas = columns.into_iter().map(|(_, c)| c).collect();
    Ok(UnionSchema {
        schema,
        text_fallback,
    })
}

#[cfg(test)]
mod tests {
    use etl::schema::{SnapshotId, TableId, TableName};
    use walle_core::{SourceId, schema::Column};

    use super::*;
    use crate::seed::CatalogColumn;

    const INT4: u32 = 23;
    const TEXT: u32 = 25;
    const INT8: u32 = 20;

    fn catalog_column(name: &str, attnum: i32, typ: u32) -> CatalogColumn {
        let formatted = match typ {
            INT4 => "integer",
            INT8 => "bigint",
            _ => "text",
        };
        CatalogColumn {
            attname: name.into(),
            attnum,
            atttypid: typ,
            atttypmod: -1,
            formatted_type: formatted.into(),
            base_type_oid: typ,
            base_typmod: -1,
            base_formatted_type: formatted.into(),
            attnotnull: attnum == 1,
            default_expression: None,
        }
    }

    /// `public.t` with the given columns and primary key `id` (attnum 1).
    fn catalog(columns: &[(&str, i32, u32)]) -> CatalogTable {
        CatalogTable {
            oid: 42,
            schema_name: "public".into(),
            table_name: "t".into(),
            columns: columns
                .iter()
                .map(|&(name, attnum, typ)| catalog_column(name, attnum, typ))
                .collect(),
            primary_key_attnums: vec![1],
            primary_key_deferrable: false,
            replica_identity: 'd',
        }
    }

    /// A registered version of `public.t`, first (and last) seen at LSN `lsn`.
    fn version(version: u32, lsn: u64, columns: &[(&str, i32, u32)]) -> Registered {
        Registered {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "t".into(),
            version,
            columns: columns
                .iter()
                .map(|&(name, attnum, typ)| Column {
                    name: name.into(),
                    type_name: convert_type_oid_to_type(typ).name().to_owned(),
                    nullable: attnum != 1,
                    key_ordinal: (attnum == 1).then_some(1),
                    source: serde_json::json!({"attnum": attnum, "type_oid": typ, "typmod": -1}),
                })
                .collect(),
            first_position: Position::postgres(lsn, 0),
            last_position: Position::postgres(lsn, 0),
        }
    }

    /// (name, type, attnum, nullable, primary key) per column.
    fn summary(schema: &TableSchema) -> Vec<(&str, Type, i32, bool, bool)> {
        schema
            .column_schemas
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.typ.clone(),
                    c.ordinal_position,
                    c.nullable,
                    c.primary_key(),
                )
            })
            .collect()
    }

    const ID_A_B: &[(&str, i32, u32)] = &[("id", 1, INT4), ("a", 2, INT4), ("b", 3, TEXT)];

    #[test]
    fn union_of_catalog_only_equals_table_schema() {
        let table = catalog(ID_A_B);
        let union = union_schema(&table, &[]).expect("union").schema;
        assert_eq!(union, table_schema(table));
        assert_eq!(union.snapshot_id, SnapshotId::initial());
        assert_eq!(union.id, TableId::new(42));
        assert_eq!(union.name, TableName::new("public".into(), "t".into()));
    }

    #[test]
    fn dropped_column_is_kept_while_replayable() {
        let old = version(1, 10, ID_A_B);
        let union = union_schema(&catalog(&[("id", 1, INT4), ("a", 2, INT4)]), &[&old])
            .expect("union")
            .schema;
        assert_eq!(
            summary(&union),
            [
                ("id", Type::INT4, 1, false, true),
                ("a", Type::INT4, 2, true, false),
                ("b", Type::TEXT, 3, true, false),
            ]
        );
    }

    #[test]
    fn renamed_column_keeps_both_names_at_its_attnum() {
        let old = version(1, 10, ID_A_B);
        let table = catalog(&[
            ("id", 1, INT4),
            ("a", 2, INT4),
            ("c", 3, TEXT),
            ("d", 4, INT4),
        ]);
        let union = union_schema(&table, &[&old]).expect("union").schema;
        assert_eq!(
            summary(&union),
            [
                ("id", Type::INT4, 1, false, true),
                ("a", Type::INT4, 2, true, false),
                ("b", Type::TEXT, 3, true, false),
                ("c", Type::TEXT, 3, true, false),
                ("d", Type::INT4, 4, true, false),
            ]
        );
    }

    #[test]
    fn added_column_included() {
        let old = version(1, 10, &[("id", 1, INT4), ("a", 2, INT4)]);
        let union = union_schema(&catalog(ID_A_B), &[&old])
            .expect("union")
            .schema;
        assert_eq!(union, table_schema(catalog(ID_A_B)));
    }

    #[test]
    fn type_change_falls_back_to_text() {
        let old = version(1, 10, &[("id", 1, INT4), ("a", 2, INT4)]);
        let mut table = catalog(&[("id", 1, INT4), ("a", 2, INT8)]);
        table.columns[1].default_expression = Some("7".into());
        let union = union_schema(&table, &[&old]).expect("union");
        assert_eq!(union.text_fallback, BTreeSet::from(["a".to_owned()]));
        let union = union.schema;
        assert_eq!(
            summary(&union),
            [
                ("id", Type::INT4, 1, false, true),
                ("a", Type::TEXT, 2, true, false),
            ]
        );
        assert_eq!(union.column_schemas[1].modifier, -1);
        assert_eq!(union.column_schemas[1].default_expression, None);
    }

    #[test]
    fn text_fallback_gives_way_to_the_catalog_type_once_the_old_type_is_not_replayable() {
        let v1 = version(1, 10, &[("id", 1, INT4), ("a", 2, INT4)]);
        let mut v2 = version(2, 20, &[("id", 1, INT4), ("a", 2, TEXT)]);
        v2.columns[1].source[TEXT_FALLBACK_FACT] = serde_json::json!(true);
        let table = catalog(&[("id", 1, INT4), ("a", 2, INT8)]);
        let versions = [v1, v2];

        // Resuming past v2's first position: only v2 (fallback text) is replayable.
        let past_v2 = replayable(&versions, Some(&Position::postgres(25, 0)));
        let union = union_schema(&table, &past_v2).expect("union");
        assert!(union.text_fallback.is_empty(), "{:?}", union.text_fallback);
        assert_eq!(union.schema, table_schema(table.clone()));

        // While v1 (int4) is still replayable the column stays text.
        let with_v1 = replayable(&versions, Some(&Position::postgres(15, 0)));
        let union = union_schema(&table, &with_v1).expect("union");
        assert_eq!(union.schema.column_schemas[1].typ, Type::TEXT);
        assert_eq!(union.text_fallback, BTreeSet::from(["a".to_owned()]));
    }

    #[test]
    fn renamed_primary_key_column_keeps_its_key_ordinal_under_both_names() {
        let old = version(1, 10, ID_A_B);
        let table = catalog(&[("key", 1, INT4), ("a", 2, INT4), ("b", 3, TEXT)]);
        let union = union_schema(&table, &[&old]).expect("union").schema;
        assert_eq!(
            summary(&union),
            [
                ("id", Type::INT4, 1, false, true),
                ("key", Type::INT4, 1, false, true),
                ("a", Type::INT4, 2, true, false),
                ("b", Type::TEXT, 3, true, false),
            ]
        );
    }

    #[test]
    fn union_rejects_reused_name_with_new_attnum() {
        let old = version(1, 10, ID_A_B);
        // `b` dropped and re-added: same name, new attnum.
        let table = catalog(&[("id", 1, INT4), ("a", 2, INT4), ("b", 4, TEXT)]);
        let err = union_schema(&table, &[&old]).expect_err("reused name");
        assert_eq!(
            err,
            UnionError::NameReused {
                table: "public.t".into(),
                column: "b".into(),
            }
        );
        let message = err.to_string();
        assert!(
            message.contains("public.t") && message.contains("\"b\""),
            "{message}"
        );
    }

    #[test]
    fn replayable_starts_at_version_in_effect() {
        let versions = [
            version(1, 10, ID_A_B),
            version(2, 20, &[("id", 1, INT4)]),
            version(3, 30, &[("id", 1, INT4), ("a", 2, INT4)]),
        ];
        let numbers = |resume: u64| -> Vec<u32> {
            replayable(&versions, Some(&Position::postgres(resume, 0)))
                .iter()
                .map(|v| v.version)
                .collect()
        };
        assert_eq!(numbers(25), [2, 3]);
        assert_eq!(numbers(20), [2, 3]);
        assert_eq!(numbers(30), [3]);
        assert_eq!(numbers(99), [3]);
        // Resuming before every registered version: all of them can replay.
        assert_eq!(numbers(5), [1, 2, 3]);
    }

    #[test]
    fn a_column_set_sighted_again_after_a_revert_stays_replayable() {
        // A (v1) at 10, B (v2) at 20, A again at 30.
        let mut a = version(1, 10, ID_A_B);
        a.last_position = Position::postgres(30, 0);
        let b = version(2, 20, &[("id", 1, INT4), ("a", 2, INT4)]);
        let versions = [a, b];
        let numbers = |resume: u64| -> Vec<u32> {
            replayable(&versions, Some(&Position::postgres(resume, 0)))
                .iter()
                .map(|v| v.version)
                .collect()
        };
        // Between B's sighting and A's re-sighting: B is in effect, A follows.
        assert_eq!(numbers(25), [1, 2]);
        assert_eq!(numbers(20), [1, 2]);
        // Past A's re-sighting: only A.
        assert_eq!(numbers(30), [1]);
        assert_eq!(numbers(35), [1]);
        // Before everything: both.
        assert_eq!(numbers(5), [1, 2]);
    }

    #[test]
    fn no_resume_means_catalog_only() {
        let versions = [version(1, 10, ID_A_B)];
        assert!(replayable(&versions, None).is_empty());
        assert!(replayable(&[], Some(&Position::postgres(10, 0))).is_empty());
    }

    #[test]
    fn registered_column_without_source_facts_is_an_error() {
        let mut old = version(1, 10, ID_A_B);
        old.columns[2].source = serde_json::Value::Null;
        let err = union_schema(&catalog(ID_A_B), &[&old]).expect_err("missing facts");
        assert!(matches!(err, UnionError::MissingSourceFacts { ref column, .. } if column == "b"));
    }
}
