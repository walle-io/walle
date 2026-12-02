//! Column projection: include, exclude and rename, shaping only what the sink receives.
//!
//! Rules match source column names exactly (case-sensitive). Key columns are never removed (R3).
//! A change whose schema is unknown cannot be projected safely and fails (R7).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use walle_core::schema::TableSchema;
use walle_core::{Change, Op, Row};

use crate::config::ColumnRule;
use crate::glob::Glob;
use crate::{CompileError, Stage, TransformError, compile_globs, matches_nothing};

/// A compiled column rule.
#[derive(Debug)]
pub(crate) struct Rule {
    tables: Vec<Glob>,
    include: Option<Vec<String>>,
    exclude: Vec<String>,
    rename: BTreeMap<String, String>,
}

pub(crate) fn compile(rules: &[ColumnRule]) -> Result<Vec<Rule>, CompileError> {
    rules
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let at = |suffix: &str, message: String| CompileError {
                field: format!("columns[{i}]{suffix}"),
                message,
            };
            if r.tables.is_empty() {
                return Err(matches_nothing(&format!("columns[{i}].tables")));
            }
            let tables = compile_globs(&r.tables, &format!("columns[{i}].tables"))?;
            if r.include.is_some() && !r.exclude.is_empty() {
                return Err(at("", "set either include or exclude, not both".to_owned()));
            }
            if r.include.as_deref().is_some_and(<[_]>::is_empty) {
                return Err(matches_nothing(&format!("columns[{i}].include")));
            }
            let mut targets = HashSet::new();
            for target in r.rename.values() {
                if !targets.insert(target.as_str()) {
                    return Err(at(
                        ".rename",
                        format!("two columns are renamed to {target:?}"),
                    ));
                }
            }
            Ok(Rule {
                tables,
                include: r.include.clone(),
                exclude: r.exclude.clone(),
                rename: r.rename.clone(),
            })
        })
        .collect()
}

/// How one (table, schema version) is projected.
enum Entry {
    /// No rule matches the table.
    Pass,
    Project(Projection),
    /// A rule matches but cannot be applied to this schema.
    Fail(String),
}

struct Projection {
    /// Source indexes of the kept columns, in order.
    keep: Vec<usize>,
    /// Source index -> projected index, for the kept ones.
    new_index: Vec<Option<u16>>,
    schema: Arc<TableSchema>,
}

/// Projection cache keyed by namespace, table and schema version (nested so lookups borrow
/// `&str` and never allocate). WARNs fire when an entry is computed, so once per key.
#[derive(Default)]
pub(crate) struct Cache {
    entries: HashMap<String, HashMap<String, HashMap<u32, Entry>>>,
}

impl Cache {
    pub(crate) fn apply(
        &mut self,
        rules: &[Rule],
        mut change: Change,
    ) -> Result<Change, TransformError> {
        if rules.is_empty() || change.op == Op::Message {
            return Ok(change);
        }
        let known = change
            .schema
            .as_ref()
            .filter(|_| change.schema_version != 0)
            .cloned();
        let Some(schema) = known else {
            let (ns, table) = (change.namespace.as_str(), change.table.as_str());
            return if find_rule(rules, ns, table).is_some() {
                Err(fail(format!(
                    "schema of {ns}.{table} (version {}) is unknown, cannot apply column rules",
                    change.schema_version
                )))
            } else {
                Ok(change)
            };
        };
        let entry = self.entry(rules, &change, &schema);
        match entry {
            Entry::Pass => Ok(change),
            Entry::Fail(message) => Err(fail(message.clone())),
            Entry::Project(p) => {
                project_row(&mut change.before, p);
                project_row(&mut change.after, p);
                change.changed_cols = change.changed_cols.take().map(|cols| {
                    cols.into_iter()
                        .filter_map(|c| p.new_index.get(usize::from(c)).copied().flatten())
                        .collect()
                });
                change.schema = Some(Arc::clone(&p.schema));
                Ok(change)
            }
        }
    }

    fn entry(&mut self, rules: &[Rule], change: &Change, schema: &Arc<TableSchema>) -> &Entry {
        // Look up by &str first; allocate the keys only on a miss.
        if !self
            .entries
            .get(change.namespace.as_str())
            .is_some_and(|t| t.contains_key(change.table.as_str()))
        {
            self.entries
                .entry(change.namespace.clone())
                .or_default()
                .insert(change.table.clone(), HashMap::new());
        }
        let versions = self
            .entries
            .get_mut(change.namespace.as_str())
            .and_then(|t| t.get_mut(change.table.as_str()))
            .expect("inserted above");
        versions.entry(change.schema_version).or_insert_with(|| {
            match find_rule(rules, &change.namespace, &change.table) {
                None => Entry::Pass,
                Some(rule) => match build(rule, schema) {
                    Ok(p) => Entry::Project(p),
                    Err(message) => Entry::Fail(message),
                },
            }
        })
    }
}

fn fail(message: String) -> TransformError {
    TransformError {
        stage: Stage::Columns,
        message,
    }
}

fn find_rule<'a>(rules: &'a [Rule], ns: &str, table: &str) -> Option<&'a Rule> {
    rules
        .iter()
        .find(|r| r.tables.iter().any(|g| g.matches(ns, table)))
}

fn project_row(row: &mut Option<Row>, p: &Projection) {
    if let Some(row) = row {
        let mut values: Vec<_> = row.0.drain(..).map(Some).collect();
        row.0 = p
            .keep
            .iter()
            .filter_map(|&i| values.get_mut(i).and_then(Option::take))
            .collect();
    }
}

fn build(rule: &Rule, schema: &Arc<TableSchema>) -> Result<Projection, String> {
    let warn = |column: &str, message: &str| {
        tracing::warn!(
            namespace = %schema.namespace,
            table = %schema.table,
            schema_version = schema.version,
            column = %column,
            "{message}"
        );
    };
    let has = |name: &str| schema.columns.iter().any(|c| c.name == name);
    let named = rule
        .include
        .iter()
        .flatten()
        .chain(&rule.exclude)
        .chain(rule.rename.keys());
    for name in named {
        if !has(name) {
            warn(name, "column rule names a column the table does not have");
        }
    }

    let mut keep = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        let is_key = col.key_ordinal.is_some();
        let wanted = match &rule.include {
            Some(include) => include.contains(&col.name),
            None => !rule.exclude.contains(&col.name),
        };
        if is_key && !wanted {
            // Only reachable by an explicit exclude; an include never needs to list the key.
            if rule.include.is_none() {
                warn(&col.name, "cannot exclude a key column, keeping it");
            }
        }
        if wanted || is_key {
            keep.push(i);
        }
    }

    let mut columns = Vec::with_capacity(keep.len());
    let mut new_index = vec![None; schema.columns.len()];
    let mut seen = HashSet::new();
    for (new, &old) in keep.iter().enumerate() {
        let mut col = schema.columns[old].clone();
        if let Some(to) = rule.rename.get(&col.name) {
            col.name = to.clone();
        }
        if !seen.insert(col.name.clone()) {
            return Err(format!("two columns named {}", col.name));
        }
        new_index[old] = Some(u16::try_from(new).map_err(|_| "too many columns".to_owned())?);
        columns.push(col);
    }
    Ok(Projection {
        keep,
        new_index,
        schema: Arc::new(TableSchema {
            columns,
            ..TableSchema::clone(schema)
        }),
    })
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use serde_json::json;
    use tracing_subscriber::fmt::MakeWriter;
    use walle_core::payload::ChangeV1;
    use walle_core::schema::{Column, TableSchema};
    use walle_core::{Op, Origin, Position, Row, SourceId, Value};

    use super::*;
    use crate::{Stage, Transform, TransformConfig, Verdict};

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Capture {
        type Writer = Capture;
        fn make_writer(&'a self) -> Capture {
            self.clone()
        }
    }

    /// Runs `f` with a WARN-capturing subscriber; returns what was logged.
    fn logged(f: impl FnOnce()) -> String {
        let cap = Capture::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(cap.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(sub, f);
        String::from_utf8(cap.0.lock().unwrap().clone()).unwrap()
    }

    fn col(name: &str, key: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: "text".into(),
            nullable: true,
            key_ordinal: key,
            source: json!({}),
        }
    }

    fn schema(version: u32, cols: &[(&str, Option<u16>)]) -> Arc<TableSchema> {
        Arc::new(TableSchema {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "users".into(),
            version,
            columns: cols.iter().map(|(n, k)| col(n, *k)).collect(),
            first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        })
    }

    fn row(vals: &[i64]) -> Row {
        Row(vals.iter().map(|v| Value::Int(*v)).collect())
    }

    /// users(id key, email, pw) at version 1, an update of row (1, 10, 100).
    fn users_change(schema: Option<Arc<TableSchema>>) -> Change {
        Change {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "users".into(),
            op: Op::Update,
            key: row(&[1]),
            before: Some(row(&[1, 10, 100])),
            after: Some(row(&[1, 11, 101])),
            changed_cols: Some(vec![1, 2]),
            schema_version: schema.as_ref().map_or(0, |s| s.version),
            position: Position::from_bytes(Bytes::from_static(b"\x01")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema,
            trace: None,
            route: None,
        }
    }

    fn users_schema() -> Arc<TableSchema> {
        schema(1, &[("id", Some(1)), ("email", None), ("pw", None)])
    }

    fn rule(tables: &[&str]) -> ColumnRule {
        ColumnRule {
            tables: tables.iter().map(|s| s.to_string()).collect(),
            include: None,
            exclude: vec![],
            rename: Default::default(),
        }
    }

    fn runner(rules: Vec<ColumnRule>) -> crate::Runner {
        let cfg = TransformConfig {
            columns: rules,
            ..Default::default()
        };
        Arc::new(Transform::compile(&cfg, &[]).unwrap()).runner()
    }

    fn delivered(v: Verdict) -> Change {
        match v {
            Verdict::Deliver(c) => c,
            other => panic!("expected Deliver, got {other:?}"),
        }
    }

    fn v1(c: &Change) -> serde_json::Value {
        serde_json::to_value(ChangeV1::new(c)).unwrap()
    }

    #[test]
    fn exclude_drops_column_and_remaps_changed() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(out.before, Some(row(&[1, 10])));
        assert_eq!(out.after, Some(row(&[1, 11])));
        assert_eq!(out.changed_cols, Some(vec![1]));
        assert_eq!(out.key, row(&[1]));
        let j = v1(&out);
        assert!(!j.to_string().contains("pw"), "{j}");
        assert_eq!(j["changed"], json!(["email"]));
        assert_eq!(out.schema_version, 1);
    }

    #[test]
    fn include_keeps_listed_plus_key() {
        let mut r = runner(vec![ColumnRule {
            include: Some(vec!["email".into()]),
            ..rule(&["public.*"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        let names: Vec<_> = out
            .schema
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "email"]);
        assert_eq!(out.after, Some(row(&[1, 11])));
        assert_eq!(out.changed_cols, Some(vec![1]));
    }

    #[test]
    fn rename_applies_to_key_before_after() {
        let mut r = runner(vec![ColumnRule {
            rename: [("id".to_string(), "user_id".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        let j = v1(&out);
        assert_eq!(j["key"]["user_id"], json!({"t": "int", "v": 1}));
        assert!(j["before"]["user_id"].is_object(), "{j}");
        assert!(j["after"]["user_id"].is_object(), "{j}");
        assert!(j["key"].get("id").is_none() && j["after"].get("id").is_none());
        assert_eq!(out.schema.as_ref().unwrap().columns[0].key_ordinal, Some(1));
    }

    #[test]
    fn exclude_key_column_is_kept() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["id".into()],
            ..rule(&["public.users"])
        }]);
        let mut out = None;
        let log = logged(|| {
            out = Some(delivered(r.apply(users_change(Some(users_schema())))));
            // Same schema version again: nothing more is logged.
            let _ = r.apply(users_change(Some(users_schema())));
        });
        let out = out.unwrap();
        assert_eq!(out.after, Some(row(&[1, 11, 101])));
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(log.contains("column=id"), "{log}");
        assert!(log.contains("namespace=public"), "{log}");
        assert!(log.contains("table=users"), "{log}");
        assert!(log.contains("schema_version=1"), "{log}");
    }

    #[test]
    fn unknown_column_name_warns_once_and_delivers_unchanged() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pasword".into()],
            ..rule(&["public.users"])
        }]);
        let mut out = None;
        let log = logged(|| {
            out = Some(delivered(r.apply(users_change(Some(users_schema())))));
            let _ = r.apply(users_change(Some(users_schema())));
        });
        // Delivered unchanged: the typo excluded nothing, and nothing was silently dropped.
        assert_eq!(out.unwrap().after, Some(row(&[1, 11, 101])));
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(log.contains("pasword") && log.contains("users"), "{log}");
    }

    #[test]
    fn unknown_schema_with_matching_rule_fails() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        match r.apply(users_change(None)) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert!(e.message.contains("schema"), "{e}");
            }
            other => panic!("{other:?}"),
        }
        // A table no rule matches is unaffected.
        let mut other = users_change(None);
        other.table = "orders".into();
        assert!(matches!(r.apply(other), Verdict::Deliver(_)));
    }

    #[test]
    fn rename_collision_fails() {
        let mut r = runner(vec![ColumnRule {
            rename: [("email".to_string(), "id".to_string())].into(),
            ..rule(&["public.users"])
        }]);
        match r.apply(users_change(Some(users_schema()))) {
            Verdict::Failed(e) => {
                assert_eq!(e.stage, Stage::Columns);
                assert!(e.message.contains("two columns named id"), "{e}");
                assert_eq!(e.to_string(), format!("columns: {}", e.message));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn rename_swap_is_not_a_collision() {
        let mut r = runner(vec![ColumnRule {
            rename: [
                ("email".to_string(), "pw".to_string()),
                ("pw".to_string(), "email".to_string()),
            ]
            .into(),
            ..rule(&["public.users"])
        }]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        let names: Vec<_> = out
            .schema
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "pw", "email"]);
    }

    fn compile_err(rules: Vec<ColumnRule>) -> CompileError {
        let cfg = TransformConfig {
            columns: rules,
            ..Default::default()
        };
        Transform::compile(&cfg, &[]).unwrap_err()
    }

    #[test]
    fn include_and_exclude_together_is_compile_error() {
        let err = compile_err(vec![
            rule(&["a.b"]),
            ColumnRule {
                include: Some(vec!["a".into()]),
                exclude: vec!["b".into()],
                ..rule(&["a.b"])
            },
        ]);
        assert_eq!(err.field, "columns[1]");
        assert!(err.message.contains("include") && err.message.contains("exclude"));
    }

    #[test]
    fn rename_targets_duplicate_is_compile_error() {
        let err = compile_err(vec![ColumnRule {
            rename: [
                ("a".to_string(), "x".to_string()),
                ("b".to_string(), "x".to_string()),
            ]
            .into(),
            ..rule(&["a.b"])
        }]);
        assert_eq!(err.field, "columns[0].rename");
        assert!(err.message.contains("x"), "{err}");
    }

    #[test]
    fn empty_tables_and_bad_globs_are_compile_errors() {
        let err = compile_err(vec![rule(&[])]);
        assert_eq!(err.field, "columns[0].tables");
        assert_eq!(err.message, "matches nothing; omit the field to select all");
        let err = compile_err(vec![rule(&["a.b", "users"])]);
        assert_eq!(err.field, "columns[0].tables[1]");
        let err = compile_err(vec![ColumnRule {
            include: Some(vec![]),
            ..rule(&["a.b"])
        }]);
        assert_eq!(err.field, "columns[0].include");
    }

    #[test]
    fn first_matching_rule_wins() {
        let mut r = runner(vec![
            ColumnRule {
                exclude: vec!["pw".into()],
                ..rule(&["public.users"])
            },
            ColumnRule {
                exclude: vec!["email".into()],
                ..rule(&["public.*"])
            },
        ]);
        let out = delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(out.after, Some(row(&[1, 11])));
        assert_eq!(out.changed_cols, Some(vec![1]));
    }

    #[test]
    fn no_matching_rule_leaves_change_unchanged() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["sales.*"])
        }]);
        let c = users_change(Some(users_schema()));
        assert_eq!(delivered(r.apply(c.clone())), c);
    }

    #[test]
    fn truncate_passes_through() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        let mut c = users_change(Some(users_schema()));
        c.op = Op::Truncate;
        c.key = Row(vec![]);
        c.before = None;
        c.after = None;
        c.changed_cols = None;
        let out = delivered(r.apply(c));
        assert_eq!(
            (out.before, out.after, out.changed_cols),
            (None, None, None)
        );
        assert_eq!(out.schema.unwrap().columns.len(), 2);
    }

    #[test]
    fn projection_cached_per_version() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["public.users"])
        }]);
        // Version 2 has the columns in another order: pw first.
        let v2 = schema(2, &[("pw", None), ("id", Some(1)), ("email", None)]);
        let a = delivered(r.apply(users_change(Some(users_schema()))));
        let mut c2 = users_change(Some(v2));
        c2.before = Some(row(&[100, 1, 10]));
        c2.after = Some(row(&[101, 1, 11]));
        c2.changed_cols = Some(vec![0, 2]);
        let b = delivered(r.apply(c2));
        assert_eq!(a.after, Some(row(&[1, 11])));
        assert_eq!(b.after, Some(row(&[1, 11])));
        assert_eq!(b.changed_cols, Some(vec![1]));
        assert_eq!(a.schema.unwrap().version, 1);
        assert_eq!(b.schema.unwrap().version, 2);
        // Back to version 1: cached entry still right.
        let again = delivered(r.apply(users_change(Some(users_schema()))));
        assert_eq!(again.after, Some(row(&[1, 11])));
    }

    #[test]
    fn selection_filters_before_projection() {
        let cfg = TransformConfig {
            ops: Some(vec![Op::Insert]),
            columns: vec![ColumnRule {
                exclude: vec!["pw".into()],
                ..rule(&["public.users"])
            }],
            ..Default::default()
        };
        let mut r = Arc::new(Transform::compile(&cfg, &[]).unwrap()).runner();
        assert_eq!(
            r.apply(users_change(Some(users_schema()))),
            Verdict::Filtered(crate::FilterReason::Op)
        );
    }

    #[test]
    fn transform_is_send_sync_and_runner_is_send() {
        fn send_sync<T: Send + Sync>() {}
        fn send<T: Send>() {}
        send_sync::<Transform>();
        send::<crate::Runner>();
    }

    #[test]
    fn message_changes_pass_through() {
        let mut r = runner(vec![ColumnRule {
            exclude: vec!["pw".into()],
            ..rule(&["*.*"])
        }]);
        let mut c = users_change(None);
        c.op = Op::Message;
        c.before = None;
        c.after = None;
        c.changed_cols = None;
        assert_eq!(delivered(r.apply(c.clone())), c);
    }
}
