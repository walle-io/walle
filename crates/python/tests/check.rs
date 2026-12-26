//! The embedded ty checker and the annotation pass (plan 16c Task 4). `just ci-python` runs them.
//!
//! The search path is `WALLE_PYTHON_SITE_PACKAGES` (an OS path list) when set, else the SDK's
//! sources plus its uv environment (`cd python/walle-sdk && uv sync --python 3.15`), which has
//! Polars.
#![cfg(feature = "check")]

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Instant;

use walle_python::check::{
    Checker, Diagnostic, FunctionKind, OpSet, Severity, annotations, sets_record_key,
};

const STUBS: &str = include_str!("golden/walle_types/shop.py");
/// The golden module's source's types module (R30).
const MODULE: &str = "walle_types.shop";

fn site_packages() -> Vec<PathBuf> {
    if let Some(paths) = std::env::var_os("WALLE_PYTHON_SITE_PACKAGES") {
        return std::env::split_paths(&paths).collect();
    }
    let sdk = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../python/walle-sdk");
    let mut paths = vec![sdk.join("src")];
    let lib = sdk.join(".venv/lib");
    let venv = std::fs::read_dir(&lib)
        .unwrap_or_else(|e| panic!("{}: {e}; run `uv sync --python 3.15` there", lib.display()))
        .filter_map(|e| Some(e.ok()?.path().join("site-packages")))
        .find(|p| p.is_dir())
        .expect("a site-packages in the SDK's .venv");
    paths.push(venv);
    paths
}

fn checker() -> &'static Checker {
    static CHECKER: OnceLock<Checker> = OnceLock::new();
    CHECKER.get_or_init(|| Checker::new(&site_packages()).expect("checker setup"))
}

fn errors(diagnostics: &[Diagnostic]) -> Vec<&Diagnostic> {
    diagnostics
        .iter()
        .filter(|d| d.severity >= Severity::Warning)
        .collect()
}

const PER_CHANGE: &str = r#"import walle
from walle import UNCHANGED, Delete, Insert, Out, Read, Update
from walle_types.shop import OrdersChange


@walle.transform
def enrich(change: OrdersChange) -> list[Out]:
    match change:
        case Insert() | Read():
            row = change.after
            return [Out.of(change, after={"id": row["id"], "total": row["total"]})]
        case Update():
            note = change.after["note"]
            if note is not UNCHANGED:
                return [Out.of(change, after={"id": change.key["id"], "note": note.upper()})]
            return [Out.of(change)]
        case Delete():
            return []
"#;

const ALL: OpSet = OpSet {
    insert: true,
    update: true,
    delete: true,
    read: true,
};

#[test]
fn check_correct_per_change_function() {
    let diagnostics = checker().check(PER_CHANGE, "enrich.py", STUBS, MODULE);
    assert!(errors(&diagnostics).is_empty(), "{diagnostics:#?}");
    assert_eq!(
        annotations(PER_CHANGE, "enrich", STUBS, MODULE),
        Ok(FunctionKind::Change {
            tables: vec![("public.orders".to_owned(), ALL)]
        })
    );
}

/// R30: a function uses only its own source's types module. Another source's, or the bare
/// package, is refused by the annotation pass with both names; ty does not resolve it either.
#[test]
fn check_types_come_from_the_functions_own_source() {
    for (import, error) in [
        (
            "from walle_types.crm import OrdersChange",
            "imports `walle_types.crm`, another source's types; a function uses only its \
             pipeline's source's types, `walle_types.shop`",
        ),
        (
            "import walle_types.crm as wt",
            "imports `walle_types.crm`, another source's types; a function uses only its \
             pipeline's source's types, `walle_types.shop`",
        ),
        (
            "from walle_types import crm",
            "imports `walle_types.crm`, another source's types; a function uses only its \
             pipeline's source's types, `walle_types.shop`",
        ),
        (
            "from walle_types import OrdersKey",
            "imports `OrdersKey` from `walle_types` itself; import it from `walle_types.shop`",
        ),
        (
            "from walle_types import Customers",
            "imports `Customers` from `walle_types` itself; import it from `walle_types.shop`",
        ),
        (
            "from walle_types import *",
            "imports from `walle_types` itself; import its source's types from `walle_types.shop`",
        ),
    ] {
        let source = PER_CHANGE.replace(
            "from walle_types.shop import OrdersChange",
            &format!("from walle_types.shop import OrdersChange\n{import}"),
        );
        assert_eq!(
            annotations(&source, "enrich", STUBS, MODULE),
            Err(error.to_owned()),
            "{import}"
        );
    }
    // An import inside a `match` case counts too.
    let in_match = PER_CHANGE.replace(
        "        case Delete():\n            return []",
        "        case Delete():\n            import walle_types.crm\n            return []",
    );
    assert_eq!(
        annotations(&in_match, "enrich", STUBS, MODULE),
        Err(
            "imports `walle_types.crm`, another source's types; a function uses only its \
             pipeline's source's types, `walle_types.shop`"
                .to_owned()
        )
    );
    // Checked as another source's module, the golden types do not resolve from `shop`.
    let diagnostics = checker().check(PER_CHANGE, "enrich.py", STUBS, "walle_types.crm");
    assert!(
        errors(&diagnostics)
            .iter()
            .any(|d| d.code == "import-not-found"),
        "{diagnostics:#?}"
    );
    // The submodule spelled through the package is the function's own.
    let own = PER_CHANGE.replace(
        "from walle_types.shop import OrdersChange",
        "from walle_types import shop\nfrom walle_types.shop import OrdersChange",
    );
    assert!(annotations(&own, "enrich", STUBS, MODULE).is_ok());
}

#[test]
fn check_unknown_column_names_it_with_line_and_column() {
    let source = r#"import walle
from walle import Insert, Out
from walle_types.shop import Orders, OrdersKey


@walle.transform
def f(change: Insert[Orders, OrdersKey]) -> list[Out]:
    row = change.after
    print(row["totl"])
    return []
"#;
    let diagnostics = checker().check(source, "f.py", STUBS, MODULE);
    let errors = errors(&diagnostics);
    assert_eq!(errors.len(), 1, "{diagnostics:#?}");
    let d = errors[0];
    assert!(d.message.contains("totl"), "{d:?}");
    assert_eq!(d.severity, Severity::Error, "{d:?}");
    assert_eq!((d.line, d.column), (9, 15), "{d:?}");
    assert_eq!(d.code, "invalid-typed-dict-key", "{d:?}");
}

#[test]
fn check_unchanged_toast_column_needs_narrowing() {
    let source = r#"import walle
from walle import Out, Update
from walle_types.shop import OrdersKey, OrdersUpdate


@walle.transform
def f(change: Update[OrdersUpdate, OrdersKey, OrdersKey]) -> list[Out]:
    return [Out.of(change, after={"note": change.after["note"].upper()})]
"#;
    let diagnostics = checker().check(source, "f.py", STUBS, MODULE);
    let errors = errors(&diagnostics);
    assert!(
        errors
            .iter()
            .any(|d| d.line == 8 && d.message.contains("Unchanged")),
        "{diagnostics:#?}"
    );
}

#[test]
fn check_unparsable_source_is_a_diagnostic() {
    let source = "import walle\n\ndef f(change:\n";
    let diagnostics = checker().check(source, "f.py", STUBS, MODULE);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.code == "invalid-syntax" && d.severity == Severity::Error && d.line >= 3),
        "{diagnostics:#?}"
    );
    assert!(annotations(source, "f", STUBS, MODULE).is_err());
}

#[test]
fn check_unresolved_import_is_a_diagnostic() {
    let source = "import walle\nimport no_such_module_here\n";
    let diagnostics = checker().check(source, "f.py", STUBS, MODULE);
    assert!(
        diagnostics.iter().any(|d| d.code == "import-not-found"
            && d.line == 2
            && d.severity >= Severity::Warning),
        "{diagnostics:#?}"
    );
}

#[test]
fn check_batch_function() {
    let source = r#"import polars as pl
import walle
from walle_types.shop import Orders


@walle.batch_transform
def f(batch: walle.Batch[Orders]) -> pl.LazyFrame:
    return batch.frame.filter(pl.col("total") > 10)
"#;
    let diagnostics = checker().check(source, "f.py", STUBS, MODULE);
    assert!(errors(&diagnostics).is_empty(), "{diagnostics:#?}");
    assert_eq!(
        annotations(source, "f", STUBS, MODULE),
        Ok(FunctionKind::Batch {
            tables: vec!["public.orders".to_owned()]
        })
    );
}

/// A 50-line function (51 lines): the check's time is recorded in the Task 4 report.
#[test]
fn check_fifty_line_function_time() {
    let mut source = String::from(
        "import walle\nfrom walle import UNCHANGED, Insert, Out, Update\nfrom walle_types.shop import OrdersChange\n\n\n@walle.transform\ndef f(change: OrdersChange) -> list[Out]:\n    total = 0\n",
    );
    for i in 0..20 {
        source.push_str(&format!(
            "    if isinstance(change, Insert):\n        total += int(change.after[\"total\"]) + {i}\n"
        ));
    }
    source.push_str(
        "    if isinstance(change, Update) and change.after[\"note\"] is not UNCHANGED:\n        total += len(change.after[\"note\"])\n    return [Out.of(change, route={\"topic\": str(total)})]\n",
    );
    assert_eq!(source.lines().count(), 51);
    // A checker of its own, so the first check pays for typeshed and site-packages.
    let checker = Checker::new(&site_packages()).unwrap();
    let start = Instant::now();
    let diagnostics = checker.check(&source, "f.py", STUBS, MODULE);
    let first = start.elapsed();
    let start = Instant::now();
    let again = checker.check(&source.replace("+ 3\n", "+ 4\n"), "f.py", STUBS, MODULE);
    let second = start.elapsed();
    eprintln!("50-line check: first {first:?}, second (warm, edited source) {second:?}");
    assert!(errors(&diagnostics).is_empty(), "{diagnostics:#?}");
    assert!(errors(&again).is_empty(), "{again:#?}");
}

#[test]
fn check_reuse_sees_the_new_source() {
    let checker = Checker::new(&site_packages()).unwrap();
    let bad = "x: int = \"a\"\n";
    assert!(!errors(&checker.check(bad, "a.py", STUBS, MODULE)).is_empty());
    assert!(errors(&checker.check("x: int = 1\n", "a.py", STUBS, MODULE)).is_empty());
    // The previous file is gone: it cannot be imported.
    let diagnostics = checker.check("import a\n", "b.py", STUBS, MODULE);
    assert!(
        diagnostics.iter().any(|d| d.code == "import-not-found"),
        "{diagnostics:#?}"
    );
}

#[test]
fn check_stubs_diagnostics_fail_closed() {
    // A stubs module that does not match the SDK would otherwise type everything Unknown.
    let import = "from walle import Delete as _Delete, EndOfDay as _EndOfDay, Infinity as \
                  _Infinity, Insert as _Insert, Read as _Read, Unchanged as _Unchanged, Update as _Update";
    assert!(
        STUBS.contains(import),
        "the golden module's SDK import changed"
    );
    let stubs = STUBS.replace(import, &format!("{import}, NoSuchName"));
    let diagnostics = checker().check(PER_CHANGE, "enrich.py", &stubs, MODULE);
    assert!(
        diagnostics.iter().any(|d| d.code == "walle-stubs"
            && d.severity == Severity::Error
            && d.message.contains("NoSuchName")),
        "{diagnostics:#?}"
    );
}

#[test]
fn check_suppression_comments_do_not_silence_errors() {
    // The checker itself, without the annotation pass's early error: ty never honours them.
    for comment in [
        "# type: ignore",
        "# type : ignore",
        "# type: ignore[invalid-assignment]",
        "# ty: ignore[invalid-assignment]",
        "# ty : ignore[invalid-assignment]",
        "#ty:ignore",
        "# noqa  # ty: ignore",
    ] {
        let source = format!("x: int = \"a\"  {comment}\n");
        let diagnostics = checker().check(&source, "f.py", STUBS, MODULE);
        assert!(
            diagnostics.iter().any(|d| d.code == "invalid-assignment"
                && d.severity == Severity::Error
                && (d.line, d.column) == (1, 10)),
            "{comment}: {diagnostics:#?}"
        );
    }
}

#[test]
fn check_shadowing_file_names_are_rejected() {
    for name in [
        "walle.py",
        "polars.py",
        "walle_types.py",
        "dir/walle.py",
        "f.txt",
    ] {
        let diagnostics = checker().check("x = 1\n", name, STUBS, MODULE);
        assert!(
            diagnostics
                .iter()
                .any(|d| d.severity == Severity::Error && d.code == "walle"),
            "{name}: {diagnostics:#?}"
        );
    }
}

#[test]
fn check_setup_canary_needs_the_sdk() {
    // An existing directory without the SDK: `import walle` does not resolve.
    let empty = tempfile::tempdir().unwrap();
    let err = Checker::new(&[empty.path().to_owned()]).expect_err("no SDK on the path");
    let err = err.to_string();
    assert!(
        err.contains("the canary check") && err.contains("import-not-found"),
        "{err}"
    );
}

#[test]
fn check_setup_rejects_a_missing_site_packages() {
    let missing = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("no-such-site-packages");
    assert!(Checker::new(&[missing]).is_err());
}

// The annotation pass (P5, R6, R7).

fn kind(source: &str) -> Result<FunctionKind, String> {
    annotations(source, "f", STUBS, MODULE)
}

fn per_change(param: &str) -> String {
    format!(
        "import walle\nfrom walle import Delete, Insert, Out, Read, Update\nimport walle_types.shop as wt\nfrom walle_types.shop import *\n\n\n@walle.transform\ndef f(change: {param}) -> list[Out]:\n    return []\n"
    )
}

#[test]
fn check_annotations_declared_ops_per_table() {
    assert_eq!(
        kind(&per_change(
            "Insert[Orders, OrdersKey] | Delete[OrdersKey, OrdersKey] | Read[AuditEvents, AuditEventsKey]"
        )),
        Ok(FunctionKind::Change {
            tables: vec![
                (
                    "audit.events".to_owned(),
                    OpSet {
                        read: true,
                        ..OpSet::default()
                    }
                ),
                (
                    "public.orders".to_owned(),
                    OpSet {
                        insert: true,
                        delete: true,
                        ..OpSet::default()
                    }
                ),
            ]
        })
    );
    // Module-qualified names, a quoted annotation, and a union of generated aliases.
    assert_eq!(
        kind(&per_change(
            "\"walle.Update[wt.OrdersUpdate, wt.OrdersKey, wt.OrdersKey]\" | wt.MangledChange"
        )),
        Ok(FunctionKind::Change {
            tables: vec![
                ("public.mangled".to_owned(), ALL),
                (
                    "public.orders".to_owned(),
                    OpSet {
                        update: true,
                        ..OpSet::default()
                    }
                ),
            ]
        })
    );
}

#[test]
fn check_annotations_pep695_alias() {
    let source = per_change("C").replace(
        "\n\n@walle",
        "\ntype C = Update[AuditEventsUpdate, AuditEventsKey, AuditEvents] | Insert[AuditEvents, AuditEventsKey]\n\n@walle",
    );
    assert_eq!(
        kind(&source),
        Ok(FunctionKind::Change {
            tables: vec![(
                "audit.events".to_owned(),
                OpSet {
                    insert: true,
                    update: true,
                    ..OpSet::default()
                }
            )]
        })
    );
}

#[test]
fn check_annotations_wrong_type_arguments_name_the_expected_type() {
    for (param, expected) in [
        // An Update's after image must be the `<Name>Update` TypedDict (R9).
        ("Update[Orders, OrdersKey, OrdersKey]", "`OrdersUpdate`"),
        ("Insert[Orders, Orders]", "`OrdersKey`"),
        ("Insert[OrdersUpdate, OrdersKey]", "`Orders`"),
        // `audit.events` has REPLICA IDENTITY FULL: its before image is the row.
        ("Delete[AuditEventsKey, AuditEventsKey]", "`AuditEvents`"),
        ("Delete[OrdersKey, Orders]", "`OrdersKey`"),
        ("Update[OrdersUpdate, OrdersKey]", "Update[A, K, B]"),
        ("Insert[dict, OrdersKey]", "`Orders`"),
    ] {
        let err = kind(&per_change(param)).expect_err(param);
        assert!(err.contains(expected), "{param}: {err}");
    }
}

#[test]
fn check_annotations_rejects_other_shapes() {
    for (source, expected) in [
        (
            per_change("OrdersChange").replace(" -> list[Out]", ""),
            "return annotation",
        ),
        (
            per_change("OrdersChange").replace("change: OrdersChange", "change"),
            "annotation",
        ),
        (
            per_change("OrdersChange").replace("change: OrdersChange", "a: OrdersChange, b: int"),
            "exactly one parameter",
        ),
        (
            per_change("OrdersChange").replace("change: OrdersChange", "*changes: OrdersChange"),
            "exactly one parameter",
        ),
        (per_change("dict[str, int]"), "parameter"),
        (per_change("Orders"), "parameter"),
        (
            per_change("OrdersChange").replace("-> list[Out]", "-> list[dict]"),
            "list[walle.Out]",
        ),
        (
            per_change("OrdersChange").replace("@walle.transform\n", ""),
            "@walle.transform",
        ),
        (
            per_change("OrdersChange").replace("@walle.transform", "@walle.batch_transform"),
            "decorate it with @walle.transform",
        ),
        (
            per_change("OrdersChange").replace("def f", "async def f"),
            "async",
        ),
        (
            per_change("OrdersChange").replace("def f", "def g"),
            "no function `f`",
        ),
    ] {
        let err = kind(&source).expect_err(&source);
        assert!(
            err.contains(expected),
            "{expected:?} not in {err:?} for:\n{source}"
        );
    }
}

#[test]
fn check_annotations_rejects_suppression_comments() {
    for comment in [
        "# type: ignore",
        "# ty: ignore[invalid-key]",
        "#type:ignore",
        "# noqa  # ty:ignore",
        // ty allows whitespace around the colon.
        "# type : ignore",
        "# ty : ignore[x]",
        "#ty:ignore",
        "# type\t:\tignore",
    ] {
        let source = per_change("OrdersChange")
            .replace("    return []\n", &format!("    return []  {comment}\n"));
        let err = kind(&source).expect_err(comment);
        assert!(
            err.contains("suppression comments are not allowed in walle functions")
                && err.contains("line 9, column 16"),
            "{comment}: {err}"
        );
    }
    // Comments ty does not read as suppressions are fine.
    for comment in ["# typo: ignore", "# types: ignore", "# ty ignore"] {
        let source = per_change("OrdersChange")
            .replace("    return []\n", &format!("    return []  {comment}\n"));
        assert!(kind(&source).is_ok(), "{comment}: {:?}", kind(&source));
    }
    // A comment that only mentions the words is fine.
    let source = per_change("OrdersChange").replace(
        "    return []\n",
        "    # the type of the change is not ignored\n    return []\n",
    );
    assert!(kind(&source).is_ok(), "{:?}", kind(&source));
}

/// Why the annotation pass rejects it: ty itself silences every diagnostic under `@no_type_check`.
#[test]
fn check_ty_silences_no_type_check() {
    for source in [
        "from typing import no_type_check\n\n@no_type_check\ndef helper() -> None:\n    x: int = \"a\"\n",
        "import typing_extensions as te\n\n@te.no_type_check\ndef helper() -> None:\n    x: int = \"a\"\n",
    ] {
        let diagnostics = checker().check(source, "f.py", STUBS, MODULE);
        assert!(
            errors(&diagnostics).is_empty(),
            "{source}\n{diagnostics:#?}"
        );
        // Without them, the same error is reported.
        let plain = "x: int = \"a\"\n";
        assert!(!errors(&checker().check(plain, "f.py", STUBS, MODULE)).is_empty());
    }
}

#[test]
fn check_annotations_reject_no_type_check() {
    let helper = |decorator: &str| {
        per_change("OrdersChange").replace(
            "\n\n@walle.transform",
            &format!("\n\n{decorator}\ndef helper() -> None:\n    pass\n\n\n@walle.transform"),
        )
    };
    for (source, expected, at) in [
        // Stacked on the function itself.
        (
            per_change("OrdersChange")
                .replace(
                    "import walle\n",
                    "import walle\nfrom typing import no_type_check\n",
                )
                .replace("@walle.transform\n", "@walle.transform\n@no_type_check\n"),
            "no_type_check is not allowed in walle functions",
            "line 2, column 20",
        ),
        // On a helper, through the module.
        (
            helper("@typing.no_type_check")
                .replace("import walle\n", "import walle\nimport typing\n"),
            "no_type_check is not allowed in walle functions",
            "line 8, column 9",
        ),
        // Aliased.
        (
            helper("@n").replace(
                "import walle\n",
                "import walle\nfrom typing_extensions import no_type_check as n\n",
            ),
            "no_type_check is not allowed in walle functions",
            "line 2, column 31",
        ),
        (
            helper("@typing.no_type_check_decorator(lambda f: f)")
                .replace("import walle\n", "import walle\nimport typing\n"),
            "no_type_check is not allowed in walle functions",
            "line 8, column 9",
        ),
    ] {
        let err = kind(&source).expect_err(&source);
        assert!(
            err.contains(expected) && err.contains(at),
            "{expected:?} at {at:?} not in {err:?} for:\n{source}"
        );
    }
}

#[test]
fn check_annotations_only_unions_use_operators() {
    let err = kind(&per_change("OrdersChange & MangledChange")).expect_err("&");
    assert!(err.contains("must be a union"), "{err}");
}

#[test]
fn check_annotations_stubs_need_identity() {
    let stubs = STUBS.replace(
        "\"Orders\": (\"public.orders\", False)",
        "\"Orders\": \"public.orders\"",
    );
    let err = annotations(&per_change("OrdersChange"), "f", &stubs, MODULE).expect_err("str entry");
    assert!(err.contains("Orders"), "{err}");
}

#[test]
fn check_annotations_batch_shapes() {
    let batch = |param: &str, ret: &str| {
        format!(
            "import polars\nfrom polars import LazyFrame\nfrom walle import Batch, batch_transform\nfrom walle_types.shop import Orders, AuditEvents\n\n\n@batch_transform\ndef f(b: {param}) -> {ret}:\n    return b.frame\n"
        )
    };
    assert_eq!(
        kind(&batch("Batch[Orders | AuditEvents]", "LazyFrame")),
        Ok(FunctionKind::Batch {
            tables: vec!["audit.events".to_owned(), "public.orders".to_owned()]
        })
    );
    assert_eq!(
        kind(&batch("Batch[Orders]", "polars.LazyFrame")),
        Ok(FunctionKind::Batch {
            tables: vec!["public.orders".to_owned()]
        })
    );
    for (param, ret, expected) in [
        ("Batch[Orders]", "polars.DataFrame", "polars.LazyFrame"),
        ("Batch[OrdersKey]", "LazyFrame", "`<Name>`"),
        ("Orders", "LazyFrame", "walle.Batch"),
    ] {
        let err = kind(&batch(param, ret)).expect_err(param);
        assert!(err.contains(expected), "{param} -> {ret}: {err}");
    }
}

/// T3: only a `key=` keyword on an SDK `Out(...)` or `Out.of(...)` call inside the named function
/// sets the record key; comments, strings, other calls' `key=`, a `key` variable and other
/// functions do not.
#[test]
fn check_sets_record_key_reads_the_named_function_only() {
    let f = |body: &str| format!("import walle\nfrom walle import Out\n\ndef f(c):\n{body}\n");
    for body in [
        "    return [walle.Out.of(c, key='k')]",
        "    return [Out.of(c, key=str(c))]",
        "    return [walle.Out(c, None, None, key='k')]",
        "    return [Out(c, key='k')]",
        "    def inner():\n        return walle.Out.of(c, key='k')\n    return [inner()]",
    ] {
        assert_eq!(sets_record_key(&f(body), "f"), Ok(true), "{body}");
    }
    for body in [
        "    # walle.Out.of(c, key='k')\n    return [walle.Out.of(c)]",
        "    s = \"walle.Out.of(c, key='k')\"\n    return [walle.Out.of(c)]",
        "    xs = sorted([3, 1], key=abs)\n    return [walle.Out.of(c)]",
        "    m = max([3, 1], key=abs)\n    return [walle.Out.of(c)]",
        "    d = dict(key=1)\n    return [walle.Out.of(c, after=d)]",
        "    key = 'k'\n    return [walle.Out.of(c)]",
        "    return [walle.Out.of(c, route={'key': 'k'})]",
    ] {
        assert_eq!(sets_record_key(&f(body), "f"), Ok(false), "{body}");
    }
    // Another function of the file setting it does not count.
    let other = format!(
        "{}\ndef g(c):\n    return [walle.Out.of(c, key='k')]\n",
        f("    return []")
    );
    assert_eq!(sets_record_key(&other, "f"), Ok(false));
    assert_eq!(sets_record_key(&other, "g"), Ok(true));
    assert!(
        sets_record_key(&other, "h")
            .unwrap_err()
            .contains("no function `h`")
    );
    // An alias of `Out` from the SDK counts; one from another module does not.
    let aliased = "from walle import Out as O\n\ndef f(c):\n    return [O.of(c, key='k')]\n";
    assert_eq!(sets_record_key(aliased, "f"), Ok(true));
    let other_module = "from mylib import Out as O\n\ndef f(c):\n    return [O.of(c, key='k')]\n";
    assert_eq!(sets_record_key(other_module, "f"), Ok(false));
}

/// W5 (plan 16e): the type checks of a pipeline's functions load without an interpreter, so a
/// process pool's parent checks them while only its children import them. `Python::start` is
/// never called here (this test builds with the `check` feature alone).
#[test]
fn checks_load_without_interpreter() {
    use std::sync::Arc;
    use std::time::Duration;

    use walle_core::schema::{Column, TableSchema};
    use walle_core::{
        CallKind, Change, Declared, Op, Origin, Position, PythonFunction, Row, SourceId, Specials,
        Value,
    };
    use walle_python::checks::{Checks, FunctionSpec, Pipeline, SourceTable};

    let col = |name: &str, type_name: &str, nullable: bool, key: Option<u16>| Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable,
        key_ordinal: key,
        source: serde_json::json!({}),
    };
    let orders = Arc::new(TableSchema {
        source_id: SourceId::from("main"),
        namespace: "public".into(),
        table: "orders".into(),
        version: 1,
        columns: vec![
            col("id", "int8", false, Some(1)),
            col("total", "numeric", false, None),
        ],
        first_position: Position::postgres(1, 0),
        last_position: Position::postgres(1, 0),
    });
    let tables = vec![
        SourceTable {
            namespace: "public".into(),
            table: "orders".into(),
            full_identity: false,
            schema: Some(Arc::clone(&orders)),
            unprojected: None,
        },
        SourceTable {
            namespace: "public".into(),
            table: "items".into(),
            full_identity: false,
            schema: None,
            unprojected: None,
        },
    ];
    let specs = [FunctionSpec {
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/functions/orders.py"),
        function: "tag_order".into(),
        timeout: Duration::from_secs(1),
        undeclared: None,
        specials: Specials::Reject,
    }];
    let checker = Arc::new(Checker::new(&site_packages()).expect("checker setup"));
    let checks = Checks::load(
        &checker,
        Pipeline {
            id: "orders-to-stdout",
            index: 0,
            source: "main",
            functions: &specs,
        },
        &tables,
    )
    .expect("the example loads");
    assert_eq!(
        checks.functions(),
        &[PythonFunction {
            name: "tag_order".into(),
            timeout: Duration::from_secs(1),
            undeclared: None,
            kind: CallKind::Change,
        }]
    );
    assert!(
        checks.degraded_reasons().is_empty(),
        "{:?}",
        checks.degraded_reasons()
    );
    let change = |table: &str, op: Op| Change {
        replay: None,
        source_id: SourceId::from("main"),
        namespace: "public".into(),
        table: table.into(),
        op,
        key: Row(vec![Value::Int(1)]),
        before: None,
        after: Some(Row(vec![Value::Int(1), Value::Int(2)])),
        changed_cols: None,
        schema_version: 1,
        position: Position::postgres(1, 1),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: Some(Arc::clone(&orders)),
        trace: None,
        route: None,
        output_index: 0,
        enriched: None,
    };
    assert_eq!(
        checks.declares(0, &change("orders", Op::Insert), || {}),
        Declared::Yes
    );
    assert_eq!(
        checks.declares(0, &change("items", Op::Insert), || {}),
        Declared::NotItsTable
    );
    // The spec a child process loads the calls from.
    let spec = checks.load_spec();
    assert_eq!(spec.types_module, "walle_types.main");
    assert_eq!(spec.functions[0].function, "tag_order");
    assert_eq!(spec.functions[0].kind, CallKind::Change);
}
