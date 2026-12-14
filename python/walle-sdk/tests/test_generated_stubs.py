"""The module `walle types generate` writes type-checks with ty, and gives user code precise types.

The module is the Rust generator's golden output for a source `shop`
(`crates/python/tests/golden/walle_types/shop.py`, imported as `walle_types.shop`, R30), which
`cargo test -p walle-python stubs` keeps equal to the generator's output.
"""

import re
import shutil
from pathlib import Path

from test_typing import ROOT, ty

GOLDEN_PACKAGE = ROOT.parent.parent / "crates" / "python" / "tests" / "golden" / "walle_types"
GOLDEN = GOLDEN_PACKAGE / "shop.py"

# Lines that end in `# ERROR` must be ty errors, and no other line may be.
USER = '''
from walle_types.shop import (
    AuditEvents,
    AuditEventsChange,
    Mangled,
    Orders,
    OrdersChange,
    OrdersKey,
    OrdersUpdate,
    Places,
    PlacesUpdate,
    SalesOrders,
    SalesOrdersChange,
)

import walle
from walle import JSON_NULL, UNCHANGED, Delete, EndOfDay, Infinity, Insert, Out, Read, Update


@walle.transform
def per_change(change: OrdersChange) -> list[Out]:
    match change:
        case Insert() | Read():
            return [Out.of(change, after={**change.after, "note": change.after["note"].upper()})]
        case Update():
            note = change.after["note"]
            if note is UNCHANGED:
                return [Out.of(change)]
            return [Out.of(change, after={**change.after, "note": note.upper()})]
        case Delete():
            return [Out.of(change)]


def toast_unnarrowed(change: Update[OrdersUpdate, OrdersKey, OrdersKey]) -> str:
    return change.after["note"].upper()  # ERROR


def toast_unnarrowed_in_the_alias(change: OrdersChange) -> str:
    if isinstance(change, Update):
        return change.after["note"].upper()  # ERROR
    return ""


def insert_has_no_unchanged(change: OrdersChange) -> str:
    if isinstance(change, Insert):
        return change.after["note"].upper()
    return ""


def nullable_needs_a_check(row: Orders) -> str:
    return row["comment"].upper()  # ERROR


def fixed_length_is_never_unchanged(u: OrdersUpdate) -> int:
    return u["id"] + 1


def key_is_typed(change: OrdersChange) -> int:
    return change.key["id"]


def key_has_no_other_column(change: OrdersChange) -> object:
    return change.key["note"]  # ERROR


def key_only_before(change: OrdersChange) -> object:
    if isinstance(change, Delete) and change.before is not None:
        return change.before["note"]  # ERROR
    return None


def full_identity_before(change: AuditEventsChange) -> str:
    if isinstance(change, Delete) and change.before is not None:
        return change.before["body"]
    return ""


def not_null_json_takes_no_none(row: AuditEvents) -> None:
    row["doc"] = None  # ERROR


def not_null_json_takes_json_null(row: AuditEvents) -> None:
    row["doc"] = JSON_NULL


def end_of_day_needs_narrowing(row: AuditEvents) -> int:
    return row["opens"].hour  # ERROR


def end_of_day_narrowed(row: AuditEvents) -> int:
    opens = row["opens"]
    if isinstance(opens, EndOfDay):
        return 24
    return opens.hour


def infinity_needs_narrowing(row: AuditEvents) -> int:
    return row["at"].year  # ERROR


def infinity_narrowed(row: AuditEvents) -> int:
    at = row["at"]
    if isinstance(at, Infinity):
        return 0
    return at.year


def unmodelled_type_is_str(row: Places) -> str:
    return row["iv"].upper()


def unmodelled_type_is_not_int(row: Places) -> int:
    return row["iv"] + 1  # ERROR


def text_output_type_is_str(row: Places) -> str:
    return row["loc"].upper()


def private_name_is_not_mangled(row: Mangled) -> str:
    return row["__secret"].upper() + str(row["__dunder__"] + 1)


def functional_form_fields(row: Places, u: PlacesUpdate) -> int | None:
    assert row["from"].upper()
    return u["order id"]


def outside_public(a: SalesOrders, b: SalesOrdersChange) -> int:
    return a["id"] + b.key["id"]


def wrong_table(change: OrdersChange) -> AuditEventsChange:
    return change  # ERROR
'''


def test_golden_module_type_checks(tmp_path: Path):
    shutil.copytree(GOLDEN_PACKAGE, tmp_path / "walle_types")
    (tmp_path / "user.py").write_text(USER)
    done = ty(
        "check",
        "--extra-search-path",
        str(ROOT / "src"),
        "--output-format",
        "concise",
        str(tmp_path / "user.py"),
        str(tmp_path / "walle_types"),
        cwd=tmp_path,
    )
    assert "walle_types" not in done.stdout, done.stdout
    errors = {int(m.group(1)) for m in re.finditer(r"user\.py:(\d+):\d+: error", done.stdout)}
    expected = {n for n, text in enumerate(USER.splitlines(), start=1) if text.endswith("# ERROR")}
    assert expected and errors == expected, done.stdout + done.stderr
    # Nothing but those errors (no warnings either: the loader fails on warnings).
    assert len(re.findall(r": (?:error|warning)\[", done.stdout)) == len(expected), done.stdout


def test_the_harness_builds_frames_from_the_generated_stubs(monkeypatch, write_lines):
    """`walle.testing` builds a frame by the stubs' `__walle_frames__`, as walle does (R28)."""
    import importlib.util
    import sys
    from typing import Any

    import polars as pl
    from conftest import line, tv

    import walle
    from walle.testing import load_changes, run

    # Registered as walle registers it: the source's module inside the `walle_types` package, so
    # the harness finds `__walle_frames__` through the row type's `__module__` (R30).
    import types

    package = types.ModuleType("walle_types")
    package.__path__ = []
    spec = importlib.util.spec_from_file_location("walle_types.shop", GOLDEN)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "walle_types", package)
    monkeypatch.setitem(sys.modules, "walle_types.shop", module)
    spec.loader.exec_module(module)
    assert module.AuditEvents.__module__ == "walle_types.shop"
    events: Any = module.AuditEvents
    schemas: list[Any] = []

    @walle.batch_transform
    def peek(batch: walle.Batch[events]) -> pl.LazyFrame:
        schemas.append(batch.frame.collect_schema())
        return batch.frame

    changes = load_changes(
        write_lines(
            line(
                namespace="audit",
                table="events",
                after={"id": tv("int", 1), "body": tv("text", "x"), "at": tv("null"), "opens": tv("null")},
            )
        )
    )
    [out] = run(peek, changes)
    assert schemas[0]["at"] == pl.Datetime("us", "UTC")
    assert schemas[0]["opens"] == pl.Time
    assert schemas[0]["doc"] == pl.String
    assert out.after == {"id": 1, "body": "x", "at": None, "opens": None, "doc": None}


def test_the_harness_knows_every_frame_type_of_the_stubs():
    """Every `FrameType::spec` (the golden module has a column of each) is one the harness builds;
    an unknown one raises rather than fall back to another layout."""
    import importlib.util

    import pytest

    from walle import testing

    spec = importlib.util.spec_from_file_location("walle_types_kinds", GOLDEN)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    specs = {s for columns in module.__walle_frames__.values() for s in columns.values()}
    expected = {
        "bool", "int", "float", "decimal:2", "decimal_text", "text", "bytes", "json", "uuid",
        "timestamp", "timestamp_tz", "date", "time", "time_tz", "wire", "list:int",
    }
    assert expected <= specs
    for name in specs:
        assert testing._kind(name).spec == name
    with pytest.raises(ValueError, match="unknown batch frame type 'interval'"):
        testing._kind("interval")
    with pytest.raises(ValueError, match="unknown batch frame type"):
        testing._kind("list:nonsense")
