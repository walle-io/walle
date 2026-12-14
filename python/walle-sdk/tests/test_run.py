from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, TypedDict
from uuid import UUID

import polars as pl
import pytest
from conftest import Order, OrderChange, OrderKey, OrderUpdate, line, tv

import walle
from walle import UNCHANGED, Batch, Delete, Insert, Out, Read, Update
from walle.testing import load_changes, run



class Wide(TypedDict):
    i: Any
    f: Any
    b: Any
    t: Any
    bytes: Any
    dec: Any
    j: Any
    u: Any
    ts: Any
    tz: Any
    d: Any
    tm: Any
    ttz: Any
    arr: Any
    arr_dec: Any
    never: Any


class Timed(TypedDict):
    id: int
    t: Any
    tz: Any


class Extremes(TypedDict):
    id: int
    ts: Any
    tz: Any
    d: Any


class Specials(TypedDict):
    id: int
    d: Any
    n: Any


# As the generated stubs record them (P12, R28): `walle.testing` builds frames by these.
__walle_frames__ = {
    "Wide": {
        "i": "int",
        "f": "float",
        "b": "bool",
        "t": "text",
        "bytes": "bytes",
        "dec": "decimal:3",
        "j": "json",
        "u": "uuid",
        "ts": "timestamp",
        "tz": "timestamp_tz",
        "d": "date",
        "tm": "time",
        "ttz": "time_tz",
        "arr": "list:int",
        "arr_dec": "list:decimal_text",
        "never": "text",
    },
    "Timed": {"id": "int", "t": "time", "tz": "time_tz"},
    "Extremes": {"id": "int", "ts": "timestamp", "tz": "timestamp_tz", "d": "date"},
    "Specials": {"id": "int", "d": "date", "n": "decimal_text"},
}

@walle.transform
def shout(change: Insert[Order, OrderKey] | Update[OrderUpdate, OrderKey, OrderKey]) -> list[Out]:
    after = {**change.after, "status": change.after["status"].upper()}
    return [Out.of(change, after=after)]


@walle.transform
def drop_deletes(change: OrderChange) -> list[Out]:
    return [] if isinstance(change, Delete) else [Out.of(change)]


@walle.transform
def fan_out(change: Insert[Order, OrderKey]) -> list[Out]:
    return [Out.of(change, route={"topic": "a"}), Out.of(change, route={"topic": "b"})]


@walle.batch_transform
def double_ids(batch: Batch[Order]) -> pl.LazyFrame:
    return batch.frame.with_columns(pl.col("id") * 2)


@walle.batch_transform
def only_paid(batch: Batch[Order]) -> pl.LazyFrame:
    return batch.frame.filter(pl.col("status") == "paid")


@walle.batch_transform
def duplicate(batch: Batch[Order]) -> pl.LazyFrame:
    return pl.concat([batch.frame, batch.frame])


@walle.batch_transform
def drops_lineage(batch: Batch[Order]) -> pl.LazyFrame:
    return batch.frame.drop("_walle_row")


def rows(write_lines):
    return load_changes(
        write_lines(
            line(after={"id": tv("int", 1), "status": tv("text", "new"), "note": tv("null")}),
            line(
                op="update",
                after={"id": tv("int", 2), "status": tv("text", "paid"), "note": tv("null")},
                changed=["id", "status"],
            ),
            line(op="delete", before={"id": tv("int", 3)}),
        )
    )


def test_per_change_function_runs_on_the_classes_it_declares(write_lines):
    out = run(shout, rows(write_lines))
    assert [o.after for o in out] == [
        {"id": 1, "status": "NEW", "note": None},
        {"id": 2, "status": "PAID", "note": UNCHANGED},
    ]


def test_type_alias_is_resolved(write_lines):
    changes = rows(write_lines)
    assert [type(o.change) for o in run(drop_deletes, changes)] == [Insert, Update]


def test_filter_and_fan_out(write_lines):
    out = run(fan_out, rows(write_lines))
    assert [o.route for o in out] == [{"topic": "a"}, {"topic": "b"}]
    assert out[0].change is out[1].change


def test_read_is_selected_by_its_class(write_lines):
    changes = load_changes(
        write_lines(
            line(op="read", after={"id": tv("int", 1), "status": tv("text", "x"), "note": tv("null")}),
            line(after={"id": tv("int", 1), "status": tv("text", "x"), "note": tv("null")}),
        )
    )

    @walle.transform
    def reads(change: Read[Order, OrderKey]) -> list[Out]:
        return [Out.of(change)]

    assert [type(o.change) for o in run(reads, changes)] == [Read]


def test_table_selection_is_opt_in(write_lines):
    other = line(table="customers", after={"id": tv("int", 9), "status": tv("text", "x")})
    changes = load_changes(
        write_lines(
            line(after={"id": tv("int", 1), "status": tv("text", "a"), "note": tv("null")}),
            other,
        )
    )
    assert len(run(fan_out, changes)) == 4
    assert [o.change.table for o in run(fan_out, changes, table="orders")] == ["orders", "orders"]
    assert len(run(double_ids, changes)) == 2
    assert len(run(double_ids, changes, table="customers")) == 1


def test_per_change_function_must_return_outs(write_lines):
    @walle.transform
    def bad(change: Insert[Order, OrderKey]) -> list[Out]:
        wrong: Any = [change]
        return wrong

    with pytest.raises(TypeError, match="walle.Out"):
        run(bad, rows(write_lines))


def test_untagged_function_is_rejected(write_lines):
    with pytest.raises(TypeError, match="decorated"):
        run(lambda c: [], rows(write_lines))


def annotated(annotation: str) -> Any:
    namespace: dict[str, Any] = {
        "walle": walle,
        "Insert": Insert,
        "Update": Update,
        "Out": Out,
        "Batch": Batch,
        "pl": pl,
        "Order": Order,
    }
    exec(
        "@walle.transform\n"
        f"def f(change: {annotation}) -> list[Out]:\n"
        "    return [Out.of(change)]\n",
        namespace,
    )
    return namespace["f"]


@pytest.mark.parametrize(
    "annotation",
    [
        "Insert[Order, OrderKey] | None",
        "Missing",
        "int",
        "dict[str, object]",
        "Insert[Order, OrderKey] | int",
    ],
)
def test_a_parameter_that_is_not_a_change_class_is_a_type_error(write_lines, annotation):
    with pytest.raises(TypeError, match="not a change class"):
        run(annotated(annotation), rows(write_lines))


def test_unresolvable_table_types_inside_a_change_class_are_fine(write_lines):
    # `Missing` and `MissingKey` stand for generated types a unit test cannot import.
    fn = annotated("Insert[Missing, MissingKey]")
    assert len(run(fn, rows(write_lines))) == 1


def test_a_missing_alias_is_a_type_error(write_lines):
    with pytest.raises(TypeError, match="not a change class"):
        run(annotated("MissingChange"), rows(write_lines))


def test_zero_or_two_parameters_are_a_type_error(write_lines):
    @walle.transform
    def two(a: Insert[Order, OrderKey], b: int) -> list[Out]:
        return []

    with pytest.raises(TypeError, match="exactly one parameter"):
        run(two, rows(write_lines))


def test_batch_parameter_must_be_a_batch(write_lines):
    @walle.batch_transform
    def wrong(batch: pl.LazyFrame) -> pl.LazyFrame:
        return batch

    with pytest.raises(TypeError, match="walle.Batch"):
        run(wrong, rows(write_lines))


def test_batch_function(write_lines):
    out = run(double_ids, [c for c in rows(write_lines) if not isinstance(c, Delete)])
    assert [o.after for o in out] == [
        {"id": 2, "status": "new", "note": None},
        {"id": 4, "status": "paid", "note": UNCHANGED},
    ]


def test_batch_frame_has_walle_columns(write_lines):
    seen: list[list[str]] = []

    @walle.batch_transform
    def peek(batch: Batch[Order]) -> pl.LazyFrame:
        seen.append(batch.frame.collect_schema().names())
        return batch.frame

    run(peek, rows(write_lines))
    assert seen == [
        ["id", "status", "note", "_walle_row", "_walle_op", "_walle_unchanged", "_walle_special"]
    ]


def test_batch_unchanged_column_is_a_null_plus_the_unchanged_list(write_lines):
    got: list[pl.DataFrame] = []

    @walle.batch_transform
    def peek(batch: Batch[Order]) -> pl.LazyFrame:
        got.append(batch.frame.collect())
        return batch.frame

    run(peek, rows(write_lines))
    frame = got[0]
    assert frame["_walle_unchanged"].to_list() == [[], ["note"], []]
    assert frame["_walle_op"].to_list() == ["insert", "update", "delete"]
    assert frame["_walle_row"].dtype == pl.UInt32


def test_batch_filter_drops_changes(write_lines):
    out = run(only_paid, rows(write_lines))
    assert [o.after for o in out] == [{"id": 2, "status": "paid", "note": UNCHANGED}]
    assert isinstance(out[0].change, Update)


def test_batch_fan_out_is_stable_by_row(write_lines):
    changes = load_changes(
        write_lines(
            line(key={"id": tv("int", 1)}, after={"id": tv("int", 1), "status": tv("text", "a")}),
            line(key={"id": tv("int", 2)}, after={"id": tv("int", 2), "status": tv("text", "b")}),
        )
    )
    out = run(duplicate, changes)
    assert [o.change.key["id"] for o in out] == [1, 1, 2, 2]


def test_batch_must_keep_the_lineage_column(write_lines):
    with pytest.raises(ValueError, match="_walle_row"):
        run(drops_lineage, rows(write_lines))


def test_batch_must_keep_the_unchanged_column(write_lines):
    @walle.batch_transform
    def drops(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.drop("_walle_unchanged")

    with pytest.raises(ValueError, match="_walle_unchanged"):
        run(drops, rows(write_lines))


def test_batch_function_must_return_a_lazyframe(write_lines):
    @walle.batch_transform
    def eager(batch: Batch[Order]) -> pl.LazyFrame:
        eager_frame: Any = batch.frame.collect()
        return eager_frame

    with pytest.raises(TypeError, match="LazyFrame"):
        run(eager, rows(write_lines))


@pytest.mark.parametrize("bad", [None, 7, -1])
def test_a_bad_row_index_is_a_clear_error(write_lines, bad):
    @walle.batch_transform
    def corrupt(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.with_columns(pl.lit(bad, dtype=pl.Int64).alias("_walle_row"))

    with pytest.raises(ValueError, match="_walle_row .* expected an input position in"):
        run(corrupt, rows(write_lines))


def test_writing_a_column_still_listed_as_unchanged_is_an_error(write_lines):
    @walle.batch_transform
    def fills(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.with_columns(pl.lit("filled").alias("note"))

    with pytest.raises(ValueError, match="column note is unchanged; drop it from _walle_unchanged"):
        run(fills, rows(write_lines))


def test_clearing_the_unchanged_list_lets_the_column_be_set(write_lines):
    @walle.batch_transform
    def fills(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.with_columns(
            pl.lit("filled").alias("note"),
            pl.lit([], dtype=pl.List(pl.String)).alias("_walle_unchanged"),
        )

    assert [o.after["note"] for o in run(fills, rows(write_lines)) if o.after] == ["filled"] * 2


def test_read_rows_carry_their_op(write_lines):
    got: list[Any] = []

    @walle.batch_transform
    def peek(batch: Batch[Order]) -> pl.LazyFrame:
        got.append(batch.frame.collect()["_walle_op"].to_list())
        return batch.frame

    changes = load_changes(write_lines(line(op="read", after={"id": tv("int", 1)})))
    run(peek, changes)
    assert got == [["read"]]


def test_frame_dtypes_per_value_kind_and_the_round_trip(write_lines):
    wire = {
        "i": tv("int", 1),
        "f": tv("float", 1.5),
        "b": tv("bool", True),
        "t": tv("text", "x"),
        "bytes": tv("bytes", "AAEC"),
        "dec": tv("decimal", "12.340"),
        "j": tv("json", {"a": [1, 2]}),
        "u": tv("uuid", "00000000-0000-0000-0000-000000000001"),
        "ts": tv("timestamp", 1_700_000_000_123_456),
        "tz": tv("timestamp_tz", 1_700_000_000_123_456),
        "d": tv("date", 19_675),
        "tm": tv("time", 3_723_000_004),
        "ttz": tv("time_tz", {"micros": 3_600_000_000, "offset_secs": 7200}),
        "arr": tv("array", [tv("int", 1), tv("null")]),
        "arr_dec": tv("array", [tv("decimal", "1.5")]),
        "never": tv("null"),
        "extra": tv("int", 5),
    }
    changes = load_changes(write_lines(line(after=wire)))
    schemas: list[Any] = []

    @walle.batch_transform
    def keep(batch: Batch[Wide]) -> pl.LazyFrame:
        schemas.append(batch.frame.collect_schema())
        return batch.frame

    [out] = run(keep, changes)
    schema = schemas[0]
    assert schema["i"] == pl.Int64
    assert schema["f"] == pl.Float64
    assert schema["b"] == pl.Boolean
    assert schema["t"] == pl.String
    assert schema["bytes"] == pl.Binary
    assert schema["dec"] == pl.Decimal(38, 3)
    assert schema["j"] == pl.String
    assert schema["u"] == pl.String
    assert schema["ts"] == pl.Datetime("us")
    assert schema["tz"] == pl.Datetime("us", "UTC")
    assert schema["d"] == pl.Date
    # 24:00:00 is a special (R24), so time is `pl.Time`.
    assert schema["tm"] == pl.Time
    assert schema["ttz"] == pl.Struct({"time": pl.Time, "offset_secs": pl.Int32})
    assert schema["_walle_special"] == pl.List(pl.Struct({"column": pl.String, "value": pl.String}))
    assert schema["arr"] == pl.List(pl.Int64)
    # An unconstrained numeric is its exact text (R28).
    assert schema["arr_dec"] == pl.List(pl.String)
    # A typed column null in every row still has its typed dtype (R28).
    assert schema["never"] == pl.String
    # A column the stubs do not name is the wire fallback: its typed value's JSON.
    assert schema["extra"] == pl.String
    # Every value comes back as the Python value it went in as.
    assert isinstance(changes[0], Insert)
    assert out.after == changes[0].after
    assert out.after is not None
    assert out.after["u"] == UUID("00000000-0000-0000-0000-000000000001")
    assert out.after["ttz"] == time(1, tzinfo=timezone(timedelta(seconds=7200)))
    assert out.after["tz"] == datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=UTC)
    assert out.after["d"] == date(2023, 11, 14)
    assert out.after["dec"] == Decimal("12.340")
    assert out.after["j"] == {"a": [1, 2]}
    assert out.after["extra"] == 5
    assert out.after["arr_dec"] == [Decimal("1.5")]


def test_end_of_day_round_trips_through_a_frame(write_lines):
    changes = load_changes(
        write_lines(
            line(
                after={
                    "id": tv("int", 1),
                    "t": tv("time", 86_400_000_000),
                    "tz": tv("time_tz", {"micros": 86_400_000_000, "offset_secs": 7200}),
                }
            ),
            line(
                after={
                    "id": tv("int", 2),
                    "t": tv("time", 3_600_000_000),
                    "tz": tv("time_tz", {"micros": 0, "offset_secs": 0}),
                }
            ),
        )
    )
    frames: list[pl.DataFrame] = []

    @walle.batch_transform
    def keep(batch: Batch[Timed]) -> pl.LazyFrame:
        frames.append(batch.frame.collect())
        return batch.frame

    with pytest.raises(
        ValueError,
        match="^keep: column t holds 24:00, column tz holds 24:00; "
        "use a per-change function or set specials: allow$",
    ):
        run(keep, changes)
    outs = run(keep, changes, specials="allow")
    frame = frames[0]
    assert frame.schema["t"] == pl.Time
    # A special cell is a null listed in `_walle_special` (R24).
    assert frame["t"].to_list() == [None, time(1)]
    assert frame["_walle_special"].to_list() == [
        [{"column": "t", "value": "end_of_day"}, {"column": "tz", "value": "end_of_day+02:00:00"}],
        [],
    ]
    assert [o.after for o in outs] == [c.after for c in changes if not isinstance(c, Delete)]
    assert outs[0].after is not None
    assert outs[0].after["t"] == walle.END_OF_DAY
    assert outs[0].after["tz"] == walle.EndOfDay(timedelta(hours=2))


def test_infinity_and_extremes_round_trip_through_a_frame(write_lines):
    extremes = [
        ("infinity", "infinity", "infinity"),
        ("-infinity", "-infinity", "-infinity"),
        (253_402_300_799_999_999, 253_402_300_799_999_999, 2_932_896),
        (-62_135_596_800_000_000, -62_135_596_800_000_000, -719_162),
    ]
    changes = load_changes(
        write_lines(
            *(
                line(
                    after={
                        "id": tv("int", i),
                        "ts": tv("timestamp", ts),
                        "tz": tv("timestamp_tz", tz),
                        "d": tv("date", d),
                    }
                )
                for i, (ts, tz, d) in enumerate(extremes)
            )
        )
    )
    schemas: list[Any] = []

    @walle.batch_transform
    def keep(batch: Batch[Extremes]) -> pl.LazyFrame:
        schemas.append(batch.frame.collect_schema())
        return batch.frame

    outs = run(keep, changes, specials="allow")
    assert schemas[0]["ts"] == pl.Datetime("us")
    assert schemas[0]["tz"] == pl.Datetime("us", "UTC")
    assert schemas[0]["d"] == pl.Date
    assert [o.after for o in outs] == [c.after for c in changes if not isinstance(c, Delete)]
    first = outs[0].after
    assert first is not None
    assert first["ts"] is walle.INFINITY and first["d"] is walle.INFINITY
    third = outs[2].after
    assert third is not None
    assert third["ts"] == datetime.max and third["d"] == date.max


def test_json_null_round_trips_through_a_frame(write_lines):
    changes = load_changes(
        write_lines(
            line(after={"id": tv("int", 1), "j": tv("json", {"a": None})}),
            line(after={"id": tv("int", 2), "j": tv("json", None)}),
            line(after={"id": tv("int", 3), "j": tv("null")}),
        )
    )

    @walle.batch_transform
    def keep(batch: Batch[Any]) -> pl.LazyFrame:
        return batch.frame

    outs = run(keep, changes)
    assert [o.after["j"] for o in outs if o.after is not None] == [{"a": None}, walle.JSON_NULL, None]


STRING_SOURCE = """
from __future__ import annotations

import walle
from walle import Insert, Out, Update

@walle.transform
def f(change: Insert[Order, OrderKey] | Update[OrderUpdate, OrderKey, OrderKey]) -> list[Out]:
    return [Out.of(change)]

@walle.transform
def g(change: "Insert[Order, OrderKey]") -> list[Out]:
    return [Out.of(change)]

@walle.transform
def h(change: Missing) -> list[Out]:
    return [Out.of(change)]
"""


def test_string_annotations_are_resolved_through_the_module_globals(write_lines):
    namespace: dict[str, Any] = {"__name__": "user_module"}
    exec(compile(STRING_SOURCE, "<user>", "exec", flags=0, dont_inherit=True), namespace)
    changes = rows(write_lines)
    assert [type(o.change) for o in run(namespace["f"], changes)] == [Insert, Update]
    assert [type(o.change) for o in run(namespace["g"], changes)] == [Insert]
    with pytest.raises(TypeError, match="not a change class"):
        run(namespace["h"], changes)


def test_a_null_unchanged_list_is_an_error_not_an_empty_list(write_lines):
    @walle.batch_transform
    def nulls(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.with_columns(pl.lit(None, dtype=pl.List(pl.String)).alias("_walle_unchanged"))

    with pytest.raises(ValueError, match="_walle_unchanged None"):
        run(nulls, rows(write_lines))


def test_unchanged_has_no_truth_value():
    with pytest.raises(TypeError, match="UNCHANGED has no truth value; test it with `is UNCHANGED`"):
        bool(UNCHANGED)
    with pytest.raises(TypeError, match="no truth value"):
        if {"bio": UNCHANGED}["bio"]:
            pass
    assert UNCHANGED is walle.UNCHANGED


def _specials(write_lines: Any) -> list[Any]:
    return load_changes(
        write_lines(
            line(after={"id": tv("int", 1), "d": tv("date", "infinity"), "n": tv("decimal", "NaN")}),
            line(after={"id": tv("int", 2), "d": tv("date", 0), "n": tv("decimal", "1.50")}),
        )
    )


def test_a_special_cell_must_stay_null(write_lines):
    @walle.batch_transform
    def writes(batch: Batch[Specials]) -> pl.LazyFrame:
        return batch.frame.with_columns(pl.lit(date(2000, 1, 1)).alias("d"))

    with pytest.raises(ValueError, match="column d held ±infinity; replace it only after"):
        run(writes, _specials(write_lines), specials="allow")


def test_a_dropped_special_entry_fails(write_lines):
    @walle.batch_transform
    def drops(batch: Batch[Specials]) -> pl.LazyFrame:
        return batch.frame.with_columns(
            pl.col("_walle_special").list.filter(pl.element().struct.field("column") != "d")
        )

    with pytest.raises(ValueError, match="column d held ±infinity, and its _walle_special entry is gone"):
        run(drops, _specials(write_lines), specials="allow")


def test_clear_special_lets_the_function_set_the_cell(write_lines):
    @walle.batch_transform
    def sets(batch: Batch[Specials]) -> pl.LazyFrame:
        frame = walle.batch.clear_special(batch.frame, "d")
        return frame.with_columns(pl.col("d").fill_null(date(2000, 1, 1)))

    outs = run(sets, _specials(write_lines), specials="allow")
    assert [o.after["d"] for o in outs if o.after] == [date(2000, 1, 1), date(1970, 1, 1)]
    # The NaN numeric was not cleared: it is restored, and the other row keeps its scale.
    assert [str(o.after["n"]) for o in outs if o.after] == ["NaN", "1.50"]


def test_a_batch_function_cannot_change_the_op(write_lines):
    @walle.batch_transform
    def changes_op(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.with_columns(pl.lit("delete").alias("_walle_op"))

    with pytest.raises(ValueError, match="_walle_op changed from insert to delete"):
        run(changes_op, rows(write_lines))


def test_batch_must_keep_the_special_column(write_lines):
    @walle.batch_transform
    def drops(batch: Batch[Order]) -> pl.LazyFrame:
        return batch.frame.drop("_walle_special")

    with pytest.raises(ValueError, match="_walle_special"):
        run(drops, rows(write_lines))


def test_a_typed_column_null_everywhere_keeps_its_dtype(write_lines):
    """R28: frame dtypes come from `Batch[T]`, never from the batch's values."""
    schemas: list[Any] = []

    @walle.batch_transform
    def peek(batch: Batch[Order]) -> pl.LazyFrame:
        schemas.append(batch.frame.collect_schema())
        return batch.frame

    changes = load_changes(
        write_lines(
            line(after={"id": tv("int", 1), "status": tv("text", "a"), "note": tv("null")}),
            line(after={"id": tv("int", 2), "status": tv("text", "b"), "note": tv("null")}),
        )
    )
    run(peek, changes)
    assert schemas[0]["note"] == pl.String
    assert schemas[0]["id"] == pl.Int64


def test_the_same_row_gets_the_same_frame_whatever_its_batch_mates(write_lines):
    seen: list[Any] = []

    @walle.batch_transform
    def peek(batch: Batch[Wide]) -> pl.LazyFrame:
        seen.append(batch.frame.collect_schema())
        return batch.frame

    row = {"i": tv("int", 1), "dec": tv("decimal", "1.500"), "arr_dec": tv("array", [tv("decimal", "2.5")])}
    wide = {"i": tv("int", 2), "dec": tv("decimal", "123.000"), "arr_dec": tv("array", [tv("decimal", "0.000001")])}
    nulls = {"i": tv("int", 3), "dec": tv("null"), "arr_dec": tv("null")}
    alone = run(peek, load_changes(write_lines(line(after=row))))
    with_wide = run(peek, load_changes(write_lines(line(after=row), line(after=wide))))
    with_nulls = run(peek, load_changes(write_lines(line(after=row), line(after=nulls))))
    assert seen[0] == seen[1] == seen[2]
    assert alone[0].after == with_wide[0].after == with_nulls[0].after


def test_a_delete_passes_whatever_its_before_holds(write_lines):
    @walle.batch_transform
    def keep(batch: Batch[Specials]) -> pl.LazyFrame:
        return batch.frame

    changes = load_changes(
        write_lines(
            line(op="delete", before={"id": tv("int", 1), "d": tv("date", "infinity"), "n": tv("text", "x")})
        )
    )
    [out] = run(keep, changes)
    assert isinstance(out.change, Delete)
