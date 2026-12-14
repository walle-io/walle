"""A small harness to test walle functions with plain pytest.

`load_changes` reads changes from a JSON Lines file in the payload v1 shape (what the stdout and
webhook sinks write), and `run` applies a decorated function to them the way walle does.
"""

import annotationlib
import base64
import builtins
import inspect
import json
import sys
import types
import typing
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from os import PathLike
from typing import Any, Literal
from uuid import UUID

import polars as pl

from walle.batch import (
    CLEARED,
    OP_COLUMN,
    ROW_COLUMN,
    SPECIAL_COLUMN,
    UNCHANGED_COLUMN,
    Batch,
)
from walle.changes import Change, Delete, Insert, Read, Update
from walle.decorators import kind_of
from walle.out import Out
from walle.values import (
    INFINITY,
    JSON_NULL,
    UNCHANGED,
    EndOfDay,
    Infinity,
    Json,
    JsonNull,
    JsonValue,
    Unchanged,
    from_wire,
)

__all__ = ["load_changes", "run"]

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_CHANGE_CLASSES = (Insert, Read, Update, Delete)


def load_changes(path: str | PathLike[str]) -> list[Change]:
    """Reads the changes of a payload v1 JSON Lines file, in file order.

    Typed values become Python values. An update's columns that its `changed` list leaves out
    are `walle.UNCHANGED` in `after`: they are unchanged TOAST columns, not nulls. `insert`, `read`, `update`
    and `delete` lines are supported (others raise `ValueError`); blank lines are skipped, and
    `enriched` is ignored. Every error names its line.
    """
    changes: list[Change] = []
    with open(path, encoding="utf-8") as lines:
        for number, text in enumerate(lines, start=1):
            if not text.strip():
                continue
            try:
                payload = json.loads(text)
                if not isinstance(payload, dict):
                    raise ValueError("not a JSON object")
                changes.append(_parse(payload))
            except KeyError as error:
                raise ValueError(f"line {number}: missing field {error}") from error
            except (ValueError, TypeError, AttributeError) as error:
                raise ValueError(f"line {number}: {error}") from error
    return changes


def _parse(payload: Mapping[str, Any]) -> Change:
    op = payload["op"]
    if op not in ("insert", "read", "update", "delete"):
        raise ValueError(f"unsupported op {op!r}")
    common: dict[str, Any] = {
        "table": payload["table"],
        "namespace": payload["namespace"],
        "key": _row(payload["key"]),
        "commit_ts": _commit_ts(payload.get("txn")),
        "output_index": payload.get("output_index", 0),
    }
    before = None if payload.get("before") is None else _row(payload["before"])
    if op == "delete":
        return Delete(before=before, **common)
    row = _row(payload["after"])
    changed = payload.get("changed")
    if changed is not None:
        # `changed` is only set on a partial update: the columns it leaves out were not sent.
        row = {name: value if name in changed else UNCHANGED for name, value in row.items()}
    if op == "insert":
        return Insert(after=row, **common)
    if op == "read":
        return Read(after=row, **common)
    return Update(after=row, before=before, **common)


def _row(wire: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    return {name: from_wire(value) for name, value in wire.items()}


def _commit_ts(txn: Mapping[str, Any] | None) -> datetime | None:
    if txn is None:
        return None
    micros = txn["commit_ts"]
    if isinstance(micros, bool) or not isinstance(micros, int):
        raise ValueError(f"invalid commit_ts {micros!r}")
    try:
        return _EPOCH + timedelta(microseconds=micros)
    except (OverflowError, ArithmeticError) as error:
        raise ValueError(f"commit_ts {micros!r} is out of range for Python") from error


def run(
    fn: Any,
    changes: Sequence[Change],
    *,
    table: str | None = None,
    specials: Literal["reject", "allow"] = "reject",
) -> list[Out]:
    """Applies a decorated function to `changes` and returns its outputs, in order.

    Without `table`, `run` does no table selection: the function sees every change of the right
    class, so pass it the changes of the one table it handles. With `table` (the table's name), only
    that table's changes reach the function, as in walle.

    A `@walle.transform` function is called once per change whose class its parameter's type names
    (resolved through type aliases, so the generated `OrderChange` works), and each item of its
    result must be an `Out`. A `@walle.batch_transform` function is called once with all the
    selected changes as one `Batch`. The frame has the columns of every row (an insert's, read's or
    update's `after`, a delete's `before` or key) with walle's batch frame dtypes, plus
    `_walle_row`, `_walle_op`, `_walle_unchanged` and `_walle_special`. The frame it returns must
    keep all four, and `_walle_op` unchanged; rows come back as `Out`s ordered stably by `_walle_row`. A delete
    passes through as a delete. Setting a column still listed in `_walle_unchanged` is an error.
    The frame's dtypes come from `Batch[T]`: the generated stubs' `__walle_frames__` gives them
    exactly as walle builds them. Without it (a hand-written TypedDict), they come from
    `T`'s annotations where one names a single frame type, and a column they do not name takes the
    wire fallback (its payload v1 typed value's JSON). The frame's columns are then `T`'s plus any
    the rows hold, where walle takes them from the table's schema.
    `specials` is the function's walle setting: under `"reject"` (walle's default) a change holding
    ±infinity, numeric NaN or time 24:00:00 raises `ValueError` with walle's message; under
    `"allow"` such cells are nulls listed in `_walle_special` and restored on return.

    A parameter type that is not made of the SDK's change classes (or `Batch`) raises `TypeError`,
    as loading it into walle would.
    """
    selected = [c for c in changes if table is None or c.table == table]
    match kind_of(fn):
        case "transform":
            return _run_each(fn, selected)
        case "batch":
            return _run_batch(fn, selected, specials == "allow")
    raise TypeError(
        f"{getattr(fn, '__qualname__', fn)!r} is not decorated with "
        "@walle.transform or @walle.batch_transform"
    )


def _parameter_annotation(fn: Any) -> Any:
    parameters = list(
        inspect.signature(fn, annotation_format=annotationlib.Format.FORWARDREF).parameters
    )
    if len(parameters) != 1:
        raise TypeError(f"{fn.__qualname__} must take exactly one parameter")
    # FORWARDREF only keeps names that are not defined (such as a table type that is not generated
    # yet) from failing here; the classes around them are still read.
    annotations = annotationlib.get_annotations(fn, format=annotationlib.Format.FORWARDREF)
    if parameters[0] not in annotations:
        raise TypeError(f"{fn.__qualname__}: parameter {parameters[0]!r} must be annotated")
    return annotations[parameters[0]]


def _unalias(annotation: Any) -> Any:
    while True:
        if isinstance(annotation, typing.TypeAliasType):
            annotation = annotation.__value__
        elif isinstance(typing.get_origin(annotation), typing.TypeAliasType):
            annotation = typing.get_origin(annotation).__value__
        else:
            return annotation


class _Names(Mapping[str, Any]):
    """Name lookup for a string annotation: the function's module globals, then the builtins. A
    name defined in neither (a generated table type) becomes a `ForwardRef`, as a deferred
    annotation would leave it."""

    def __init__(self, fn: Any) -> None:
        self.globals: dict[str, Any] = getattr(fn, "__globals__", {})

    def __getitem__(self, name: str) -> Any:
        if name in self.globals:
            return self.globals[name]
        if hasattr(builtins, name):
            return getattr(builtins, name)
        return typing.ForwardRef(name)

    def __iter__(self) -> Iterator[str]:
        return iter(self.globals)

    def __len__(self) -> int:
        return len(self.globals)


def _evaluate(fn: Any, source: str) -> Any:
    """Resolves a string annotation (quoted, or deferred by `from __future__ import annotations`)."""
    try:
        return eval(source, fn.__globals__, _Names(fn))  # noqa: S307
    except SyntaxError as error:
        raise TypeError(f"{fn.__qualname__}: cannot read the annotation {source!r}") from error


def _change_classes(fn: Any) -> tuple[type, ...]:
    classes: list[type] = []

    def expand(annotation: Any) -> None:
        if isinstance(annotation, typing.ForwardRef):
            annotation = annotation.__forward_arg__
        for _ in range(3):  # a quoted annotation under `from __future__ import annotations`
            if isinstance(annotation, str):
                annotation = _evaluate(fn, annotation)
        annotation = _unalias(annotation)
        origin = typing.get_origin(annotation)
        if origin in (typing.Union, types.UnionType):
            for member in typing.get_args(annotation):
                expand(member)
            return
        cls = origin or annotation
        if cls not in _CHANGE_CLASSES:
            raise TypeError(
                f"{fn.__qualname__}: {annotation!r} is not a change class "
                "(Insert, Read, Update or Delete, or a union of them)"
            )
        classes.append(cls)

    try:
        expand(_parameter_annotation(fn))
    except NameError as error:
        raise TypeError(f"{fn.__qualname__}: cannot resolve the parameter type: {error}") from error
    return tuple(classes)


def _run_each(fn: Any, changes: Sequence[Change]) -> list[Out]:
    classes = _change_classes(fn)
    outputs: list[Out] = []
    for change in changes:
        if not isinstance(change, classes):
            continue
        for item in fn(change):
            if not isinstance(item, Out):
                raise TypeError(
                    f"{fn.__qualname__} must return a list of walle.Out, got {type(item).__name__}"
                )
            outputs.append(item)
    return outputs


@dataclass(frozen=True)
class _Kind:
    """A column's frame type: its dtype, the Python values it takes, and the
    conversions between values and cells."""

    spec: str
    dtype: pl.DataType
    accepts: Callable[[Any], bool]
    to_cell: Callable[[Any], Any] = lambda v: v
    from_cell: Callable[[Any], Any] = lambda v: v


def _json_cell(value: Any) -> str:
    return "null" if value is JSON_NULL else json.dumps(value)


def _json_value(cell: str) -> Any:
    value = json.loads(cell)
    return JSON_NULL if value is None else value


def _offset_text(offset: timedelta) -> str:
    seconds = int(offset.total_seconds())
    sign = "-" if seconds < 0 else "+"
    seconds = abs(seconds)
    return f"{sign}{seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02}"


_SPECIAL_SPECS = ("timestamp", "timestamp_tz", "date", "time", "time_tz", "decimal_text")


def _special(spec: str, value: Any) -> tuple[str, str] | None:
    """A value of a column of frame type `spec` that a frame cannot carry as a cell: how
    messages name it, and its `_walle_special` value."""
    if spec not in _SPECIAL_SPECS and not spec.startswith("decimal:"):
        return None
    match value:
        case Infinity():
            return ("±infinity", "infinity" if value is INFINITY else "-infinity")
        case EndOfDay():
            if value.utcoffset is None:
                return ("24:00", "end_of_day")
            return ("24:00", "end_of_day" + _offset_text(value.utcoffset))
        case Decimal() if value.is_nan():
            return ("NaN", "nan")
        case Decimal() if value.is_infinite():
            return ("±infinity", "-infinity" if value.is_signed() else "infinity")
    return None


def _time_tz_cell(value: time) -> dict[str, Any]:
    offset = value.utcoffset()
    assert offset is not None
    return {"time": value.replace(tzinfo=None), "offset_secs": int(offset.total_seconds())}


def _time_tz_value(cell: Mapping[str, Any]) -> time:
    return cell["time"].replace(tzinfo=timezone(timedelta(seconds=cell["offset_secs"])))


_MAX_DIGITS = 38
_DAY_MICROS = 86_400_000_000


def _micros(value: time) -> int:
    return ((value.hour * 60 + value.minute) * 60 + value.second) * 1_000_000 + value.microsecond


def _to_wire(value: Any) -> dict[str, Any]:
    """A Python value as its payload v1 typed value (the inverse of `from_wire`)."""
    match value:
        case None:
            return {"t": "null"}
        case bool():
            return {"t": "bool", "v": value}
        case int():
            return {"t": "int", "v": value}
        case float():
            if value != value:
                return {"t": "float", "v": "NaN"}
            if value in (float("inf"), float("-inf")):
                return {"t": "float", "v": "Infinity" if value > 0 else "-Infinity"}
            return {"t": "float", "v": value}
        case Decimal():
            if value.is_nan():
                return {"t": "decimal", "v": "NaN"}
            if value.is_infinite():
                return {"t": "decimal", "v": "-Infinity" if value.is_signed() else "Infinity"}
            return {"t": "decimal", "v": format(value, "f")}
        case str():
            return {"t": "text", "v": value}
        case bytes():
            return {"t": "bytes", "v": base64.b64encode(value).decode()}
        case datetime():
            if value.tzinfo is None:
                return {"t": "timestamp", "v": (value - _NAIVE_EPOCH) // _MICRO}
            return {"t": "timestamp_tz", "v": (value - _EPOCH) // _MICRO}
        case date():
            return {"t": "date", "v": (value - _EPOCH_DATE).days}
        case time():
            offset = value.utcoffset()
            if offset is None:
                return {"t": "time", "v": _micros(value)}
            return {
                "t": "time_tz",
                "v": {"micros": _micros(value), "offset_secs": int(offset.total_seconds())},
            }
        case EndOfDay():
            if value.utcoffset is None:
                return {"t": "time", "v": _DAY_MICROS}
            seconds = int(value.utcoffset.total_seconds())
            return {"t": "time_tz", "v": {"micros": _DAY_MICROS, "offset_secs": seconds}}
        case Infinity():
            return {"t": "timestamp", "v": "infinity" if value is INFINITY else "-infinity"}
        case UUID():
            return {"t": "uuid", "v": str(value)}
        case JsonNull():
            return {"t": "json", "v": None}
        case dict():
            return {"t": "json", "v": value}
        case list():
            return {"t": "array", "v": [_to_wire(item) for item in value]}
    raise ValueError(f"cannot put a {type(value).__name__} in a frame")


def _wire_cell(value: Any) -> str:
    return json.dumps(_to_wire(value), separators=(",", ":"), ensure_ascii=False)


_NAIVE_EPOCH = datetime(1970, 1, 1)
_EPOCH_DATE = date(1970, 1, 1)
_MICRO = timedelta(microseconds=1)


def _is_datetime(utc: bool) -> Callable[[Any], bool]:
    return lambda v: isinstance(v, datetime) and (v.tzinfo is not None) == utc


def _is_time(aware: bool) -> Callable[[Any], bool]:
    return lambda v: (
        isinstance(v, time) and (v.tzinfo is not None) == aware
    ) or (isinstance(v, EndOfDay) and (v.utcoffset is not None) == aware)


def _decimal_fits(scale: int) -> Callable[[Any], bool]:
    def fits(value: Any) -> bool:
        if not isinstance(value, Decimal) or not value.is_finite():
            return isinstance(value, Decimal)
        exponent = value.as_tuple().exponent
        assert isinstance(exponent, int)
        digits = len(value.as_tuple().digits) + min(exponent, 0)
        return -exponent <= scale and max(digits, 0) + scale <= _MAX_DIGITS

    return fits


def _kind(spec: str) -> _Kind:
    """The frame type named `spec` in the generated stubs' `__walle_frames__`: exactly the
    names walle's `FrameType::spec` writes. An unknown name raises `ValueError`."""
    if spec.startswith("list:"):
        inner = _kind(spec.removeprefix("list:"))
        return _Kind(
            spec,
            pl.List(inner.dtype),
            lambda v: isinstance(v, list)
            and all(x is None or (not isinstance(x, list) and inner.accepts(x)) for x in v),
            lambda v: [None if x is None else inner.to_cell(x) for x in v],
            lambda v: [None if x is None else inner.from_cell(x) for x in v],
        )
    if spec.startswith("decimal:"):
        scale = int(spec.removeprefix("decimal:"))
        return _Kind(spec, pl.Decimal(_MAX_DIGITS, scale), _decimal_fits(scale))
    match spec:
        case "bool":
            return _Kind(spec, pl.Boolean(), lambda v: isinstance(v, bool))
        case "int":
            return _Kind(spec, pl.Int64(), lambda v: isinstance(v, int) and not isinstance(v, bool))
        case "float":
            return _Kind(spec, pl.Float64(), lambda v: isinstance(v, float), float)
        case "decimal_text":
            return _Kind(
                spec,
                pl.String(),
                lambda v: isinstance(v, Decimal),
                lambda v: format(v, "f"),
                Decimal,
            )
        case "text":
            return _Kind(spec, pl.String(), lambda v: isinstance(v, str))
        case "bytes":
            return _Kind(spec, pl.Binary(), lambda v: isinstance(v, bytes))
        case "json":
            return _Kind(
                spec,
                pl.String(),
                lambda v: v is JSON_NULL or isinstance(v, dict | list | str | int | float | bool),
                _json_cell,
                _json_value,
            )
        case "uuid":
            return _Kind(spec, pl.String(), lambda v: isinstance(v, UUID), str, UUID)
        case "timestamp":
            return _Kind(spec, pl.Datetime("us"), _is_datetime(False))
        case "timestamp_tz":
            return _Kind(spec, pl.Datetime("us", "UTC"), _is_datetime(True))
        case "date":
            return _Kind(
                spec, pl.Date(), lambda v: isinstance(v, date) and not isinstance(v, datetime)
            )
        case "time":
            return _Kind(spec, pl.Time(), _is_time(False))
        case "time_tz":
            dtype = pl.Struct({"time": pl.Time(), "offset_secs": pl.Int32()})
            return _Kind(spec, dtype, _is_time(True), _time_tz_cell, _time_tz_value)
        case "wire":
            return _Kind(
                spec, pl.String(), lambda _: True, _wire_cell, lambda cell: from_wire(json.loads(cell))
            )
    # Never a silent fallback: stubs newer than this SDK must fail loudly, not test another layout.
    raise ValueError(f"unknown batch frame type {spec!r} (are the stubs newer than walle-sdk?)")


_PLAIN = {
    bool: "bool",
    int: "int",
    float: "float",
    str: "text",
    bytes: "bytes",
    UUID: "uuid",
    date: "date",
    Decimal: "decimal_text",
}
"""Annotations that name one frame type unambiguously, for a TypedDict without stubs metadata.
`datetime` and `time` do not (with or without a time zone), so they take the wire fallback."""


def _spec_of(annotation: Any) -> str:
    """A frame type from a hand-written TypedDict's annotation; `wire` when it does not tell."""
    members = (
        typing.get_args(annotation)
        if typing.get_origin(annotation) in (typing.Union, types.UnionType)
        else (annotation,)
    )
    markers = (type(None), Unchanged, Infinity, EndOfDay, JsonNull)
    kept = [m for m in members if m not in markers]
    if any(m is Json or m is JsonValue for m in kept) or (not kept and JsonNull in members):
        return "json"
    if len(kept) != 1:
        return "wire"
    [member] = kept
    if typing.get_origin(member) is list:
        [element] = typing.get_args(member) or (Any,)
        inner = _spec_of(element)
        return "wire" if inner == "wire" or inner.startswith("list:") else f"list:{inner}"
    return _PLAIN.get(member, "wire")


def _frame_specs(fn: Any) -> dict[str, str]:
    """The frame types of the table `fn`'s `Batch[T]` names: the generated stubs'
    `__walle_frames__` (exactly walle's), else from `T`'s annotations. A column neither names
    takes the wire fallback, as walle gives a column with no type."""
    annotation = _unalias(_parameter_annotation(fn))
    args = typing.get_args(annotation)
    if not args:
        return {}
    row = args[0]
    for _ in range(3):
        if isinstance(row, typing.ForwardRef):
            row = row.__forward_arg__
        if isinstance(row, str):
            row = _evaluate(fn, row)
    if not typing.is_typeddict(row):
        return {}
    module = sys.modules.get(getattr(row, "__module__", ""))
    frames = getattr(module, "__walle_frames__", None)
    if isinstance(frames, Mapping) and row.__name__ in frames:
        return dict(frames[row.__name__])
    hints = annotationlib.get_annotations(row, format=annotationlib.Format.FORWARDREF)
    return {name: _spec_of(hint) for name, hint in hints.items()}


def _frame_row(change: Change) -> dict[str, Any]:
    if isinstance(change, Delete):
        return dict(change.before if change.before is not None else change.key)
    return dict(change.after)


@dataclass(frozen=True)
class _Frame:
    frame: pl.LazyFrame
    kinds: dict[str, _Kind]
    rows: list[dict[str, Any]]
    """Per input, its row as it went in (unchanged and special cells included)."""
    specials: list[dict[str, tuple[str, str]]]
    """Per input, its special cells: column to (description, `_walle_special` value)."""


def _frame(fn: Any, changes: Sequence[Change], allow: bool) -> _Frame:
    rows = [_frame_row(change) for change in changes]
    specs = _frame_specs(fn)
    columns = list(dict.fromkeys([*specs, *(name for row in rows for name in row)]))
    kinds = {name: _kind(specs.get(name, "wire")) for name in columns}
    specials: list[dict[str, tuple[str, str]]] = []
    cells: list[dict[str, Any]] = []
    for change, row in zip(changes, rows, strict=True):
        delete = isinstance(change, Delete)
        held: dict[str, tuple[str, str]] = {}
        cell: dict[str, Any] = {}
        for name in columns:
            value = row.get(name)
            if value is None or value is UNCHANGED:
                cell[name] = None
                continue
            kind = kinds[name]
            special = _special(kind.spec, value)
            if special is not None or not kind.accepts(value):
                # A delete passes through untouched: a value its frame cannot hold is a null.
                if delete:
                    cell[name] = None
                    continue
                if special is None:
                    raise ValueError(
                        f"column {name}: a {type(value).__name__} value cannot go in its "
                        f"{kind.spec} frame column"
                    )
                held[name] = special
                cell[name] = None
                continue
            cell[name] = kind.to_cell(value)
        if held and not allow:
            columns_held = ", ".join(f"column {n} holds {what}" for n, (what, _) in held.items())
            raise ValueError(
                f"{fn.__name__}: {columns_held}; use a per-change function or set specials: allow"
            )
        specials.append(held)
        cells.append(cell)
    unchanged = [[n for n, v in row.items() if v is UNCHANGED] for row in rows]
    series = [
        pl.Series(name, [cell[name] for cell in cells], dtype=kinds[name].dtype)
        for name in columns
    ]
    ops = [type(change).__name__.lower() for change in changes]
    series += [
        pl.Series(ROW_COLUMN, range(len(rows)), dtype=pl.UInt32),
        pl.Series(OP_COLUMN, ops, dtype=pl.String),
        pl.Series(UNCHANGED_COLUMN, unchanged, dtype=pl.List(pl.String)),
        pl.Series(
            SPECIAL_COLUMN,
            [[{"column": n, "value": text} for n, (_, text) in held.items()] for held in specials],
            dtype=pl.List(pl.Struct({"column": pl.String(), "value": pl.String()})),
        ),
    ]
    return _Frame(pl.DataFrame(series).lazy(), kinds, rows, specials)


def _check_batch_parameter(fn: Any) -> None:
    annotation = _unalias(_parameter_annotation(fn))
    if (typing.get_origin(annotation) or annotation) is not Batch:
        raise TypeError(f"{fn.__qualname__}: the parameter must be a walle.Batch[...], got {annotation!r}")


def _run_batch(fn: Any, changes: Sequence[Change], allow: bool) -> list[Out]:
    try:
        _check_batch_parameter(fn)
    except NameError as error:
        raise TypeError(f"{fn.__qualname__}: cannot resolve the parameter type: {error}") from error
    if not changes:
        return []
    framed = _frame(fn, changes, allow)
    result = fn(Batch(framed.frame))
    if not isinstance(result, pl.LazyFrame):
        raise TypeError(
            f"{fn.__qualname__} must return a polars.LazyFrame, got {type(result).__name__}"
        )
    out = result.collect()
    for required in (ROW_COLUMN, OP_COLUMN, UNCHANGED_COLUMN, SPECIAL_COLUMN):
        if required not in out.columns:
            raise ValueError(f"{fn.__qualname__} dropped the {required} column")
    outputs: list[tuple[int, Out]] = []
    for position, row in enumerate(out.to_dicts()):
        index = row.pop(ROW_COLUMN)
        if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index < len(changes):
            raise ValueError(
                f"output row {position} has {ROW_COLUMN} {index!r}, "
                f"expected an input position in [0, {len(changes)})"
            )
        change = changes[index]
        op = row.pop(OP_COLUMN)
        if op != type(change).__name__.lower():
            raise ValueError(
                f"{OP_COLUMN} changed from {type(change).__name__.lower()} to {op}; "
                "a batch function cannot change the op"
            )
        unchanged = row.pop(UNCHANGED_COLUMN)
        if not isinstance(unchanged, list):
            raise ValueError(
                f"output row {position} has {UNCHANGED_COLUMN} {unchanged!r}; "
                "it must stay a list (a null would turn unchanged columns into nulls)"
            )
        entries = row.pop(SPECIAL_COLUMN)
        if not isinstance(entries, list):
            raise ValueError(f"output row {position}: {SPECIAL_COLUMN} must stay a list")
        if isinstance(change, Delete):
            outputs.append((index, Out.of(change)))
            continue
        held = framed.specials[index]
        listed = {entry["column"]: entry["value"] for entry in entries}
        for name, value in listed.items():
            if name not in held or value not in (held[name][1], CLEARED):
                raise ValueError(f"column {name}: {SPECIAL_COLUMN} lists a value its input did not hold")
        after: dict[str, Any] = {}
        for name, value in row.items():
            if name in unchanged:
                if value is not None:
                    raise ValueError(
                        f"column {name} is unchanged; drop it from {UNCHANGED_COLUMN} to set it"
                    )
                after[name] = UNCHANGED
                continue
            if name in held and listed.get(name) != CLEARED:
                what, text = held[name]
                if name not in listed:
                    raise ValueError(
                        f"column {name} held {what}, and its {SPECIAL_COLUMN} entry is gone; "
                        "replace it only through walle.batch.clear_special"
                    )
                if value is not None:
                    raise ValueError(
                        f"column {name} held {what}; replace it only after "
                        f'walle.batch.clear_special(frame, "{name}")'
                    )
                after[name] = framed.rows[index][name]
                continue
            kind = framed.kinds.get(name)
            was = framed.rows[index].get(name)
            if kind is not None and value is not None:
                if kind.spec == "wire" and was is not None and value == _wire_cell(was):
                    value = was
                else:
                    try:
                        value = kind.from_cell(value)
                    except (TypeError, ValueError) as error:
                        raise ValueError(
                            f"column {name}: cannot read {value!r} back ({error})"
                        ) from error
            # A decimal equal to the input's keeps the input's scale, as walle does.
            if isinstance(value, Decimal) and isinstance(was, Decimal) and value == was:
                value = was
            after[name] = value
        outputs.append((index, Out.of(change, after=after)))
    outputs.sort(key=lambda pair: pair[0])
    return [item for _, item in outputs]
