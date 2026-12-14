"""The value mapping between walle's typed values and Python.

A function sees column values as plain Python objects:

| walle value      | Python                                              |
|------------------|-----------------------------------------------------|
| null             | `None`                                              |
| bool, int, float | `bool`, `int`, `float`                              |
| decimal          | `decimal.Decimal`                                   |
| text             | `str`                                               |
| bytes            | `bytes`                                             |
| json             | `dict`, `list`, `str`, `int`, `float`, `bool`, None |
|                  | (a top-level JSON `null` is `JSON_NULL`)            |
| timestamp        | naive `datetime`                                    |
| timestamp_tz     | aware `datetime` in UTC                             |
| date             | `date`                                              |
| time             | naive `time`, or `END_OF_DAY` for 24:00:00          |
| time_tz          | aware `time`, or `EndOfDay(offset)` for 24:00:00    |
| uuid             | `uuid.UUID`                                         |
| array            | `list`                                              |

Postgres' `infinity` and `-infinity` for timestamps and dates are `INFINITY` and `NEG_INFINITY`
(`Infinity.POSITIVE` / `Infinity.NEGATIVE`), and map back to infinity on delivery; `datetime.max`,
`datetime.min`, `date.max` and `date.min` are ordinary values. A column that
an update leaves unchanged and does not carry (an unchanged TOAST column) is present in the row
dict with the value `UNCHANGED`, never `None`: the generated `<Name>Update` types such a column as
`T | Unchanged`, so a type checker demands a narrowing (`if v is not UNCHANGED:`) before any use.

A json column (or json array element) holding JSON `null` is `JSON_NULL`, so it is never confused
with SQL NULL (`None`); nulls nested inside a JSON value stay `None`.
"""

import base64
import binascii
import enum
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Final
from uuid import UUID

class Unchanged(enum.Enum):
    """The type of `UNCHANGED`."""

    UNCHANGED = "unchanged"

    def __bool__(self) -> bool:
        raise TypeError("UNCHANGED has no truth value; test it with `is UNCHANGED`")


UNCHANGED: Final = Unchanged.UNCHANGED
"""The value of an unchanged TOAST column in an update's `after`. In an output, a column whose
value is `UNCHANGED` stays unchanged: walle delivers it as it delivers an unchanged TOAST column."""


class JsonNull(enum.Enum):
    """The type of `JSON_NULL`."""

    JSON_NULL = "json_null"

    def __bool__(self) -> bool:
        raise TypeError("JSON_NULL has no truth value; test it with `is JSON_NULL`")


JSON_NULL: Final = JsonNull.JSON_NULL
"""The value of a json or jsonb column (or json array element) holding the JSON value `null`,
which is not SQL NULL: `None` there means SQL NULL. Nulls nested inside a JSON object or array
stay `None`. In an output, `JSON_NULL` in a json column is delivered as JSON `null`."""

type Json = dict[str, Json] | list[Json] | str | int | float | bool | None
"""A JSON value, as a `json` column delivers it."""

type JsonValue = dict[str, Json] | list[Json] | str | int | float | bool
"""A JSON value that is not SQL NULL: a NOT NULL json column's type (a JSON `null` there is
`JSON_NULL`)."""

@dataclass(frozen=True, slots=True)
class EndOfDay:
    """Postgres' time 24:00:00, which `datetime.time` cannot hold: a `time` column's value is
    `END_OF_DAY`, a `timetz` column's `EndOfDay(utcoffset)` with the value's offset. Each maps back
    to 24:00:00 exactly. The generated types type time columns `time | EndOfDay`, so a type checker
    demands a narrowing (`isinstance(v, time)`) before time arithmetic."""

    utcoffset: timedelta | None = None
    """The offset of a `timetz` 24:00:00, within Postgres' ±15:59:59; `None` for a `time`."""

    def __post_init__(self) -> None:
        if self.utcoffset is not None and abs(self.utcoffset) > _MAX_OFFSET:
            raise ValueError(f"EndOfDay offset {self.utcoffset} is beyond ±15:59:59")

    def __bool__(self) -> bool:
        raise TypeError("EndOfDay has no truth value; test it with isinstance")


_MAX_OFFSET: Final = timedelta(hours=15, minutes=59, seconds=59)

END_OF_DAY: Final = EndOfDay(None)
"""A `time` column's 24:00:00."""


class Infinity(enum.Enum):
    """Postgres' `infinity` and `-infinity` dates and timestamps, which `date` and `datetime`
    cannot hold. The generated types type date columns `date | Infinity` and timestamp columns
    `datetime | Infinity`, so a type checker demands a narrowing before date arithmetic."""

    POSITIVE = "infinity"
    NEGATIVE = "-infinity"

    def __bool__(self) -> bool:
        raise TypeError("Infinity has no truth value; test it with `is INFINITY`")


INFINITY: Final = Infinity.POSITIVE
NEG_INFINITY: Final = Infinity.NEGATIVE

type Value = (
    Json
    | JsonNull
    | Decimal
    | bytes
    | datetime
    | date
    | time
    | EndOfDay
    | Infinity
    | UUID
    | Unchanged
    | list[Value]
)
"""Any column value a function may read or write."""

_EPOCH: Final = datetime(1970, 1, 1)
_EPOCH_DATE: Final = date(1970, 1, 1)


_DAY_MICROS: Final = 86_400_000_000
_FLOAT_WORDS: Final = ("NaN", "Infinity", "-Infinity")


def from_wire(wire: Mapping[str, Any]) -> Any:
    """Maps one payload v1 typed value, `{"t": "...", "v": ...}`, to its Python value.

    A malformed value raises `ValueError` naming its tag. A time of 24:00:00 (Postgres allows it)
    is `END_OF_DAY` (with its offset for a `time_tz`), never 00:00. An infinite date or timestamp
    is `INFINITY` or `NEG_INFINITY`.
    """
    if not isinstance(wire, Mapping) or "t" not in wire:
        raise ValueError(f"not a typed value: {wire!r}")
    tag = wire["t"]
    if tag == "null":
        return None
    if "v" not in wire:
        raise ValueError(f"{tag} value is missing 'v'")
    raw: Any = wire["v"]
    try:
        return _decode(tag, raw)
    except OverflowError as error:
        raise ValueError(f"{tag} value {raw!r} is out of range for Python") from error
    except (TypeError, KeyError, AttributeError, ArithmeticError) as error:
        raise ValueError(f"invalid {tag} value {raw!r}") from error


def _decode(tag: str, raw: Any) -> Any:
    match tag:
        case "bool":
            return _expect(tag, raw, bool)
        case "int":
            if isinstance(raw, bool):
                raise ValueError(f"invalid int value {raw!r}")
            return _expect(tag, raw, int)
        case "text":
            return _expect(tag, raw, str)
        case "json":
            # A top-level JSON null is not SQL NULL (that is `{"t": "null"}`).
            return JSON_NULL if raw is None else raw
        case "float":
            if isinstance(raw, bool) or not isinstance(raw, int | float | str):
                raise ValueError(f"invalid float value {raw!r}")
            if isinstance(raw, str) and raw not in _FLOAT_WORDS:
                raise ValueError(f"invalid float value {raw!r}")
            return float(raw)
        case "decimal":
            try:
                return Decimal(_expect(tag, raw, str))
            except InvalidOperation as error:
                raise ValueError(f"invalid decimal value {raw!r}: not a number") from error
        case "bytes":
            try:
                return base64.b64decode(_expect(tag, raw, str), validate=True)
            except binascii.Error as error:
                raise ValueError(f"invalid bytes value: not base64 ({error})") from error
        case "timestamp":
            return _timestamp(raw, utc=False)
        case "timestamp_tz":
            return _timestamp(raw, utc=True)
        case "date":
            return _date(raw)
        case "time":
            return _time(tag, _expect(tag, raw, int), None)
        case "time_tz":
            offset = timedelta(seconds=_expect(tag, raw["offset_secs"], int))
            return _time(tag, _expect(tag, raw["micros"], int), offset)
        case "uuid":
            try:
                return UUID(_expect(tag, raw, str))
            except ValueError as error:
                raise ValueError(f"invalid uuid value {raw!r}") from error
        case "array":
            return [from_wire(item) for item in _expect(tag, raw, list)]
    raise ValueError(f"unknown value type {tag!r}")


def _expect[T](tag: str, raw: Any, kind: type[T]) -> T:
    if not isinstance(raw, kind) or (kind is int and isinstance(raw, bool)):
        raise ValueError(f"invalid {tag} value {raw!r}")
    return raw


def _timestamp(raw: Any, *, utc: bool) -> datetime | Infinity:
    if raw == "infinity":
        return INFINITY
    if raw == "-infinity":
        return NEG_INFINITY
    value = _EPOCH + timedelta(microseconds=_expect("timestamp", raw, int))
    return value.replace(tzinfo=UTC) if utc else value


def _date(raw: Any) -> date | Infinity:
    if raw == "infinity":
        return INFINITY
    if raw == "-infinity":
        return NEG_INFINITY
    return _EPOCH_DATE + timedelta(days=_expect("date", raw, int))


def _time(tag: str, micros: int, offset: timedelta | None) -> time | EndOfDay:
    if micros == _DAY_MICROS:
        return EndOfDay(offset)
    if not 0 <= micros < _DAY_MICROS:
        raise ValueError(f"{tag} value {micros!r} is out of range for Python")
    value = (_EPOCH + timedelta(microseconds=micros)).time()
    return value if offset is None else value.replace(tzinfo=timezone(offset))
