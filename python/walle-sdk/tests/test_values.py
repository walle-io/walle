from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from walle.values import END_OF_DAY, INFINITY, JSON_NULL, NEG_INFINITY, EndOfDay, from_wire


def test_scalars():
    assert from_wire({"t": "null"}) is None
    assert from_wire({"t": "bool", "v": True}) is True
    assert from_wire({"t": "int", "v": 5}) == 5
    assert from_wire({"t": "float", "v": 1.5}) == 1.5
    assert from_wire({"t": "text", "v": "hi"}) == "hi"
    assert from_wire({"t": "bytes", "v": "AAEC"}) == b"\x00\x01\x02"


def test_float_non_finite():
    assert from_wire({"t": "float", "v": "Infinity"}) == float("inf")
    assert from_wire({"t": "float", "v": "-Infinity"}) == float("-inf")
    nan = from_wire({"t": "float", "v": "NaN"})
    assert isinstance(nan, float) and nan != nan


def test_decimal_keeps_scale():
    value = from_wire({"t": "decimal", "v": "12.3400"})
    assert value == Decimal("12.3400")
    assert isinstance(value, Decimal)
    assert str(value) == "12.3400"
    nan = from_wire({"t": "decimal", "v": "NaN"})
    assert isinstance(nan, Decimal) and nan.is_nan()


def test_json_is_plain_python():
    assert from_wire({"t": "json", "v": {"a": [1, None, "x"]}}) == {"a": [1, None, "x"]}


def test_timestamps():
    ts = from_wire({"t": "timestamp", "v": 1_700_000_000_123_456})
    assert ts == datetime(2023, 11, 14, 22, 13, 20, 123456)
    assert isinstance(ts, datetime) and ts.tzinfo is None
    tz = from_wire({"t": "timestamp_tz", "v": 1_700_000_000_123_456})
    assert isinstance(tz, datetime) and tz.tzinfo is not None
    assert tz == datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=UTC)
    assert tz.utcoffset() == timedelta(0)


def test_pre_epoch_timestamp():
    assert from_wire({"t": "timestamp", "v": -1}) == datetime(1969, 12, 31, 23, 59, 59, 999999)


def test_infinities():
    assert from_wire({"t": "timestamp", "v": "infinity"}) is INFINITY
    assert from_wire({"t": "timestamp", "v": "-infinity"}) is NEG_INFINITY
    assert from_wire({"t": "timestamp_tz", "v": "infinity"}) is INFINITY
    assert from_wire({"t": "timestamp_tz", "v": "-infinity"}) is NEG_INFINITY
    assert from_wire({"t": "date", "v": "infinity"}) is INFINITY
    assert from_wire({"t": "date", "v": "-infinity"}) is NEG_INFINITY
    # The extreme real values are themselves, not infinity (R23).
    assert from_wire({"t": "timestamp", "v": 253_402_300_799_999_999}) == datetime.max
    assert from_wire({"t": "timestamp", "v": -62_135_596_800_000_000}) == datetime.min
    assert from_wire({"t": "date", "v": 2_932_896}) == date.max
    with pytest.raises(TypeError, match="Infinity has no truth value"):
        bool(INFINITY)


def test_date_time():
    assert from_wire({"t": "date", "v": 19_675}) == date(2023, 11, 14)
    assert from_wire({"t": "time", "v": 3_723_000_004}) == time(1, 2, 3, 4)
    value = from_wire({"t": "time_tz", "v": {"micros": 3_600_000_000, "offset_secs": 7200}})
    assert value == time(1, tzinfo=timezone(timedelta(seconds=7200)))


def test_uuid():
    raw = "00000000-0000-0000-0000-000000000001"
    assert from_wire({"t": "uuid", "v": raw}) == UUID(raw)


def test_array_is_recursive():
    wire = {"t": "array", "v": [{"t": "int", "v": 1}, {"t": "null"}, {"t": "array", "v": []}]}
    assert from_wire(wire) == [1, None, []]


def test_float_is_always_a_float():
    value = from_wire({"t": "float", "v": 3})
    assert value == 3.0 and isinstance(value, float)


def test_time_24_00_is_end_of_day_not_a_wrap():
    assert from_wire({"t": "time", "v": 86_400_000_000}) == END_OF_DAY
    assert from_wire({"t": "time_tz", "v": {"micros": 86_400_000_000, "offset_secs": 3600}}) == (
        EndOfDay(timedelta(hours=1))
    )
    assert EndOfDay(timedelta(hours=1)) != END_OF_DAY
    assert hash(EndOfDay(None)) == hash(END_OF_DAY)
    assert EndOfDay(timedelta(hours=-15, minutes=-59, seconds=-59)).utcoffset is not None
    with pytest.raises(ValueError, match="beyond"):
        EndOfDay(timedelta(hours=16))
    with pytest.raises(TypeError, match="EndOfDay has no truth value"):
        bool(END_OF_DAY)
    attribute = "hour"
    with pytest.raises(AttributeError):
        getattr(END_OF_DAY, attribute)
    assert from_wire({"t": "time", "v": 86_399_999_999}) == time(23, 59, 59, 999999)


@pytest.mark.parametrize("micros", [-1, 86_400_000_001])
def test_time_out_of_range(micros):
    with pytest.raises(ValueError, match="out of range"):
        from_wire({"t": "time", "v": micros})


def test_decimal_parse_error_is_not_an_out_of_range_error():
    with pytest.raises(ValueError, match="invalid decimal value 'abc'") as info:
        from_wire({"t": "decimal", "v": "abc"})
    assert "out of range" not in str(info.value)


def test_out_of_range_timestamp():
    with pytest.raises(ValueError, match="timestamp value .* out of range"):
        from_wire({"t": "timestamp", "v": 2**62})


@pytest.mark.parametrize(
    "wire, tag",
    [
        ({"t": "bool", "v": 1}, "bool"),
        ({"t": "int", "v": "1"}, "int"),
        ({"t": "int", "v": True}, "int"),
        ({"t": "text", "v": 5}, "text"),
        ({"t": "float", "v": "abc"}, "float"),
        ({"t": "bytes", "v": "!!"}, "bytes"),
        ({"t": "uuid", "v": "nope"}, "uuid"),
        ({"t": "array", "v": 3}, "array"),
        ({"t": "int"}, "int"),
        ({"t": "timestamp", "v": "soon"}, "timestamp"),
        ({"t": "time_tz", "v": {"micros": 1}}, "time_tz"),
    ],
)
def test_malformed_values_name_the_tag(wire, tag):
    with pytest.raises(ValueError, match=tag):
        from_wire(wire)


def test_unknown_tag_is_a_value_error():
    with pytest.raises(ValueError, match="unknown value type 'wat'"):
        from_wire({"t": "wat", "v": 1})


def test_top_level_json_null_is_json_null():
    assert from_wire({"t": "json", "v": None}) is JSON_NULL
    assert from_wire({"t": "null"}) is None
    assert from_wire({"t": "json", "v": {"a": None}}) == {"a": None}
    assert from_wire({"t": "array", "v": [{"t": "json", "v": None}, {"t": "null"}]}) == [
        JSON_NULL,
        None,
    ]


def test_json_null_has_no_truth_value():
    with pytest.raises(TypeError, match="JSON_NULL has no truth value"):
        bool(JSON_NULL)
