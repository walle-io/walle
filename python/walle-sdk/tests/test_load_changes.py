from datetime import UTC, datetime

import json

import pytest
from conftest import line, tv

from walle import UNCHANGED, Delete, Insert, Read, Update
from walle.testing import load_changes


def test_insert(write_lines):
    path = write_lines(
        line(
            after={"id": tv("int", 1), "status": tv("text", "new"), "note": tv("null")},
        )
    )
    [change] = load_changes(path)
    assert isinstance(change, Insert)
    assert change.table == "orders"
    assert change.namespace == "public"
    assert change.key == {"id": 1}
    assert change.after == {"id": 1, "status": "new", "note": None}
    assert change.output_index == 0
    assert change.commit_ts == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)


def test_update_with_an_unchanged_toast_column(write_lines):
    path = write_lines(
        line(
            op="update",
            before=None,
            after={"id": tv("int", 1), "status": tv("text", "paid"), "note": tv("null")},
            changed=["id", "status"],
        )
    )
    [change] = load_changes(path)
    assert isinstance(change, Update)
    assert change.after == {"id": 1, "status": "paid", "note": UNCHANGED}
    assert change.after["note"] is UNCHANGED
    assert change.before is None


def test_update_with_a_full_image_keeps_real_nulls(write_lines):
    path = write_lines(
        line(
            op="update",
            before={"id": tv("int", 1), "status": tv("text", "new"), "note": tv("null")},
            after={"id": tv("int", 1), "status": tv("text", "paid"), "note": tv("null")},
            changed=None,
        )
    )
    [change] = load_changes(path)
    assert isinstance(change, Update)
    assert change.after == {"id": 1, "status": "paid", "note": None}
    assert change.before == {"id": 1, "status": "new", "note": None}


def test_delete_with_key_only_before(write_lines):
    path = write_lines(line(op="delete", before={"id": tv("int", 1)}, after=None))
    [change] = load_changes(path)
    assert isinstance(change, Delete)
    assert change.before == {"id": 1}
    assert change.key == {"id": 1}


def test_delete_without_before(write_lines):
    path = write_lines(line(op="delete", before=None, after=None))
    [change] = load_changes(path)
    assert isinstance(change, Delete)
    assert change.before is None


def test_output_index_and_missing_txn(write_lines):
    path = write_lines(
        line(after={"id": tv("int", 1)}, output_index=2, txn=None),
    )
    [change] = load_changes(path)
    assert change.output_index == 2
    assert change.commit_ts is None


def test_enriched_is_ignored_and_blank_lines_skipped(tmp_path):
    path = tmp_path / "c.jsonl"
    row = line(after={"id": tv("int", 1)}, enriched={"customer": {"name": "Acme"}, "plan": None})
    path.write_text("\n" + json.dumps(row) + "\n\n")
    assert len(load_changes(path)) == 1


def test_several_lines_in_order(write_lines):
    path = write_lines(
        line(after={"id": tv("int", 1)}),
        line(op="delete", before={"id": tv("int", 1)}),
    )
    assert [type(c) for c in load_changes(path)] == [Insert, Delete]


def test_str_path_is_accepted(write_lines):
    assert len(load_changes(str(write_lines(line(after={"id": tv("int", 1)}))))) == 1


@pytest.mark.parametrize("op", ["truncate", "message", "merge"])
def test_other_ops_are_value_errors(write_lines, op):
    path = write_lines(line(op=op))
    with pytest.raises(ValueError, match=rf"line 1: unsupported op '{op}'"):
        load_changes(path)


def test_bad_json_names_the_line(tmp_path):
    path = tmp_path / "c.jsonl"
    path.write_text("{not json}\n")
    with pytest.raises(ValueError, match="line 1"):
        load_changes(path)


def test_read(write_lines):
    path = write_lines(line(op="read", after={"id": tv("int", 1), "status": tv("text", "new")}))
    [change] = load_changes(path)
    assert isinstance(change, Read)
    assert change.after == {"id": 1, "status": "new"}


def test_before_and_key_are_plain_dicts(write_lines):
    path = write_lines(line(op="delete", before={"id": tv("int", 1)}))
    [change] = load_changes(path)
    assert type(change.key) is dict
    assert isinstance(change, Delete)
    assert type(change.before) is dict


def test_every_per_line_error_names_the_line(tmp_path):
    path = tmp_path / "c.jsonl"
    good = json.dumps(line(after={"id": tv("int", 1)}))
    for bad in ('[1, 2]', '{"op": "insert"}', json.dumps(line(after={"id": "oops"})),
                json.dumps(line(after={"id": {"t": "int", "v": "x"}}))):
        path.write_text(good + "\n" + bad + "\n")
        with pytest.raises(ValueError, match="line 2"):
            load_changes(path)


@pytest.mark.parametrize("ts", ['"soon"', "true", str(2**70)])
def test_a_bad_commit_ts_names_the_line(tmp_path, ts):
    path = tmp_path / "c.jsonl"
    row = json.dumps(line(after={"id": tv("int", 1)})).replace("1700000000000000", ts)
    path.write_text(row + "\n")
    with pytest.raises(ValueError, match="line 1: .*commit_ts"):
        load_changes(path)
