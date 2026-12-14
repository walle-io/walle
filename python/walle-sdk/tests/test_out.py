import dataclasses
from datetime import datetime

import pytest
from conftest import Order, OrderKey, OrderUpdate

from walle import UNCHANGED, Delete, Insert, Out, Read, Update


def insert() -> Insert[Order, OrderKey]:
    return Insert[Order, OrderKey](
        table="orders",
        namespace="public",
        key={"id": 1},
        commit_ts=datetime(2024, 1, 2, 3, 4, 5),
        output_index=0,
        after={"id": 1, "status": "new", "note": None},
    )


def test_out_of_copies_the_input_row():
    change = insert()
    out = Out.of(change)
    assert out.after == {"id": 1, "status": "new", "note": None}
    assert out.after is not change.after
    assert out.route is None
    assert out.key is None
    assert out.change is change


def test_mutating_the_copy_leaves_the_input_alone():
    change = insert()
    out = Out.of(change)
    assert out.after is not None
    out.after["status"] = "late"
    assert change.after["status"] == "new"


def test_after_replaces_the_row_in_insertion_order():
    out = Out.of(insert(), after={"z": 1, "a": 2})
    assert out.after is not None
    assert list(out.after) == ["z", "a"]


def test_route_and_key_override():
    out = Out.of(insert(), route={"topic": "orders-v2"}, key="customer-9")
    assert out.route == {"topic": "orders-v2"}
    assert out.key == "customer-9"


def test_delete_copy_has_no_after():
    change = Delete[OrderKey, OrderKey](
        table="orders",
        namespace="public",
        key={"id": 1},
        commit_ts=None,
        output_index=0,
        before={"id": 1},
    )
    assert Out.of(change).after is None
    with pytest.raises(ValueError, match="delete"):
        Out.of(change, after={"id": 1})


def test_update_copy():
    change = Update[OrderUpdate, OrderKey, OrderKey](
        table="orders",
        namespace="public",
        key={"id": 1},
        commit_ts=None,
        output_index=0,
        after={"id": 1, "status": "paid", "note": UNCHANGED},
        before=None,
    )
    assert Out.of(change).after == {"id": 1, "status": "paid", "note": UNCHANGED}


def test_changes_and_out_are_frozen():
    change = insert()
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(change, "table", "x")
    out = Out.of(change)
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(out, "key", "x")


def test_read_copy():
    change = Read[Order, OrderKey](
        table="orders",
        namespace="public",
        key={"id": 1},
        commit_ts=None,
        output_index=0,
        after={"id": 1, "status": "new", "note": None},
    )
    assert Out.of(change).after == {"id": 1, "status": "new", "note": None}
