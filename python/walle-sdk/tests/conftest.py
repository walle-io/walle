"""Shared fixtures: a tiny `orders` table as a TypedDict, and payload v1 lines."""

import json
from pathlib import Path
from typing import TypedDict

import pytest

from walle import Delete, Insert, Read, Unchanged, Update


class Order(TypedDict):
    id: int
    status: str
    note: str | None


class OrderKey(TypedDict):
    id: int


class OrderUpdate(TypedDict):
    id: int
    status: str
    note: str | None | Unchanged


def tv(t: str, v: object = None) -> dict[str, object]:
    """A payload v1 typed value."""
    return {"t": t, "v": v} if t != "null" else {"t": "null"}


def line(**over: object) -> dict[str, object]:
    base: dict[str, object] = {
        "idempotency_key": "00" * 16,
        "source_id": "pg",
        "namespace": "public",
        "table": "orders",
        "op": "insert",
        "schema_version": 1,
        "key": {"id": tv("int", 1)},
        "before": None,
        "after": None,
        "changed": None,
        "position": "0/16B3748",
        "txn": {"id": 7, "commit_ts": 1_700_000_000_000_000, "seq": 0, "last": True},
        "origin": {"kind": "stream"},
        "message": None,
    }
    base.update(over)
    return base


@pytest.fixture
def write_lines(tmp_path: Path):
    def write(*lines: dict[str, object]) -> Path:
        path = tmp_path / "changes.jsonl"
        path.write_text("\n".join(json.dumps(x) for x in lines) + "\n")
        return path

    return write

# What the generated `walle_types.<source>` module defines for the `orders` table (R7).
type OrderChange = (
    Insert[Order, OrderKey]
    | Read[Order, OrderKey]
    | Update[OrderUpdate, OrderKey, OrderKey]
    | Delete[OrderKey, OrderKey]
)
