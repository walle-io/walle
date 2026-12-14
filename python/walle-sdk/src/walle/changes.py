"""The change classes a per-change function receives.

The classes take explicit type parameters that the generated module of the function's source,
`walle_types.<source>`, fills for each table, with no runtime discriminator: `A` is the row
TypedDict an after image has, `K` the key-only TypedDict, and `B` the before image's TypedDict
(the full row under `REPLICA IDENTITY FULL`, otherwise the key-only one). For a table `orders` the stubs define, for example:

    OrderChange = (
        Insert[Order, OrderKey]
        | Read[Order, OrderKey]
        | Update[OrderUpdate, OrderKey, OrderKey]
        | Delete[OrderKey, OrderKey]
    )

where `OrderUpdate` types each TOAST-able column as `T | Unchanged` (an update that leaves it
unchanged carries `walle.UNCHANGED` there, so a type checker demands a narrowing before use).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass(frozen=True, slots=True, kw_only=True)
class Insert[A: Mapping[str, object], K: Mapping[str, object]]:
    """A row was inserted."""

    table: str
    namespace: str
    key: K
    commit_ts: datetime | None
    """The commit time, an aware UTC datetime, or `None` for a change outside a transaction."""
    output_index: int
    """0 for a change that was not fanned out by an earlier function."""
    after: A


@dataclass(frozen=True, slots=True, kw_only=True)
class Read[A: Mapping[str, object], K: Mapping[str, object]]:
    """A row read by a backfill or snapshot: its current state, not a change."""

    table: str
    namespace: str
    key: K
    commit_ts: datetime | None
    output_index: int
    after: A


@dataclass(frozen=True, slots=True, kw_only=True)
class Update[A: Mapping[str, object], K: Mapping[str, object], B: Mapping[str, object]]:
    """A row was updated. Unchanged TOAST columns are `walle.UNCHANGED` in `after`, never `None`."""

    table: str
    namespace: str
    key: K
    commit_ts: datetime | None
    output_index: int
    after: A
    before: B | None
    """The old row, or `None`: the full row under `REPLICA IDENTITY FULL`, otherwise the key only."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Delete[K: Mapping[str, object], B: Mapping[str, object]]:
    """A row was deleted."""

    table: str
    namespace: str
    key: K
    commit_ts: datetime | None
    output_index: int
    before: B | None
    """The old row, or `None`: the full row under `REPLICA IDENTITY FULL`, otherwise the key only."""


type Change = (
    Insert[Any, Any] | Read[Any, Any] | Update[Any, Any, Any] | Delete[Any, Any]
)
"""Any one of the four change classes, for any table."""
