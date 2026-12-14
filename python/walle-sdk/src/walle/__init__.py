"""walle's SDK for in-process Python functions.

A per-change function is decorated `@walle.transform`, takes one `Insert`, `Read`, `Update` or
`Delete` (or a union of them, filled by its source's generated `walle_types.<source>`) and returns
`list[walle.Out]`. A batch function is decorated
`@walle.batch_transform`, takes a `walle.Batch[T]` and returns a `polars.LazyFrame`.
"""

from walle.batch import Batch
from walle.changes import Change, Delete, Insert, Read, Update
from walle.decorators import batch_transform, kind_of, transform
from walle.out import Out
from walle.values import (
    END_OF_DAY,
    INFINITY,
    JSON_NULL,
    NEG_INFINITY,
    UNCHANGED,
    EndOfDay,
    Infinity,
    JsonNull,
    Unchanged,
)

__all__ = [
    "END_OF_DAY",
    "INFINITY",
    "JSON_NULL",
    "NEG_INFINITY",
    "UNCHANGED",
    "Batch",
    "Change",
    "Delete",
    "EndOfDay",
    "Infinity",
    "Insert",
    "JsonNull",
    "Out",
    "Read",
    "Unchanged",
    "Update",
    "batch_transform",
    "kind_of",
    "transform",
]
