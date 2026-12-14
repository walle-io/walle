"""The batch API's input and its helpers."""

from collections.abc import Mapping
from dataclasses import dataclass

import polars as pl

ROW_COLUMN = "_walle_row"
"""The input's position in the batch. Read-only: every output row must keep it, and several rows
with one value are a fan-out of that input (walle re-sorts them stably by it)."""
OP_COLUMN = "_walle_op"
"""`"insert"`, `"read"`, `"update"` or `"delete"`. Read-only: a batch function cannot change it."""
UNCHANGED_COLUMN = "_walle_unchanged"
"""A list column naming the columns an update left unchanged and did not carry. Their cells are
null, and the list is what tells a real null from an absent value."""
SPECIAL_COLUMN = "_walle_special"
"""A list of `{column, value}` structs naming the cells that hold a value a frame cannot carry:
±infinity (date, timestamp, numeric, `"infinity"`/`"-infinity"`), numeric NaN (`"nan"`) and
time 24:00:00 (`"end_of_day"`, or `"end_of_day+HH:MM:SS"` for a timetz). Their cells are null
and come back as the original value. Only under the function's `specials: allow` setting; by
default (`reject`) such a change fails before the call."""
CLEARED = "cleared"
"""The value `clear_special` puts in a `_walle_special` entry."""


@dataclass(frozen=True, slots=True)
class Batch[T: Mapping[str, object]]:
    """The batch of one table's changes, as a Polars `LazyFrame`.

    `T` is the table's generated TypedDict. The frame has one column per table column, plus
    `_walle_row`, `_walle_op`, `_walle_unchanged` and `_walle_special`. A batch function returns a
    `LazyFrame` that keeps all four.
    """

    frame: pl.LazyFrame


def clear_special(frame: pl.LazyFrame, column: str) -> pl.LazyFrame:
    """Takes over `column`'s special cells (see `SPECIAL_COLUMN`), so the function may set them.

    Without it, a cell listed in `_walle_special` must stay null (it is restored on return), and
    writing a value into it, or dropping its entry, fails the change. After it, the column's
    cells are the function's: a null there is SQL NULL.
    """
    entry = pl.element().struct
    return frame.with_columns(
        pl.col(SPECIAL_COLUMN).list.eval(
            pl.struct(
                entry.field("column").alias("column"),
                pl.when(entry.field("column") == column)
                .then(pl.lit(CLEARED))
                .otherwise(entry.field("value"))
                .alias("value"),
            )
        )
    )
