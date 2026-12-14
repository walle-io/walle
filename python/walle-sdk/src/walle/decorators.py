"""The decorators that mark a function as a walle function."""

import inspect
from collections.abc import Callable
from types import FunctionType
from typing import Any, Literal

KIND_ATTRIBUTE = "__walle_kind__"
"""The attribute walle reads off a function: `"transform"` or `"batch"`."""

type Kind = Literal["transform", "batch"]


def transform[F: Callable[..., Any]](fn: F) -> F:
    """Marks a per-change function: one `Insert`, `Update` or `Delete` in, `list[Out]` out."""
    return _tag(fn, "transform", "transform")


def batch_transform[F: Callable[..., Any]](fn: F) -> F:
    """Marks a batch function: a `Batch[T]` in, a `polars.LazyFrame` out.

    A batch function MUST be row-independent: each input row's outputs may depend only on that
    row. walle groups changes into batches arbitrarily (by its batch size, by where an
    exactly-once write is cut, by redelivery after a failure), so logic across rows (a window, a
    join of rows with each other, an aggregate) gives results that change with the grouping and
    is not supported. When a call raises, walle splits the batch and calls the halves again until
    the failing changes are alone, which is only sound for row-independent functions.
    """
    return _tag(fn, "batch", "batch_transform")


def kind_of(fn: object) -> Kind | None:
    """The kind a function was decorated with, or `None`."""
    kind = getattr(fn, KIND_ATTRIBUTE, None)
    return kind if kind in ("transform", "batch") else None


def _tag[F: Callable[..., Any]](fn: F, kind: Kind, decorator: str) -> F:
    if not isinstance(fn, FunctionType):
        raise TypeError(
            f"@walle.{decorator} decorates a plain function, got {type(fn).__name__}"
        )
    if inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn):
        raise TypeError(f"@walle.{decorator} cannot decorate async function {fn.__qualname__}")
    if (current := kind_of(fn)) is not None:
        raise TypeError(
            f"{fn.__qualname__} is already decorated with "
            f"@walle.{'transform' if current == 'transform' else 'batch_transform'}"
        )
    setattr(fn, KIND_ATTRIBUTE, kind)
    return fn
