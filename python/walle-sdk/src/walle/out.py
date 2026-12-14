"""What a per-change function returns."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from walle.changes import Change, Delete


@dataclass(frozen=True, slots=True, kw_only=True)
class Out:
    """One change to deliver. Build it with `Out.of`."""

    change: Change
    """The input change this output stands for (its table, key and position)."""
    after: dict[str, Any] | None = None
    """The row to deliver: its keys become the delivered columns, in insertion order. `None`
    keeps the input's `after` (`Out.of` always fills it with a copy, except for a delete)."""
    route: dict[str, str | dict[str, str]] | None = None
    """Route fields set directly; an explicit value wins over the pipeline's `route` expression."""
    key: str | None = None
    """The Kafka record key. Setting it re-keys the record (see the docs on re-keying)."""

    @classmethod
    def of(
        cls,
        change: Change,
        *,
        after: Mapping[str, Any] | None = None,
        route: Mapping[str, str | Mapping[str, str]] | None = None,
        key: str | None = None,
    ) -> "Out":
        """Copies `change`; `after`, `route` and `key`, when given, override.

        Without `after` the delivered row is a shallow copy of the input's row, so editing it never
        changes the input. A delete has no row to replace: giving `after` for one is an error.
        """
        if isinstance(change, Delete):
            if after is not None:
                raise ValueError("a delete has no after image to replace")
            row = None
        elif after is not None:
            row = dict(after)
        else:
            row = dict(change.after)
        return cls(
            change=change,
            after=row,
            route=None if route is None else {k: _copy_route(v) for k, v in route.items()},
            key=key,
        )


def _copy_route(value: str | Mapping[str, str]) -> str | dict[str, str]:
    return value if isinstance(value, str) else dict(value)
