"""An example walle function: it adds the change's op to each order row.

Generate the types it imports with `walle types generate --pipeline orders-to-stdout --out .`
(they are `walle_types.<source>`, here the source `main`), and test it with `walle.testing`.
"""

import walle
from walle_types.main import OrdersChange


@walle.transform
def tag_order(change: OrdersChange) -> list[walle.Out]:
    # A delete has no row to tag: it passes through as it came.
    if isinstance(change, walle.Delete):
        return [walle.Out.of(change)]
    row: dict[str, object] = dict(change.after)
    row["source_op"] = type(change).__name__.lower()
    return [walle.Out.of(change, after=row)]
