import ctypes

import walle
from walle import Out
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    # Change 7 kills its worker; every other change passes.
    if change.key["id"] == 7:
        ctypes.string_at(0)
    return [Out.of(change)]
