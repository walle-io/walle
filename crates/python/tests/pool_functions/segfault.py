import ctypes

import walle
from walle import Out
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    ctypes.string_at(0)
    return [Out.of(change)]
