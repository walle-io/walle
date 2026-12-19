import time

import walle
from walle import Out
from walle_types.pg import OrdersChange

# Grows by 4 MiB of touched memory a call, never freed: a slow leak.
_kept: list[bytes] = []


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    _kept.append(b"\x01" * (4 << 20))
    time.sleep(0.03)
    return [Out.of(change)]
