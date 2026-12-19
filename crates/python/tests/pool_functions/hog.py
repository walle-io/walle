import time

import walle
from walle import Out
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    if change.key["id"] == 0:
        return [Out.of(change)]
    # 400 MiB of touched memory, twice the tests' 200 MiB limit, held until it is sampled.
    hog = b"\x01" * (400 << 20)
    time.sleep(5)
    del hog
    return [Out.of(change)]
