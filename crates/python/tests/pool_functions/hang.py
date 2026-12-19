import time

import walle
from walle import Out
from walle_types.pg import OrdersChange

# An import that never finishes in time.
time.sleep(30)


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    return [Out.of(change)]
