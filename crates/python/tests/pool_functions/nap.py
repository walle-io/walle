import time

import walle
from walle import Out
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    time.sleep(0.2)
    return [Out.of(change)]
