import walle
from walle import Out
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    while True:
        pass
