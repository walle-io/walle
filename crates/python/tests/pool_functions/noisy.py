import sys

import walle
from walle import Out
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    # 1 MiB with no line end, then a progress bar drawn with `\r`, then a plain line.
    sys.stdout.write("x" * (1 << 20))
    for pct in range(0, 101, 10):
        sys.stdout.write(f"\rprogress {pct}%")
    sys.stdout.write("\nnoisy-done\n")
    sys.stdout.flush()
    return [Out.of(change)]
