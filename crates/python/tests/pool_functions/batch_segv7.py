import ctypes

import polars as pl
import walle
from walle_types.pg import Orders


@walle.batch_transform
def f(batch: walle.Batch[Orders]) -> pl.LazyFrame:
    # A batch holding change 7 kills its worker; every other batch passes through.
    if 7 in batch.frame.collect()["id"].to_list():
        ctypes.string_at(0)
    return batch.frame
