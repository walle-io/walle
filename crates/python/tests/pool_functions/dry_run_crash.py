import ctypes
import time

import polars as pl
import walle
from walle_types.pg import Orders


@walle.batch_transform
def f(batch: walle.Batch[Orders]) -> pl.LazyFrame:
    frame = batch.frame
    if "boom" in frame.collect_schema().names():
        if frame.collect().height == 0:
            # The dry run on the schema with `boom` crashes its worker.
            ctypes.string_at(0)
        # A call long enough for two at once to take both children.
        time.sleep(0.3)
    return frame
