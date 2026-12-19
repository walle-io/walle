import polars as pl
import walle
from walle_types.pg import Orders


@walle.batch_transform
def f(batch: walle.Batch[Orders]) -> pl.LazyFrame:
    # Upper-cased notes and a derived column; ids divisible by 5 fan out to two rows, ids
    # divisible by 7 are filtered.
    frame = batch.frame.with_columns(
        pl.col("note").str.to_uppercase(), (pl.col("id") * 2).alias("twice")
    )
    return pl.concat([frame, frame.filter(pl.col("id") % 5 == 0)]).filter(pl.col("id") % 7 != 0)
