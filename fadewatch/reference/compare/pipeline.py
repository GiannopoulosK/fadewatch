from datetime import UTC, datetime

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from .schemas import Visibility


def read_pipeline(*, spark: SparkSession, table_path: str, run_id: str) -> Visibility:
    """A run's rows from silver.prefix_visibility, keyed by (prefix, minute).

    Read through Delta, never from the Parquet files directly: a MERGE leaves
    replaced files on disk until they are vacuumed.
    """
    rows: pd.DataFrame = (
        spark.read.format("delta")
        .load(table_path)
        .where(col("run_id") == run_id)
        # Seconds since 1970 in UTC, whatever time zone the reader is in.
        .select("prefix", col("minute").cast("long").alias("epoch"), "visibility")
        .toPandas()
    )
    return {
        (str(prefix), datetime.fromtimestamp(int(epoch), UTC)): float(value)
        for prefix, epoch, value in zip(
            rows["prefix"], rows["epoch"], rows["visibility"], strict=True
        )
    }
