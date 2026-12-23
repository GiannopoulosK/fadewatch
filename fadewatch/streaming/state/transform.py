"""Turn decoded messages into rows for the bucket function. Plain DataFrame
transformations, testable on a DataFrame built by hand."""

from collections.abc import Callable

import numpy as np
import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import array, col, crc32, explode, lit
from pyspark.sql.pandas.functions import pandas_udf
from pyspark.sql.types import BooleanType

from fadewatch.contracts.schemas import MessageType
from fadewatch.reference.schemas import ChangeKind

from .constants import BUCKET_COLUMNS, BUCKETS
from .runs import ReplayRuns


def bucket_rows(*, decoded: DataFrame, runs: ReplayRuns) -> DataFrame:
    """One row per change to a watched prefix, in the bucket of its prefix,
    plus a copy of every MINUTE_END marker in every bucket.

    Changes to prefixes the run does not watch, IPv4 or IPv6, are dropped
    here, before the shuffle: they are nearly all the changes, and the
    buckets would only ignore them.
    PEER_STATE messages are dropped too: the shared rules do not use them yet
    (a lost peer is a lost observer, which is a question for observer
    selection, not for route state). Messages that do not decode are the
    bronze job's to report.

    Every row keeps the Kafka partition its message came from: a topic with
    several partitions has one copy of each marker per partition, and the
    bucket waits for all of them.
    """
    # Spark reads the kind of function from its type hints (Series in,
    # Series out). PySpark 4.0.1's stubs only describe the older form, which
    # needs the deprecated functionType argument.
    is_watched = pandas_udf(  # type: ignore[call-overload]
        _watched_rows(runs=runs), returnType=BooleanType()
    )
    messages = decoded.where(col("dead_letter_reason").isNull()).select(
        "message.*", "kafka_partition"
    )
    common = [
        "run_id",
        "collector",
        "message_type",
        "sequence",
        "event_time",
        "peer_ip",
        "kafka_partition",
    ]

    routes = messages.where(
        col("message_type").isin(MessageType.SNAPSHOT.value, MessageType.UPDATE.value)
    )
    announced = routes.select(
        *common,
        explode("announcements").alias("prefix"),
        lit(ChangeKind.ANNOUNCE.value).alias("kind"),
    )
    withdrawn = routes.select(
        *common,
        explode("withdrawals").alias("prefix"),
        lit(ChangeKind.WITHDRAW.value).alias("kind"),
    )
    changes = (
        announced.unionByName(withdrawn)
        .where(is_watched(col("run_id"), col("prefix")))
        .withColumn("bucket", _bucket(prefix=col("prefix")))
    )

    markers = messages.where(
        col("message_type") == MessageType.MINUTE_END.value
    ).select(
        *common,
        lit(None).cast("string").alias("prefix"),
        lit(None).cast("string").alias("kind"),
        explode(array(*[lit(n) for n in range(BUCKETS)])).alias("bucket"),
    )
    return changes.unionByName(markers).select(*BUCKET_COLUMNS)


def _bucket(*, prefix: Column) -> Column:
    """Spark's side of fadewatch.streaming.state.bucket.bucket_of."""
    return (crc32(prefix) % BUCKETS).cast("int")


def _watched_rows(*, runs: ReplayRuns) -> Callable[[pd.Series, pd.Series], pd.Series]:
    """The function behind the watched-prefix filter. It runs in Spark's
    Python workers, which read each run's watchlist once from its metadata."""

    # Spark calls it positionally with one pandas Series per column.
    def is_watched(run_ids: pd.Series, prefixes: pd.Series, /) -> pd.Series:
        result = np.zeros(len(prefixes), dtype=bool)
        for run_id in run_ids.unique():
            rows = (run_ids == run_id).to_numpy()
            watched = runs.watched(run_id=str(run_id))
            result[rows] = prefixes[rows].isin(watched).to_numpy()
        return pd.Series(data=result, index=prefixes.index)

    return is_watched
