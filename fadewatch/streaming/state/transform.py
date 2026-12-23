"""Turn decoded messages into rows for the bucket function. Plain DataFrame
transformations, testable on a DataFrame built by hand."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import array, col, crc32, explode, lit

from fadewatch.contracts.schemas import MessageType
from fadewatch.reference.schemas import ChangeKind

from .constants import BUCKET_COLUMNS, BUCKETS, IPV6_SEPARATOR


def bucket_rows(*, decoded: DataFrame) -> DataFrame:
    """One row per prefix change, in the bucket of its prefix, plus a copy of
    every MINUTE_END marker in every bucket.

    IPv6 changes are dropped here, before the shuffle, since no watched
    prefix is IPv6. PEER_STATE messages are dropped too: the shared rules do
    not use them yet (a lost peer is a lost observer, which is a question
    for observer selection, not for route state). Messages that do not
    decode are the bronze job's to report.

    Every row keeps the Kafka partition its message came from: a topic with
    several partitions has one copy of each marker per partition, and the
    bucket waits for all of them.
    """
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
        .where(~col("prefix").contains(IPV6_SEPARATOR))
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
