"""Read bgp.raw.v1, keep the route state of every watched prefix, and write
each prefix's visibility at the end of every minute to silver.prefix_visibility.

The state is kept per (run_id, collector, bucket), with the watched prefixes
spread over a few buckets: one state entry per prefix was about 40 times
slower in testing. Spark saves each bucket's state in the checkpoint after
every micro-batch, next to the Kafka offsets, so after a crash both resume
from the same point. A repeated batch is recomputed from the saved state and
gives the same rows, which Delta's txnAppId and txnVersion then skip.

Delete the table and its checkpoint together, as with the bronze job.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming.readwriter import DataStreamWriter
from pyspark.sql.streaming.state import GroupStateTimeout

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.messages import decode
from fadewatch.streaming.query import (
    checkpoint_query_id,
    read_raw_topic,
    start_query,
)
from fadewatch.streaming.settings import StreamingSettings

from .constants import (
    APP_NAME,
    BUCKETS,
    CHECKPOINT,
    OUTPUT_SCHEMA,
    PARTITION_COLUMNS,
    STATE_SCHEMA,
    TABLE,
    TXN_APP_ID_PREFIX,
)
from .observers import RunObservers
from .transform import bucket_rows
from .updater import BucketUpdater

logger = logging.getLogger(__name__)


class StateJob:
    def __init__(
        self,
        *,
        spark: SparkSession,
        kafka: KafkaSettings,
        settings: StreamingSettings,
    ) -> None:
        self._spark = spark
        self._kafka = kafka
        self._settings = settings
        self.table_path = str(settings.lake_dir / TABLE)
        self.checkpoint_path = str(settings.checkpoints_dir / CHECKPOINT)
        self._updater = BucketUpdater(
            observers=RunObservers(runs_dir=settings.runs_dir)
        )
        self._txn_app_id: str | None = None

    def start(self, *, available_now: bool) -> StreamingQuery:
        records = read_raw_topic(
            spark=self._spark, kafka=self._kafka, settings=self._settings
        )
        return start_query(
            writer=self.writer(records=records),
            settings=self._settings,
            available_now=available_now,
        )

    def writer(self, *, records: DataFrame) -> DataStreamWriter:
        """The streaming query from Kafka-shaped records (topic, partition,
        offset, timestamp, key, value) to the table, not started yet."""
        # One state partition per bucket. A checkpoint keeps the number it was
        # created with, so this must be set before the first run.
        self._spark.conf.set("spark.sql.shuffle.partitions", str(BUCKETS))
        return (
            self.visibility(records=records)
            .writeStream.queryName(APP_NAME)
            .outputMode("append")
            .foreachBatch(self.write_batch)
            .option("checkpointLocation", self.checkpoint_path)
        )

    def visibility(self, *, records: DataFrame) -> DataFrame:
        """Visibility rows: one per watched prefix for each completed minute."""
        rows = bucket_rows(decoded=decode(records=records))
        return rows.groupBy("run_id", "collector", "bucket").applyInPandasWithState(
            self._updater,
            OUTPUT_SCHEMA,
            STATE_SCHEMA,
            "append",
            GroupStateTimeout.NoTimeout,
        )

    def write_batch(self, rows: DataFrame, batch_id: int, /) -> None:
        """Append one micro-batch's rows. Positional: Spark calls it positionally."""
        (
            rows.write.format("delta")
            .mode("append")
            .option("txnAppId", self.txn_app_id())
            .option("txnVersion", batch_id)
            .partitionBy(*PARTITION_COLUMNS)
            .save(self.table_path)
        )

    def txn_app_id(self) -> str:
        """The Delta app ID for this checkpoint: prefix plus the query's ID."""
        if self._txn_app_id is None:
            query_id = checkpoint_query_id(
                spark=self._spark, checkpoint_path=self.checkpoint_path
            )
            self._txn_app_id = f"{TXN_APP_ID_PREFIX}-{query_id}"
        return self._txn_app_id
