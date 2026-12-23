"""Read bgp.raw.v1, keep the route state of every watched prefix, and write
each prefix's visibility at the end of every minute to silver.prefix_visibility,
and each watched network's to gold.network_visibility.

The state is kept per (run_id, collector, bucket), with the watched prefixes
spread over a few buckets: one state entry per prefix was about 40 times
slower in testing. Spark saves each bucket's state in the checkpoint after
every micro-batch, next to the Kafka offsets, so after a crash both resume
from the same point. A repeated batch is recomputed from the saved state and
gives the same rows, and the writer's MERGE replaces them instead of adding
copies. That also holds for a new checkpoint, which replays every run from
the start: the tables can be kept when the checkpoint is deleted.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming.readwriter import DataStreamWriter
from pyspark.sql.streaming.state import GroupStateTimeout

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.messages import decode
from fadewatch.streaming.query import read_raw_topic, start_query
from fadewatch.streaming.settings import StreamingSettings

from .constants import (
    APP_NAME,
    BUCKETS,
    CHECKPOINT,
    NETWORK_TABLE,
    OUTPUT_SCHEMA,
    PREFIX_TABLE,
    STATE_SCHEMA,
)
from .runs import ReplayRuns
from .transform import bucket_rows
from .updater import BucketUpdater
from .writer import VisibilityWriter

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
        self.prefix_table_path = str(settings.lake_dir / PREFIX_TABLE)
        self.network_table_path = str(settings.lake_dir / NETWORK_TABLE)
        self.checkpoint_path = str(settings.checkpoints_dir / CHECKPOINT)
        runs = ReplayRuns(runs_dir=settings.runs_dir)
        self._runs = runs
        self._updater = BucketUpdater(runs=runs)
        self._writer = VisibilityWriter(
            spark=spark,
            runs=runs,
            prefix_table=self.prefix_table_path,
            network_table=self.network_table_path,
        )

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
            .foreachBatch(self._writer.write_batch)
            .option("checkpointLocation", self.checkpoint_path)
        )

    def visibility(self, *, records: DataFrame) -> DataFrame:
        """Visibility rows: one per watched prefix for each completed minute."""
        rows = bucket_rows(decoded=decode(records=records), runs=self._runs)
        return rows.groupBy("run_id", "collector", "bucket").applyInPandasWithState(
            self._updater,
            OUTPUT_SCHEMA,
            STATE_SCHEMA,
            "append",
            GroupStateTimeout.NoTimeout,
        )
