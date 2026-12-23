"""Read bgp.raw.v1 and store every message in bronze.raw_messages, exactly once.

Exactly once comes from two records that move together:
- The checkpoint records which Kafka offsets each micro-batch covers, so after
  a crash Spark repeats the unfinished batch with the same offsets and the
  same batch number.
- Each Delta write carries txnAppId and txnVersion (the batch number). Delta
  keeps the last version committed for each app ID and skips a write it has
  already committed, so a repeated batch adds nothing.

Dead letters go to Kafka after the Delta write. A crash between the two
repeats the batch: Delta skips its part, and the dead letters are sent again.
So no dead letter is lost, but one can arrive twice; its source_offset header
tells copies apart.

Delete the table and its checkpoint together. A new checkpoint means a new
query ID, so its batches are never mistaken for old ones; but it also starts
from the earliest offset again, so a table kept from before would get every
message a second time.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.query import StreamingQuery

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.messages import decode
from fadewatch.streaming.query import (
    checkpoint_query_id,
    read_raw_topic,
    start_query,
)
from fadewatch.streaming.settings import StreamingSettings

from .constants import (
    CHECKPOINT,
    PARTITION_COLUMNS,
    TABLE,
    TXN_APP_ID_PREFIX,
)
from .transform import bronze_rows, dead_letters

logger = logging.getLogger(__name__)


class BronzeJob:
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
        self._txn_app_id: str | None = None

    def start(self, *, available_now: bool) -> StreamingQuery:
        """Start reading. available_now processes what the topic holds now, in
        batches, then stops; otherwise the job keeps running."""
        records = read_raw_topic(
            spark=self._spark, kafka=self._kafka, settings=self._settings
        )
        writer = (
            records.writeStream.queryName("bronze")
            .foreachBatch(self.write_batch)
            .option("checkpointLocation", self.checkpoint_path)
        )
        return start_query(
            writer=writer, settings=self._settings, available_now=available_now
        )

    def write_batch(self, records: DataFrame, batch_id: int, /) -> None:
        """Store one micro-batch. Positional: Spark calls it positionally."""
        decoded = decode(records=records).persist()
        try:
            (
                bronze_rows(decoded=decoded)
                .write.format("delta")
                .mode("append")
                .option("txnAppId", self.txn_app_id())
                .option("txnVersion", batch_id)
                .partitionBy(*PARTITION_COLUMNS)
                .save(self.table_path)
            )
            bad = dead_letters(decoded=decoded)
            if not bad.isEmpty():
                count = bad.count()
                (
                    bad.write.format("kafka")
                    .option("kafka.bootstrap.servers", self._kafka.bootstrap_servers)
                    .option("topic", self._kafka.dead_letter_topic)
                    .save()
                )
                logger.warning(
                    "Batch %d: %d messages sent to %s",
                    batch_id,
                    count,
                    self._kafka.dead_letter_topic,
                )
        finally:
            decoded.unpersist()

    def txn_app_id(self) -> str:
        """The Delta app ID for this checkpoint: prefix plus the query's ID."""
        if self._txn_app_id is None:
            query_id = checkpoint_query_id(
                spark=self._spark, checkpoint_path=self.checkpoint_path
            )
            self._txn_app_id = f"{TXN_APP_ID_PREFIX}-{query_id}"
        return self._txn_app_id
