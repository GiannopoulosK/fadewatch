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

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.settings import StreamingSettings

from .constants import (
    CHECKPOINT,
    CHECKPOINT_METADATA,
    PARTITION_COLUMNS,
    TABLE,
    TXN_APP_ID_PREFIX,
)
from .transform import bronze_rows, dead_letters, decode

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
        self._schema_json = BgpRawMessage.avro_schema_json()
        self._header = BgpRawMessage.avro_header()
        self._txn_app_id: str | None = None

    def start(self, *, available_now: bool) -> StreamingQuery:
        """Start reading. available_now processes what the topic holds now, in
        batches, then stops; otherwise the job keeps running."""
        records = (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._kafka.bootstrap_servers)
            .option("subscribe", self._kafka.raw_topic)
            .option("startingOffsets", "earliest")
            # Stop instead of skipping if Kafka has dropped messages that were
            # never stored.
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", self._settings.max_offsets_per_trigger)
            .option("minPartitions", self._settings.kafka_min_partitions)
            .load()
        )
        writer = (
            records.writeStream.queryName("bronze")
            .foreachBatch(self.write_batch)
            .option("checkpointLocation", self.checkpoint_path)
        )
        if available_now:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(
                processingTime=f"{self._settings.trigger_interval_seconds} seconds"
            )
        return writer.start()

    def write_batch(self, records: DataFrame, batch_id: int, /) -> None:
        """Store one micro-batch. Positional: Spark calls it positionally."""
        decoded = decode(
            records=records, schema_json=self._schema_json, header=self._header
        ).persist()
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
        """The Delta app ID for this checkpoint: prefix plus the query's ID.

        Spark writes the query ID into the checkpoint before the first batch
        and keeps it across restarts. Reading it through Spark works on any
        storage Spark can read, local or cloud.
        """
        if self._txn_app_id is None:
            metadata = self._spark.read.json(
                f"{self.checkpoint_path}/{CHECKPOINT_METADATA}"
            ).first()
            if metadata is None or not metadata["id"]:
                raise RuntimeError(f"no query ID in {self.checkpoint_path}")
            self._txn_app_id = f"{TXN_APP_ID_PREFIX}-{metadata['id']}"
        return self._txn_app_id
