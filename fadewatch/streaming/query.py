"""What every streaming job does the same way: read bgp.raw.v1, start the
query with the right trigger, and find the query's ID in its checkpoint."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming.readwriter import DataStreamWriter

from fadewatch.integrations.kafka.settings import KafkaSettings

from .constants import CHECKPOINT_METADATA
from .settings import StreamingSettings


def read_raw_topic(
    *, spark: SparkSession, kafka: KafkaSettings, settings: StreamingSettings
) -> DataFrame:
    """bgp.raw.v1 as a stream of Kafka records, from the earliest offset the
    first time and from the checkpoint after that."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("subscribe", kafka.raw_topic)
        .option("startingOffsets", "earliest")
        # Stop instead of skipping if Kafka has dropped messages that were
        # never processed.
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
        .option("minPartitions", settings.kafka_min_partitions)
        .load()
    )


def start_query(
    *,
    writer: DataStreamWriter,
    settings: StreamingSettings,
    available_now: bool,
) -> StreamingQuery:
    """Start the query. available_now processes what the topic holds now, in
    batches, then stops; otherwise the query keeps running."""
    if available_now:
        return writer.trigger(availableNow=True).start()
    interval = f"{settings.trigger_interval_seconds} seconds"
    return writer.trigger(processingTime=interval).start()


def checkpoint_query_id(*, spark: SparkSession, checkpoint_path: str) -> str:
    """The ID Spark wrote into the checkpoint before the query's first batch.

    It stays the same across restarts and changes with a new checkpoint.
    Reading it through Spark works on any storage Spark can read.
    """
    metadata = spark.read.json(f"{checkpoint_path}/{CHECKPOINT_METADATA}").first()
    if metadata is None or not metadata["id"]:
        raise RuntimeError(f"no query ID in {checkpoint_path}")
    return str(metadata["id"])
