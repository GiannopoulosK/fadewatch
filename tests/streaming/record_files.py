"""Kafka-shaped records in Parquet files, in place of a Kafka topic. Each
file becomes one micro-batch (maxFilesPerTrigger = 1), so a test controls
where batches start and stop."""

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.streaming.state.job import StateJob

from .partitioned import KafkaRecord

RECORD_SCHEMA = (
    "topic string, partition int, offset long, timestamp timestamp, "
    "key binary, value binary"
)


def write_records(
    *,
    spark: SparkSession,
    folder: Path,
    messages: Sequence[BgpRawMessage] = (),
    records: Sequence[KafkaRecord] = (),
    raw_values: Sequence[bytes] = (),
) -> None:
    """Append the messages (in partition 0), the records (in their own
    partitions), then any raw (undecodable) values, as one file."""
    every = [KafkaRecord(partition=0, message=m) for m in messages] + list(records)
    rows = [
        ("bgp.raw.v1", p, m.sequence, datetime.now(UTC), m.kafka_key(), m.encode())
        for p, m in every
    ] + [
        ("bgp.raw.v1", 0, -1, datetime.now(UTC), b"bad", value) for value in raw_values
    ]
    spark.createDataFrame(rows, RECORD_SCHEMA).coalesce(1).write.mode("append").parquet(
        str(folder)
    )


def run_until_caught_up(*, spark: SparkSession, job: StateJob, folder: Path) -> None:
    records = (
        spark.readStream.schema(RECORD_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .parquet(str(folder))
    )
    query = job.writer(records=records).trigger(availableNow=True).start()
    query.awaitTermination()
