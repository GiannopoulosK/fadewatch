"""The state job in Spark, from Kafka-shaped records to the Delta table.

The records come from Parquet files instead of Kafka, one file per
micro-batch, so the test controls where batches start and stop.
"""

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, crc32, date_format

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.settings import StreamingSettings
from fadewatch.streaming.state.bucket import bucket_of
from fadewatch.streaming.state.constants import BUCKETS
from fadewatch.streaming.state.job import StateJob

from .state_scenario import EXPECTED, O1, O2, O3, P1, P2, P3, RUN_ID, messages
from .test_state_bucket import write_run

RECORD_SCHEMA = (
    "topic string, partition int, offset long, timestamp timestamp, "
    "key binary, value binary"
)


def make_job(*, spark: SparkSession, tmp_path: Path) -> StateJob:
    write_run(runs_dir=tmp_path / "runs", run_id=RUN_ID, observers=[O1, O2, O3])
    settings = StreamingSettings(
        lake_dir=tmp_path / "lake",
        checkpoints_dir=tmp_path / "checkpoints",
        runs_dir=tmp_path / "runs",
    )
    return StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)


def add_records(*, spark: SparkSession, folder: Path, first: int, last: int) -> None:
    """Write messages first..last-1 as one Parquet file of Kafka records."""
    rows = [
        ("bgp.raw.v1", 0, m.sequence, datetime.now(UTC), m.kafka_key(), m.encode())
        for m in messages()[first:last]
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


def stored(*, spark: SparkSession, job: StateJob) -> DataFrame:
    return spark.read.format("delta").load(job.table_path)


def as_expected(*, table: DataFrame) -> dict[tuple[str, str], int]:
    rows = table.select(
        date_format("minute", "HH:mm").alias("minute"), "prefix", "observers_with_route"
    ).collect()
    return {(r["minute"], r["prefix"]): r["observers_with_route"] for r in rows}


def test_spark_buckets_match_python(spark: SparkSession) -> None:
    prefixes = [P1, P2, P3, "1.0.0.0/24", "203.0.113.0/24"]
    frame = spark.createDataFrame([(p,) for p in prefixes], "prefix string")

    spark_buckets = {
        r["prefix"]: r["bucket"]
        for r in frame.select(
            "prefix", (crc32(col("prefix")) % BUCKETS).alias("bucket")
        ).collect()
    }

    assert spark_buckets == {p: bucket_of(prefix=p) for p in prefixes}


def test_the_scenario_survives_a_restart(spark: SparkSession, tmp_path: Path) -> None:
    job = make_job(spark=spark, tmp_path=tmp_path)
    folder = tmp_path / "records"
    total = len(messages())

    # Two micro-batches, then the query stops: the state is in the checkpoint.
    add_records(spark=spark, folder=folder, first=0, last=9)
    add_records(spark=spark, folder=folder, first=9, last=13)
    run_until_caught_up(spark=spark, job=job, folder=folder)
    assert set(as_expected(table=stored(spark=spark, job=job))) == {
        ("15:40", P1),
        ("15:40", P2),
        ("15:41", P1),
        ("15:41", P2),
        ("15:42", P1),
        ("15:42", P2),
    }

    # A new query on the same checkpoint picks up the saved state.
    add_records(spark=spark, folder=folder, first=13, last=total)
    run_until_caught_up(spark=spark, job=job, folder=folder)

    table = stored(spark=spark, job=job)
    assert table.count() == len(EXPECTED)
    assert as_expected(table=table) == EXPECTED
    row = table.where(
        (col("prefix") == P2) & (col("observers_with_route") == 0)
    ).first()
    assert row is not None
    assert (row["run_id"], row["collector"], row["usable_observers"]) == (
        RUN_ID,
        "rrc00",
        3,
    )
    assert row["visibility"] == 0.0
