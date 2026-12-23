"""The state job in Spark, from Kafka-shaped records to the Delta tables.

The records come from Parquet files instead of Kafka, one file per
micro-batch, so the test controls where batches start and stop.
"""

import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, crc32, date_format

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.settings import StreamingSettings
from fadewatch.streaming.state.bucket import bucket_of
from fadewatch.streaming.state.constants import BUCKETS, OUTPUT_SCHEMA
from fadewatch.streaming.state.errors import MissingOwnerError
from fadewatch.streaming.state.job import StateJob
from fadewatch.streaming.state.runs import ReplayRuns
from fadewatch.streaming.state.writer import VisibilityWriter

from .state_scenario import (
    COLLECTOR,
    EXPECTED,
    O1,
    O2,
    O3,
    OWNERS,
    P1,
    P2,
    P3,
    RUN_ID,
    messages,
)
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
    return spark.read.format("delta").load(job.prefix_table_path)


def networks(*, spark: SparkSession, job: StateJob) -> DataFrame:
    return spark.read.format("delta").load(job.network_table_path)


def run_whole_scenario(*, spark: SparkSession, job: StateJob, folder: Path) -> None:
    add_records(spark=spark, folder=folder, first=0, last=len(messages()))
    run_until_caught_up(spark=spark, job=job, folder=folder)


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
    assert row["asn"] == OWNERS[P2]


def test_each_network_gets_a_row_per_minute(
    spark: SparkSession, tmp_path: Path
) -> None:
    job = make_job(spark=spark, tmp_path=tmp_path)
    run_whole_scenario(spark=spark, job=job, folder=tmp_path / "records")

    rows = (
        networks(spark=spark, job=job)
        .select(date_format("minute", "HH:mm").alias("minute"), "*")
        .collect()
    )

    # Each network owns one prefix here, so its row repeats that prefix's value.
    got = {
        (r[0], r["network"]): (
            r["prefixes"],
            r["prefixes_with_no_route"],
            r["min_visibility"],
            r["mean_visibility"],
            r["usable_observers"],
        )
        for r in rows
    }
    names = {P1: "Facebook", P2: "Google"}
    assert got == {
        (minute, names[prefix]): (1, int(seen == 0), seen / 3, seen / 3, 3)
        for (minute, prefix), seen in EXPECTED.items()
    }
    assert {r["asn"] for r in rows} == {32934, 15169}


def test_a_new_checkpoint_replaces_rows_instead_of_adding(
    spark: SparkSession, tmp_path: Path
) -> None:
    job = make_job(spark=spark, tmp_path=tmp_path)
    folder = tmp_path / "records"
    run_whole_scenario(spark=spark, job=job, folder=folder)

    # Losing the checkpoint replays everything from the first message.
    shutil.rmtree(job.checkpoint_path)
    run_until_caught_up(spark=spark, job=job, folder=folder)

    assert stored(spark=spark, job=job).count() == len(EXPECTED)
    assert networks(spark=spark, job=job).count() == len(EXPECTED)
    assert as_expected(table=stored(spark=spark, job=job)) == EXPECTED


def batch(*, spark: SparkSession, visible: int) -> DataFrame:
    minute = datetime(2021, 10, 4, 15, 40)
    rows = [
        (RUN_ID, COLLECTOR, P1, minute, visible, 3, visible / 3),
        (RUN_ID, COLLECTOR, P2, minute, 3, 3, 1.0),
    ]
    return spark.createDataFrame(rows, OUTPUT_SCHEMA)


def make_writer(
    *, spark: SparkSession, tmp_path: Path, owners: dict[str, int]
) -> VisibilityWriter:
    write_run(
        runs_dir=tmp_path / "runs", run_id=RUN_ID, observers=[O1, O2, O3], owners=owners
    )
    return VisibilityWriter(
        spark=spark,
        runs=ReplayRuns(runs_dir=tmp_path / "runs"),
        prefix_table=str(tmp_path / "prefix"),
        network_table=str(tmp_path / "network"),
    )


def test_writing_a_minute_again_replaces_its_rows(
    spark: SparkSession, tmp_path: Path
) -> None:
    writer = make_writer(spark=spark, tmp_path=tmp_path, owners=OWNERS)

    writer.write_batch(batch(spark=spark, visible=3), 0)
    writer.write_batch(batch(spark=spark, visible=1), 0)

    table = spark.read.format("delta").load(str(tmp_path / "prefix"))
    assert table.count() == 2
    assert as_expected(table=table) == {("15:40", P1): 1, ("15:40", P2): 3}
    network = spark.read.format("delta").load(str(tmp_path / "network"))
    assert network.count() == 2


def test_a_prefix_without_an_owner_stops_the_job(
    spark: SparkSession, tmp_path: Path
) -> None:
    writer = make_writer(spark=spark, tmp_path=tmp_path, owners={P1: 32934})

    with pytest.raises(MissingOwnerError, match="prefixes without an owner"):
        writer.write_batch(batch(spark=spark, visible=3), 0)
