import json
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.schemas import MessageType, Source
from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.bronze.constants import (
    REASON_NO_VALUE,
    REASON_UNDECODABLE,
    REASON_UNKNOWN_HEADER,
    TXN_APP_ID_PREFIX,
)
from fadewatch.streaming.bronze.job import BronzeJob
from fadewatch.streaming.bronze.transform import bronze_rows, dead_letters, decode
from fadewatch.streaming.settings import StreamingSettings

RECORD_SCHEMA = (
    "topic string, partition int, offset long, timestamp timestamp, "
    "key binary, value binary"
)
EVENT = datetime(2021, 10, 4, 15, 43, 7, 123456, tzinfo=UTC)


def message(*, sequence: int) -> BgpRawMessage:
    return BgpRawMessage(
        run_id="test-r1",
        source=Source.RIS_MRT,
        message_type=MessageType.UPDATE,
        collector="rrc00",
        peer_ip="193.0.0.56",
        peer_asn=3333,
        peer_state=None,
        event_time=EVENT,
        ingest_time=datetime(2026, 12, 22, 16, 0, tzinfo=UTC),
        sequence=sequence,
        announcements=["157.240.0.0/16"],
        withdrawals=[],
        as_path="3333 32934",
        origin_asns=[32934],
    )


def records(
    *, spark: SparkSession, values: Sequence[bytes | None], first_offset: int = 0
) -> DataFrame:
    rows: list[tuple[Any, ...]] = [
        ("bgp.raw.v1", 0, first_offset + n, EVENT, b"key", value)
        for n, value in enumerate(values)
    ]
    return spark.createDataFrame(rows, RECORD_SCHEMA)


def decoded(*, spark: SparkSession, values: Sequence[bytes | None]) -> DataFrame:
    return decode(
        records=records(spark=spark, values=values),
        schema_json=BgpRawMessage.avro_schema_json(),
        header=BgpRawMessage.avro_header(),
    )


def test_valid_messages_decode(spark: SparkSession) -> None:
    payload = message(sequence=7).encode()

    row = decoded(spark=spark, values=[payload]).first()

    assert row is not None
    assert row["dead_letter_reason"] is None
    assert row["message"]["sequence"] == 7
    assert row["message"]["message_type"] == "UPDATE"
    assert row["message"]["announcements"] == ["157.240.0.0/16"]


def test_each_kind_of_bad_message_gets_its_reason(spark: SparkSession) -> None:
    good = message(sequence=1).encode()
    header = BgpRawMessage.avro_header()
    values = [
        None,
        b"plain text, not avro",
        b"\xc3\x01" + b"\x00" * 8 + good[10:],  # another schema's fingerprint
        header + b"\xff\xff\xff\xff\xff",  # right header, garbage record
        good[:15],  # cut short
    ]

    reasons = [
        row["dead_letter_reason"]
        for row in decoded(spark=spark, values=values).orderBy("kafka_offset").collect()
    ]

    assert reasons == [
        REASON_NO_VALUE,
        REASON_UNKNOWN_HEADER,
        REASON_UNKNOWN_HEADER,
        REASON_UNDECODABLE,
        REASON_UNDECODABLE,
    ]


def test_bronze_rows_flatten_the_message(spark: SparkSession) -> None:
    values = [message(sequence=1).encode(), b"bad"]

    rows = bronze_rows(decoded=decoded(spark=spark, values=values))

    assert rows.columns == [
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "kafka_key",
        *BgpRawMessage.model_fields,
        "event_date",
        "stored_at",
    ]
    collected = rows.collect()
    assert len(collected) == 1
    assert collected[0]["kafka_key"] == "key"
    assert collected[0]["event_date"] == date(2021, 10, 4)
    assert collected[0]["run_id"] == "test-r1"


def test_dead_letters_keep_the_bytes_and_say_why(spark: SparkSession) -> None:
    values = [message(sequence=1).encode(), b"bad"]

    letters = dead_letters(decoded=decoded(spark=spark, values=values)).collect()

    assert len(letters) == 1
    assert bytes(letters[0]["value"]) == b"bad"
    headers = {h["key"]: bytes(h["value"]).decode() for h in letters[0]["headers"]}
    assert headers == {
        "reason": REASON_UNKNOWN_HEADER,
        "source_topic": "bgp.raw.v1",
        "source_partition": "0",
        "source_offset": "1",
    }


def make_job(
    *, spark: SparkSession, tmp_path: Path, query_id: str, checkpoints: str = "c1"
) -> BronzeJob:
    settings = StreamingSettings(
        lake_dir=tmp_path / "lake", checkpoints_dir=tmp_path / checkpoints
    )
    job = BronzeJob(spark=spark, kafka=KafkaSettings(), settings=settings)
    # Spark writes this file when a query starts; the test writes it by hand.
    checkpoint = Path(job.checkpoint_path)
    checkpoint.mkdir(parents=True)
    (checkpoint / "metadata").write_text(json.dumps({"id": query_id}))
    return job


def table(*, spark: SparkSession, job: BronzeJob) -> DataFrame:
    return spark.read.format("delta").load(job.table_path)


def test_a_repeated_batch_adds_nothing(spark: SparkSession, tmp_path: Path) -> None:
    job = make_job(spark=spark, tmp_path=tmp_path, query_id="q1")
    first = records(
        spark=spark, values=[message(sequence=n).encode() for n in range(3)]
    )
    second = records(spark=spark, values=[message(sequence=3).encode()], first_offset=3)

    job.write_batch(first, 0)
    job.write_batch(first, 0)  # a crash made Spark run batch 0 again
    job.write_batch(second, 1)

    stored = table(spark=spark, job=job)
    assert stored.count() == 4
    assert stored.select("kafka_offset").distinct().count() == 4


def test_a_new_checkpoint_is_not_mistaken_for_the_old_one(
    spark: SparkSession, tmp_path: Path
) -> None:
    old = make_job(spark=spark, tmp_path=tmp_path, query_id="q-old")
    new = make_job(spark=spark, tmp_path=tmp_path, query_id="q-new", checkpoints="c2")
    assert old.table_path == new.table_path

    old.write_batch(records(spark=spark, values=[message(sequence=0).encode()]), 0)
    # The new query numbers its batches from 0 again. With a fixed app ID,
    # Delta would think batch 0 was already written and drop it.
    new.write_batch(
        records(spark=spark, values=[message(sequence=1).encode()], first_offset=1),
        0,
    )

    assert new.txn_app_id() == f"{TXN_APP_ID_PREFIX}-q-new"
    assert table(spark=spark, job=new).count() == 2


def test_table_is_partitioned_by_run_and_date(
    spark: SparkSession, tmp_path: Path
) -> None:
    job = make_job(spark=spark, tmp_path=tmp_path, query_id="q1")

    job.write_batch(records(spark=spark, values=[message(sequence=0).encode()]), 0)

    partition = Path(job.table_path) / "run_id=test-r1" / "event_date=2021-10-04"
    assert partition.is_dir()
