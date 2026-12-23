"""A topic with several partitions: Kafka keeps order only within each one,
and Spark reads them at uneven speeds. The bucket function must still give
the reference result. The first tests run everywhere; the last needs Spark."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from fadewatch.contracts.schemas import MessageType
from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.reference.compare.schemas import Visibility
from fadewatch.reference.schemas import IpVersion
from fadewatch.streaming.settings import StreamingSettings
from fadewatch.streaming.state.bucket import advance
from fadewatch.streaming.state.errors import OutOfOrderError, UnknownPartitionError
from fadewatch.streaming.state.job import StateJob
from fadewatch.streaming.state.schemas import BucketRow, BucketState

from . import random_scenario
from .partitioned import bucket_rows, to_partitions, uneven_batches
from .record_files import run_until_caught_up, write_records
from .test_state_bucket import write_run
from .test_state_crash import assert_same_as_reference

PARTITIONS = 3


def replay(*, batches: list[list[BucketRow]], partitions: int) -> Visibility:
    """Run batches through the bucket function, saving and reloading the
    state between them as Spark does. Each minute may close only once."""
    state = BucketState()
    result: Visibility = {}
    for rows in batches:
        state = BucketState.from_json(data=state.to_json())
        for row in advance(
            state=state,
            rows=rows,
            observers=random_scenario.OBSERVERS,
            partitions=partitions,
            run_id=random_scenario.RUN_ID,
            collector=random_scenario.COLLECTOR,
        ):
            key = (row.prefix, row.minute)
            assert key not in result, f"{key} closed twice"
            result[key] = row.visibility
    return result


@pytest.mark.parametrize("seed", range(25))
def test_partitions_read_at_uneven_speeds_give_the_reference_result(
    seed: int,
) -> None:
    records = to_partitions(messages=random_scenario.messages(), partitions=PARTITIONS)
    batches = [
        bucket_rows(records=batch)
        for batch in uneven_batches(records=records, batches=8, seed=seed)
    ]

    assert replay(batches=batches, partitions=PARTITIONS) == random_scenario.expected()


def test_uneven_batches_really_put_one_partition_ahead() -> None:
    """Guards the test above: in some batch, a partition has delivered a
    marker that another partition has not reached yet."""
    records = to_partitions(messages=random_scenario.messages(), partitions=PARTITIONS)

    ahead = 0
    for seed in range(25):
        for batch in uneven_batches(records=records, batches=8, seed=seed):
            markers = {
                partition: max(
                    (
                        m.sequence
                        for p, m in batch
                        if p == partition and m.peer_ip is None
                    ),
                    default=-1,
                )
                for partition in range(PARTITIONS)
            }
            ahead += len(set(markers.values())) > 1
    assert ahead > 0


def marker(*, sequence: int, partition: int) -> BucketRow:
    return BucketRow(
        message_type=MessageType.MINUTE_END,
        sequence=sequence,
        event_time=datetime(2021, 10, 4, 15, 0, tzinfo=UTC),
        peer_ip=None,
        prefix=None,
        kind=None,
        kafka_partition=partition,
    )


def change(*, sequence: int, partition: int) -> BucketRow:
    return BucketRow(
        message_type=MessageType.SNAPSHOT,
        sequence=sequence,
        event_time=datetime(2021, 10, 4, 15, 0, tzinfo=UTC),
        peer_ip="10.0.0.1",
        prefix="157.240.0.0/24",
        kind="A",
        kafka_partition=partition,
    )


def step(*, state: BucketState, rows: list[BucketRow], partitions: int = 2) -> int:
    output = advance(
        state=state,
        rows=rows,
        observers={IpVersion.V4: frozenset({"10.0.0.1"})},
        partitions=partitions,
        run_id="r",
        collector="rrc00",
    )
    return len(output)


def test_a_minute_closes_only_when_every_partition_has_sent_its_marker() -> None:
    state = BucketState()

    # Partition 0 is ahead: its change and its copy of marker 1 arrive.
    assert step(state=state, rows=[change(sequence=0, partition=0)]) == 0
    assert step(state=state, rows=[marker(sequence=1, partition=0)]) == 0
    assert [row.sequence for row in state.waiting] == [0, 1]
    assert state.routes == {}

    # Partition 1's copy arrives: the minute closes, with the change applied.
    assert step(state=state, rows=[marker(sequence=1, partition=1)]) == 1
    assert state.waiting == []
    assert state.routes == {"157.240.0.0/24": {"10.0.0.1"}}
    assert state.applied_through == 1


def test_order_is_checked_within_each_partition_only() -> None:
    state = BucketState()
    step(state=state, rows=[change(sequence=5, partition=0)])
    # Smaller, but from another partition: fine.
    step(state=state, rows=[change(sequence=3, partition=1)])

    with pytest.raises(OutOfOrderError, match="4 arrived after 5 in partition 0"):
        step(state=state, rows=[change(sequence=4, partition=0)])


def test_a_partition_the_run_does_not_count_stops_the_job() -> None:
    with pytest.raises(UnknownPartitionError, match="partition 2, but the run's"):
        step(state=BucketState(), rows=[change(sequence=0, partition=2)])


def test_spark_gives_the_reference_result_from_uneven_partitions(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_run(
        runs_dir=tmp_path / "runs",
        run_id=random_scenario.RUN_ID,
        observers=random_scenario.ALL_OBSERVERS,
        owners=random_scenario.OWNERS,
        partitions=PARTITIONS,
    )
    records = to_partitions(messages=random_scenario.messages(), partitions=PARTITIONS)
    for batch in uneven_batches(records=records, batches=6, seed=3):
        write_records(spark=spark, folder=tmp_path / "records", records=batch)
    settings = StreamingSettings(
        lake_dir=tmp_path / "lake",
        checkpoints_dir=tmp_path / "checkpoints",
        runs_dir=tmp_path / "runs",
    )
    job = StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)

    run_until_caught_up(spark=spark, job=job, folder=tmp_path / "records")

    assert_same_as_reference(spark=spark, job=job)
