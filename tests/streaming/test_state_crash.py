"""Crash the state job partway and check that a restart gives the same
results as the reference rules: no missing, repeated or wrong rows."""

import os
import signal
import subprocess  # nosec B404: starts this project's own test runner
import sys
import time
from pathlib import Path
from typing import Any

import pytest
from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.reference.compare.compare import differences
from fadewatch.reference.compare.pipeline import read_pipeline
from fadewatch.reference.rules import ip_version
from fadewatch.streaming.settings import StreamingSettings
from fadewatch.streaming.state.job import StateJob
from fadewatch.streaming.state.runs import ReplayRuns
from fadewatch.streaming.state.writer import VisibilityWriter

from .random_scenario import (
    ALL_OBSERVERS,
    MINUTES,
    NETWORK_FAMILIES,
    OBSERVERS,
    OWNERS,
    RUN_ID,
    expected,
    messages,
)
from .record_files import run_until_caught_up, write_records
from .test_state_bucket import write_run

FILES = 10
APP_ROOT = Path(__file__).resolve().parents[2]


def prepare(*, spark: SparkSession, tmp_path: Path) -> StreamingSettings:
    """The random replay as FILES record files, and the run's metadata."""
    write_run(
        runs_dir=tmp_path / "runs",
        run_id=RUN_ID,
        observers=ALL_OBSERVERS,
        owners=OWNERS,
    )
    all_messages = messages()
    size = -(-len(all_messages) // FILES)
    for first in range(0, len(all_messages), size):
        write_records(
            spark=spark,
            folder=tmp_path / "records",
            messages=all_messages[first : first + size],
        )
    return StreamingSettings(
        lake_dir=tmp_path / "lake",
        checkpoints_dir=tmp_path / "checkpoints",
        runs_dir=tmp_path / "runs",
    )


def assert_same_as_reference(*, spark: SparkSession, job: StateJob) -> None:
    prefixes: DataFrame = spark.read.format("delta").load(job.prefix_table_path)
    keys = prefixes.select("run_id", "collector", "prefix", "minute").distinct()
    # Counted on the table: the comparison below would hide a repeated row.
    assert prefixes.count() == keys.count() == len(OWNERS) * MINUTES
    pipeline = read_pipeline(
        spark=spark, table_path=job.prefix_table_path, run_id=RUN_ID
    )
    assert differences(reference=expected(), pipeline=pipeline) == []
    # Each row names its prefix's family and counts that family's observers.
    families = {
        (r["prefix"], r["ip_version"], r["usable_observers"])
        for r in prefixes.select("prefix", "ip_version", "usable_observers")
        .distinct()
        .collect()
    }
    assert families == {
        (prefix, ip_version(prefix=prefix), len(OBSERVERS[ip_version(prefix=prefix)]))
        for prefix in OWNERS
    }
    network: DataFrame = spark.read.format("delta").load(job.network_table_path)
    network_keys = network.select(
        "run_id", "collector", "asn", "ip_version", "minute"
    ).distinct()
    # One row per network, address family and minute.
    assert network.count() == network_keys.count() == NETWORK_FAMILIES * MINUTES


def finished_batches(*, job: StateJob) -> int:
    """Batches the checkpoint marks as done: one file per batch, named by its
    number (Spark also writes a .crc checksum next to each)."""
    commits = Path(job.checkpoint_path) / "commits"
    if not commits.is_dir():
        return 0
    return sum(1 for path in commits.iterdir() if path.name.isdigit())


def start_runner(*, tmp_path: Path, log: Any) -> subprocess.Popen[bytes]:
    folders = ("records", "lake", "checkpoints", "runs")
    arguments = [arg for name in folders for arg in (f"--{name}", str(tmp_path / name))]
    return subprocess.Popen(  # nosec B603: fixed command, no shell
        [sys.executable, "-m", "tests.streaming.state_on_files", *arguments],
        cwd=APP_ROOT,
        stdout=log,
        stderr=log,
        # Its own process group, so the kill also reaches Spark's JVM.
        start_new_session=True,
    )


def test_a_killed_job_gives_the_same_results_after_a_restart(
    spark: SparkSession, tmp_path: Path
) -> None:
    settings = prepare(spark=spark, tmp_path=tmp_path)
    job = StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)

    with (tmp_path / "runner.log").open("wb") as log:
        runner = start_runner(tmp_path=tmp_path, log=log)
        deadline = time.monotonic() + 120
        while finished_batches(job=job) < 3:
            assert runner.poll() is None, "the job ended before it could be killed"
            assert time.monotonic() < deadline, "the job made no progress"
            time.sleep(0.2)
        os.killpg(runner.pid, signal.SIGKILL)
        runner.wait()
        killed_after = finished_batches(job=job)

        restarted = start_runner(tmp_path=tmp_path, log=log)
        assert restarted.wait(timeout=150) == 0

    assert killed_after < FILES
    # Not always FILES batches: if the kill lands after Spark's file source
    # has logged the next file but before the batch's offsets are written,
    # the restart treats that file as seen and its first batch reads two.
    # Every file is still read once, which the comparison below proves.
    assert finished_batches(job=job) > killed_after
    assert_same_as_reference(spark=spark, job=job)


class SimulatedCrashError(RuntimeError):
    pass


class CrashBetweenTables(VisibilityWriter):
    """Dies in one batch after the prefix table is written and before the
    network table is, so neither that table nor the checkpoint records it."""

    def __init__(self, *, crash_batch: int, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._crash_batch = crash_batch
        self._batch = -1

    def write_batch(self, rows: DataFrame, batch_id: int, /) -> None:
        self._batch = batch_id
        super().write_batch(rows, batch_id)

    def _merge(self, *, path: str, **kwargs: Any) -> None:
        if self._batch == self._crash_batch and path == self._network_table:
            raise SimulatedCrashError("crash between the two tables")
        super()._merge(path=path, **kwargs)


def test_a_crash_between_the_two_tables_is_repaired_by_the_restart(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = prepare(spark=spark, tmp_path=tmp_path)
    job = StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)
    crashing = CrashBetweenTables(
        crash_batch=4,
        spark=spark,
        runs=ReplayRuns(runs_dir=settings.runs_dir),
        prefix_table=job.prefix_table_path,
        network_table=job.network_table_path,
    )
    monkeypatch.setattr(job, "_writer", crashing)

    with pytest.raises(StreamingQueryException, match="crash between the two tables"):
        run_until_caught_up(spark=spark, job=job, folder=tmp_path / "records")
    assert finished_batches(job=job) == 4

    restarted = StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)
    run_until_caught_up(spark=spark, job=restarted, folder=tmp_path / "records")

    assert finished_batches(job=restarted) == FILES
    assert_same_as_reference(spark=spark, job=restarted)
