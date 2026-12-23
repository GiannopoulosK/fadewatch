"""Run the state job over Parquet record files until it has caught up.

The crash test starts this as a separate process so that it can kill it.

    python -m tests.streaming.state_on_files --records R --lake L \\
        --checkpoints C --runs U
"""

import argparse
from pathlib import Path

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.session import create_session
from fadewatch.streaming.settings import StreamingSettings
from fadewatch.streaming.state.job import StateJob

from .record_files import run_until_caught_up


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    for name in ("records", "lake", "checkpoints", "runs"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args(argv)
    spark = create_session(app_name="state-on-files")
    try:
        settings = StreamingSettings(
            lake_dir=args.lake, checkpoints_dir=args.checkpoints, runs_dir=args.runs
        )
        job = StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)
        run_until_caught_up(spark=spark, job=job, folder=args.records)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
