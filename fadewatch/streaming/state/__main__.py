"""Command line for the state job.

    python -m fadewatch.streaming.state                  keep running
    python -m fadewatch.streaming.state --available-now  catch up, then stop

Kafka is found through KAFKA_* settings, folders (runs/ included) and batch sizes through
STREAMING_* settings.
"""

import argparse
import logging

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.session import create_session
from fadewatch.streaming.settings import StreamingSettings

from .constants import APP_NAME
from .job import StateJob


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Keep the route state and write prefix visibility per minute."
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="process what the topic holds now, then stop",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    # py4j, the bridge to Spark's JVM, logs every call at INFO.
    logging.getLogger("py4j").setLevel(logging.WARNING)

    settings = StreamingSettings()
    spark = create_session(app_name=APP_NAME, driver_memory=settings.driver_memory)
    try:
        job = StateJob(spark=spark, kafka=KafkaSettings(), settings=settings)
        query = job.start(available_now=args.available_now)
        logging.info(
            "State: %s -> %s, %s",
            job.checkpoint_path,
            job.prefix_table_path,
            job.network_table_path,
        )
        query.awaitTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
