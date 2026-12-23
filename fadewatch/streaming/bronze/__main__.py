"""Command line for the bronze job.

    python -m fadewatch.streaming.bronze                  keep running
    python -m fadewatch.streaming.bronze --available-now  catch up, then stop

Kafka is found through KAFKA_* settings, folders and batch sizes through
STREAMING_* settings.
"""

import argparse
import logging

from fadewatch.integrations.kafka.settings import KafkaSettings
from fadewatch.streaming.session import create_session
from fadewatch.streaming.settings import StreamingSettings

from .constants import APP_NAME
from .job import BronzeJob


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Store every bgp.raw.v1 message in bronze.raw_messages."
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
        job = BronzeJob(spark=spark, kafka=KafkaSettings(), settings=settings)
        query = job.start(available_now=args.available_now)
        logging.info("Bronze: %s -> %s", job.checkpoint_path, job.table_path)
        query.awaitTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
