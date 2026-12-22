"""Copy one Kafka topic into a Delta table, to prove the versions work together.

This is a smoke test for the Spark image, not part of the pipeline. It uses
every piece the real jobs need: Spark reading Kafka through the Kafka
connector, writing a Delta table, and converting the result to pandas through
Arrow.

Running it again after a stop, or a crash, continues where it left off. The
checkpoint folder records which Kafka offsets each micro-batch covered, and
the Delta table records which micro-batches it has committed, so a batch that
was interrupted is written again exactly once. The summary at the end counts
rows and repeated (topic, partition, offset) combinations, and the job fails
if there are any repeats.

    python -m fadewatch.streaming.version_check \\
        --bootstrap-servers kafka:9092 --topic <topic> \\
        --table /lake/version_check --checkpoint /checkpoints/version_check
"""

import argparse
from importlib.metadata import version

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from .session import create_session

# A Kafka message is identified by where it is stored.
MESSAGE_KEY = ["topic", "partition", "offset"]


def copy_topic(
    *,
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    table: str,
    checkpoint: str,
    max_offsets_per_trigger: int,
) -> None:
    """Append every message not yet copied to the Delta table, then stop."""
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        # Stop instead of skipping when Kafka no longer has messages that
        # were never copied.
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .load()
        .select(
            *MESSAGE_KEY,
            "timestamp",
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("value"),
        )
    )
    query = (
        messages.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        # Process what is in the topic now, in batches, then stop.
        .trigger(availableNow=True)
        .start(table)
    )
    query.awaitTermination()


def summarise(*, spark: SparkSession, table: str) -> int:
    """Print versions and table counts; return the number of repeated messages."""
    copied = spark.read.format("delta").load(table)
    rows = copied.count()
    repeats = rows - copied.select(*MESSAGE_KEY).distinct().count()
    # Converting to pandas goes through Arrow, the third version to check.
    converted = len(copied.toPandas())
    java = spark.sql(
        "SELECT java_method('java.lang.System', 'getProperty', 'java.version')"
    ).first()
    print(f"Spark {spark.version}, Java {java[0] if java else 'unknown'}")
    for package in ("pyspark", "delta-spark", "pyarrow", "pandas"):
        print(f"{package} {version(package)}")
    print(f"rows {rows}, repeated messages {repeats}, rows in pandas {converted}")
    return repeats


def main(*, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Copy one Kafka topic into a Delta table."
    )
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--table", required=True, help="Delta table folder")
    parser.add_argument("--checkpoint", required=True, help="checkpoint folder")
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=10_000,
        help="messages per micro-batch (default: %(default)s)",
    )
    args = parser.parse_args(argv)

    spark = create_session(app_name="version-check")
    try:
        copy_topic(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            table=args.table,
            checkpoint=args.checkpoint,
            max_offsets_per_trigger=args.max_offsets_per_trigger,
        )
        repeats = summarise(spark=spark, table=args.table)
    finally:
        spark.stop()
    return 1 if repeats else 0


if __name__ == "__main__":
    raise SystemExit(main())
