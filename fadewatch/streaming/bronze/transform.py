"""Turn decoded Kafka records into bronze rows and dead letters. Plain
DataFrame transformations, with no reading or writing, so they can be tested
on a DataFrame built by hand."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import (
    array,
    col,
    current_timestamp,
    encode,
    lit,
    struct,
    to_date,
)


def bronze_rows(*, decoded: DataFrame) -> DataFrame:
    """The messages that decoded: where Kafka stored each one, its fields, the
    UTC date of its event (a partition column), and when bronze stored it."""
    return decoded.where(col("dead_letter_reason").isNull()).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        col("key").cast("string").alias("kafka_key"),
        "message.*",
        to_date(col("message.event_time")).alias("event_date"),
        current_timestamp().alias("stored_at"),
    )


def dead_letters(*, decoded: DataFrame) -> DataFrame:
    """The messages that did not decode, ready for Kafka's sink: the original
    key and bytes, with the reason and the original position as headers."""

    def header(*, name: str, value: Column) -> Column:
        return struct(lit(name).alias("key"), encode(value, "UTF-8").alias("value"))

    return decoded.where(col("dead_letter_reason").isNotNull()).select(
        col("key"),
        col("value"),
        array(
            header(name="reason", value=col("dead_letter_reason")),
            header(name="source_topic", value=col("kafka_topic")),
            header(
                name="source_partition", value=col("kafka_partition").cast("string")
            ),
            header(name="source_offset", value=col("kafka_offset").cast("string")),
        ).alias("headers"),
    )
