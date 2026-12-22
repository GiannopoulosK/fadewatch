"""Turn Kafka records into bronze rows and dead letters. Plain DataFrame
transformations, with no reading or writing, so they can be tested on a
DataFrame built by hand."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import (
    array,
    col,
    current_timestamp,
    encode,
    lit,
    struct,
    substring,
    to_date,
    when,
)

from .constants import REASON_NO_VALUE, REASON_UNDECODABLE, REASON_UNKNOWN_HEADER


def decode(*, records: DataFrame, schema_json: str, header: bytes) -> DataFrame:
    """Decode Kafka records (topic, partition, offset, timestamp, key, value).

    Returns the Kafka columns, the decoded `message` struct, and
    `dead_letter_reason`, which is null for every message that decoded.

    The header is checked before decoding: Avro binary holds only values, so
    bytes written with another schema could decode into plausible nonsense.
    PERMISSIVE mode keeps one bad record from failing the whole batch. It
    returns a struct whose fields are all null, not a null struct, so a
    failed decode shows as a null run_id, which the schema never allows.

    Not caught here: bytes left over after a valid record (Spark ignores
    them; the Python decoder refuses them), and the contract's rules across
    fields, which only the Python model checks.
    """
    size = len(header)
    header_matches = substring(col("value"), 1, size) == lit(bytearray(header))
    message = from_avro(
        substring(col("value"), size + 1, 2**31 - 1),
        schema_json,
        {"mode": "PERMISSIVE"},
    )
    reason: Column = (
        when(col("value").isNull(), REASON_NO_VALUE)
        .when(~header_matches, REASON_UNKNOWN_HEADER)
        .when(message.getField("run_id").isNull(), REASON_UNDECODABLE)
    )
    return records.select(
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key"),
        col("value"),
        message.alias("message"),
        reason.alias("dead_letter_reason"),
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
