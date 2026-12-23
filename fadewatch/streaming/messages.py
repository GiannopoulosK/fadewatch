"""Decode bgp.raw.v1 records read from Kafka. Shared by the streaming jobs."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import col, lit, substring, when

from fadewatch.contracts.bgp_raw import BgpRawMessage

from .constants import REASON_NO_VALUE, REASON_UNDECODABLE, REASON_UNKNOWN_HEADER


def decode(*, records: DataFrame) -> DataFrame:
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
    header = BgpRawMessage.avro_header()
    size = len(header)
    header_matches = substring(col("value"), 1, size) == lit(bytearray(header))
    message = from_avro(
        substring(col("value"), size + 1, 2**31 - 1),
        BgpRawMessage.avro_schema_json(),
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
