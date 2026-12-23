# Lets Spark read and write Delta tables, and run Delta's SQL commands.
DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

# A Kafka message is identified by where it is stored.
KAFKA_MESSAGE_KEY = ["topic", "partition", "offset"]

# The file in a checkpoint folder that holds the streaming query's ID.
CHECKPOINT_METADATA = "metadata"

# Why a message cannot be decoded (the dead-letter reason).
REASON_NO_VALUE = "no value"
REASON_UNKNOWN_HEADER = "does not start with the bgp.raw.v1 header"
REASON_UNDECODABLE = "not a valid bgp.raw.v1 record"
