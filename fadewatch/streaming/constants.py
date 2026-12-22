# Lets Spark read and write Delta tables, and run Delta's SQL commands.
DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

# A Kafka message is identified by where it is stored.
KAFKA_MESSAGE_KEY = ["topic", "partition", "offset"]
