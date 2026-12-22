"""The Spark session that every streaming job starts from."""

from pyspark.sql import SparkSession

# Lets Spark read and write Delta tables, and run Delta's SQL commands.
DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def create_session(*, app_name: str) -> SparkSession:
    """Start (or reuse) a Spark session with Delta enabled and UTC times.

    The Kafka connector and Delta JARs must already be on Spark's classpath,
    as they are in the Spark image. Converting to pandas goes through Arrow
    and fails loudly instead of silently taking the slow path.
    """
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
        # The console progress bar only garbles the logs of jobs.
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
