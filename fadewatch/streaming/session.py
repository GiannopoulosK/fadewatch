"""The Spark session that every streaming job starts from."""

from pyspark.sql import SparkSession

from .constants import DELTA_CATALOG, DELTA_EXTENSION


def create_session(*, app_name: str, driver_memory: str = "1g") -> SparkSession:
    """Start (or reuse) a Spark session with Delta enabled and UTC times.

    The Kafka connector and Delta JARs must already be on Spark's classpath,
    as they are in the Spark image. Converting to pandas goes through Arrow
    and fails loudly instead of silently taking the slow path.

    driver_memory only takes effect when this call starts Spark; a session
    that is already running keeps its memory.
    """
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
        # The console progress bar only garbles the logs of jobs.
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
