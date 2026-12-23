"""Write each micro-batch of visibility rows to the silver and gold tables.

Both writes are Delta MERGEs on the table's key: a row whose key is already
there is replaced, a new one inserted. Writing the same minute again, after a
crash or from a new checkpoint, therefore never adds a second copy.

Every minute is complete within one micro-batch: every bucket receives the
same copies of a MINUTE_END marker, so all buckets close a minute in the
same batch. So the network rows can be computed from the batch alone.
"""

from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    broadcast,
    col,
    count,
    lit,
    max as max_,
    min as min_,
    sum as sum_,
)

from .constants import (
    NETWORK_KEY,
    NETWORK_TABLE_SCHEMA,
    PARTITION_COLUMNS,
    PREFIX_KEY,
    PREFIX_TABLE_SCHEMA,
)
from .errors import MissingOwnerError
from .runs import ReplayRuns


class VisibilityWriter:
    def __init__(
        self,
        *,
        spark: SparkSession,
        runs: ReplayRuns,
        prefix_table: str,
        network_table: str,
    ) -> None:
        self._spark = spark
        self._runs = runs
        self._prefix_table = prefix_table
        self._network_table = network_table

    def write_batch(self, rows: DataFrame, batch_id: int, /) -> None:
        """Merge one micro-batch. Positional: Spark calls it positionally."""
        # Each action on the batch would otherwise run the stateful step again.
        rows = rows.persist()
        try:
            run_ids = sorted(
                str(r["run_id"]) for r in rows.select("run_id").distinct().collect()
            )
            if not run_ids:
                return  # no minute was completed in this batch
            prefixes = self._with_owners(rows=rows, run_ids=run_ids)
            self._merge(
                path=self._prefix_table,
                schema=PREFIX_TABLE_SCHEMA,
                source=prefixes,
                keys=PREFIX_KEY,
                run_ids=run_ids,
            )
            self._merge(
                path=self._network_table,
                schema=NETWORK_TABLE_SCHEMA,
                source=_networks(prefixes=prefixes),
                keys=NETWORK_KEY,
                run_ids=run_ids,
            )
        finally:
            rows.unpersist()

    def _with_owners(self, *, rows: DataFrame, run_ids: list[str]) -> DataFrame:
        """Add each prefix's network (asn and name). A prefix without an owner
        stops the job rather than going missing from the network table."""
        owners = [
            (run_id, prefix, asn, self._runs.network_names(run_id=run_id).get(asn))
            for run_id in run_ids
            for prefix, asn in self._runs.owners(run_id=run_id).items()
        ]
        unnamed = sorted(
            {(run_id, asn) for run_id, _, asn, name in owners if name is None}
        )
        if unnamed:
            raise MissingOwnerError(message=f"networks without a name: {unnamed}")
        owner_frame = self._spark.createDataFrame(
            owners, "run_id string, prefix string, asn long, network string"
        )
        prefixes = rows.join(broadcast(owner_frame), ["run_id", "prefix"], "left")
        missing = (
            prefixes.where(col("asn").isNull())
            .select("run_id", "prefix")
            .limit(5)
            .collect()
        )
        if missing:
            raise MissingOwnerError(
                message=f"prefixes without an owner: {[tuple(r) for r in missing]}"
            )
        return prefixes

    def _merge(
        self,
        *,
        path: str,
        schema: str,
        source: DataFrame,
        keys: list[str],
        run_ids: list[str],
    ) -> None:
        table = self._table(path=path, schema=schema)
        # Only the table's columns, in its order; extra ones would be refused.
        source = source.select(*table.toDF().columns)
        bounds = source.agg(min_("minute"), max_("minute")).first()
        if bounds is None or bounds[0] is None:
            return
        matches: Column = reduce(
            lambda left, right: left & right,
            [col(f"target.{key}") == col(f"source.{key}") for key in keys],
        )
        # Literal limits let Delta skip files of other runs and minutes
        # instead of reading the whole table for every batch.
        matches = (
            matches
            & col("target.run_id").isin(run_ids)
            & col("target.minute").between(lit(bounds[0]), lit(bounds[1]))
        )
        (
            table.alias("target")
            .merge(source.alias("source"), matches)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def _table(self, *, path: str, schema: str) -> DeltaTable:
        columns = self._spark.createDataFrame([], schema).schema
        return (
            DeltaTable.createIfNotExists(self._spark)
            .location(path)
            .addColumns(columns)
            .partitionedBy(*PARTITION_COLUMNS)
            .execute()
        )


def _networks(*, prefixes: DataFrame) -> DataFrame:
    """One row per network, address family and minute, from that minute's
    prefix rows."""
    return prefixes.groupBy(
        "run_id", "collector", "asn", "network", "ip_version", "minute"
    ).agg(
        count("*").cast("int").alias("prefixes"),
        sum_((col("observers_with_route") == 0).cast("int"))
        .cast("int")
        .alias("prefixes_with_no_route"),
        avg("visibility").alias("mean_visibility"),
        min_("visibility").alias("min_visibility"),
        max_("usable_observers").alias("usable_observers"),
    )
