from collections.abc import Iterable, Iterator
from typing import Any

import pandas as pd
from pyspark.sql.streaming.state import GroupState

from .bucket import advance
from .runs import ReplayRuns
from .schemas import BucketRow, BucketState, VisibilityRow


class BucketUpdater:
    """The function Spark calls once per micro-batch for each bucket that has
    new rows.

    A class rather than a method of the job: Spark sends the function to its
    Python workers, and the job holds the Spark session, which cannot travel.
    """

    def __init__(self, *, runs: ReplayRuns) -> None:
        self._runs = runs

    # Spark calls it positionally with (key, frames, state).
    def __call__(
        self, key: tuple[Any, ...], frames: Iterable[pd.DataFrame], state: GroupState, /
    ) -> Iterator[pd.DataFrame]:
        run_id, collector = str(key[0]), str(key[1])
        saved = (
            BucketState.from_json(data=state.get[0]) if state.exists else BucketState()
        )
        # Spark does not keep the original order inside a group: restore it.
        rows = pd.concat(list(frames), ignore_index=True).sort_values(
            "sequence", kind="stable"
        )
        output = advance(
            state=saved,
            rows=rows[list(BucketRow._fields)].itertuples(
                index=False, name="BucketRow"
            ),
            observers=self._runs.observers(run_id=run_id),
            partitions=self._runs.partitions(run_id=run_id),
            run_id=run_id,
            collector=collector,
        )
        state.update((saved.to_json(),))
        if output:
            yield pd.DataFrame(output, columns=list(VisibilityRow._fields))
