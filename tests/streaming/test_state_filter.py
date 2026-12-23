"""The watched-prefix filter in plain pandas: runs everywhere, CI included."""

from pathlib import Path

import pandas as pd

from fadewatch.streaming.state.runs import ReplayRuns
from fadewatch.streaming.state.transform import _watched_rows

from .state_scenario import O1, OWNERS, P1, P2, P3, P6, RUN_ID
from .test_state_bucket import write_run


def test_only_each_runs_own_watched_prefixes_pass(tmp_path: Path) -> None:
    write_run(runs_dir=tmp_path, run_id=RUN_ID, observers=[O1], owners=OWNERS)
    write_run(runs_dir=tmp_path, run_id="other-r1", observers=[O1], owners={P3: 1})
    is_watched = _watched_rows(runs=ReplayRuns(runs_dir=tmp_path))
    run_ids = pd.Series([RUN_ID, RUN_ID, RUN_ID, RUN_ID, "other-r1", "other-r1"])
    prefixes = pd.Series([P1, P2, P3, P6, P3, P1], index=range(10, 16))

    result = is_watched(run_ids, prefixes)

    assert result.tolist() == [True, True, False, False, True, False]
    assert result.dtype == bool
    assert result.index.equals(prefixes.index)
