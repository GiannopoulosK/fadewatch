"""The bucket function in plain Python: runs everywhere, CI included."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pandas as pd
import pytest
from pyspark.sql.streaming.state import GroupState

from fadewatch.contracts.schemas import MessageType
from fadewatch.producers.replay.runs import load_incident, write_metadata
from fadewatch.producers.replay.schemas import RunMetadata, RunStatus
from fadewatch.reference.rules import ip_version
from fadewatch.reference.schemas import IpVersion
from fadewatch.streaming.state.bucket import advance, bucket_of
from fadewatch.streaming.state.constants import BUCKETS
from fadewatch.streaming.state.errors import (
    OutOfOrderError,
    RunMetadataError,
    StateLayoutError,
)
from fadewatch.streaming.state.runs import ReplayRuns
from fadewatch.streaming.state.schemas import BucketRow, BucketState
from fadewatch.streaming.state.updater import BucketUpdater

from .state_scenario import (
    COLLECTOR,
    EXPECTED,
    O1,
    O2,
    O3,
    OBSERVERS,
    OWNERS,
    P1,
    P2,
    P3,
    RUN_ID,
    bucket_rows,
)

INCIDENTS = Path(__file__).parents[2] / "evaluation" / "incidents"


def run(
    *, rows: list[BucketRow], state: BucketState | None = None
) -> dict[tuple[str, str], int]:
    output = advance(
        state=state if state is not None else BucketState(),
        rows=rows,
        observers=OBSERVERS,
        partitions=1,
        run_id=RUN_ID,
        collector=COLLECTOR,
    )
    return {(f"{r.minute:%H:%M}", r.prefix): r.observers_with_route for r in output}


def test_hand_written_replay_gives_the_expected_visibility() -> None:
    assert run(rows=bucket_rows()) == EXPECTED


def test_rows_carry_the_share_and_the_number_of_observers() -> None:
    output = advance(
        state=BucketState(),
        rows=bucket_rows(),
        observers=OBSERVERS,
        partitions=1,
        run_id=RUN_ID,
        collector=COLLECTOR,
    )

    first = output[0]
    assert (first.run_id, first.collector, first.prefix) == (RUN_ID, COLLECTOR, P1)
    assert first.minute == datetime(2021, 10, 4, 15, 40, tzinfo=UTC)
    assert (first.observers_with_route, first.usable_observers) == (3, 3)
    assert first.visibility == 1.0
    assert output[1].visibility == pytest.approx(2 / 3)


def test_the_state_carries_over_between_batches() -> None:
    rows = bucket_rows()
    state = BucketState()
    split = next(n for n, row in enumerate(rows) if row.sequence == 12)

    first = run(rows=rows[:split], state=state)
    restored = BucketState.from_json(data=state.to_json())
    second = run(rows=rows[split:], state=restored)

    assert first | second == EXPECTED


def test_unwatched_prefixes_never_enter_the_state() -> None:
    state = BucketState()
    run(rows=bucket_rows(), state=state)

    assert set(state.routes) == {P1, P2}
    assert P3 not in state.routes
    assert state.routes[P2] == set()  # kept, so it still gets a value
    assert state.last_sequence == {0: 20}
    assert state.waiting == []  # the last marker closed everything


def test_a_message_older_than_the_state_stops_the_job() -> None:
    state = BucketState(last_sequence={0: 10})
    late = BucketRow(
        message_type=MessageType.UPDATE,
        sequence=9,
        event_time=datetime(2021, 10, 4, 15, 41, tzinfo=UTC),
        peer_ip=O1,
        prefix=P1,
        kind="W",
        kafka_partition=0,
    )

    with pytest.raises(
        OutOfOrderError, match="sequence 9 arrived after 10 in partition 0"
    ):
        run(rows=[late], state=state)


def test_peer_state_messages_do_not_reach_a_bucket() -> None:
    row = BucketRow(
        message_type=MessageType.PEER_STATE,
        sequence=0,
        event_time=datetime(2021, 10, 4, 15, 41, tzinfo=UTC),
        peer_ip=O1,
        prefix=None,
        kind=None,
        kafka_partition=0,
    )

    with pytest.raises(ValueError, match="unexpected message type"):
        run(rows=[row])


def test_state_is_saved_as_versioned_json() -> None:
    waiting = BucketRow(
        message_type=MessageType.UPDATE,
        sequence=9,
        event_time=datetime(2021, 10, 4, 15, 41, 30, tzinfo=UTC),
        peer_ip=O3,
        prefix=P2,
        kind="A",
        kafka_partition=1,
    )
    state = BucketState(
        routes={P1: {O2, O1}, P2: set()},
        last_sequence={0: 8, 1: 9},
        last_marker={0: 7, 1: 7},
        waiting=[waiting],
        applied_through=7,
    )

    saved = json.loads(state.to_json())

    assert saved == {
        "version": 2,
        "buckets": BUCKETS,
        "routes": {P1: [O1, O2], P2: []},
        "last_sequence": {"0": 8, "1": 9},
        "last_marker": {"0": 7, "1": 7},
        "waiting": [
            ["UPDATE", 9, "2021-10-04T15:41:30+00:00", O3, P2, "A", 1],
        ],
        "applied_through": 7,
    }
    assert BucketState.from_json(data=state.to_json()) == state


@pytest.mark.parametrize(("version", "buckets"), [(1, BUCKETS), (2, BUCKETS * 2)])
def test_state_with_another_layout_is_refused(version: int, buckets: int) -> None:
    data = json.dumps(
        {"version": version, "buckets": buckets, "last_sequence": 0, "routes": {}}
    )

    with pytest.raises(StateLayoutError, match="this code reads version 2"):
        BucketState.from_json(data=data)


def test_buckets_are_stable() -> None:
    # CRC-32 of the prefix text, the same in every process and in Spark's
    # crc32(): 0xFCADD69B, 0xB0FA5C6E and 0x8211B49F.
    assert [bucket_of(prefix=p) for p in (P1, P2, P3)] == [3, 6, 7]


def write_run(
    *,
    runs_dir: Path,
    run_id: str,
    observers: list[str],
    owners: dict[str, int] | None = None,
    partitions: int = 1,
) -> None:
    """observers are addresses of both families, sorted into each."""
    by_family = {
        version: [o for o in observers if ip_version(prefix=o) == version]
        for version in IpVersion
    }
    metadata = RunMetadata(
        run_id=run_id,
        status=RunStatus.RUNNING,
        incident=load_incident(
            incidents_dir=INCIDENTS,
            name="facebook-2021",
            watchlist_file=INCIDENTS.parent / "watchlist.yaml",
        ),
        topic="bgp.raw.v1",
        partitions=partitions,
        started_at=datetime(2026, 12, 22, 17, 0, tzinfo=UTC),
        snapshot_file="bview.20211004.0800.gz",
        update_files=108,
        peers={version: len(o) + 1 for version, o in by_family.items()},
        observers=by_family,
        watched_prefixes=OWNERS if owners is None else owners,
    )
    (runs_dir / run_id).mkdir(parents=True)
    write_metadata(run_dir=runs_dir / run_id, metadata=metadata)


def test_observers_and_owners_come_from_the_run_metadata(tmp_path: Path) -> None:
    write_run(runs_dir=tmp_path, run_id=RUN_ID, observers=[O1, O2, O3])
    runs = ReplayRuns(runs_dir=tmp_path)

    assert runs.observers(run_id=RUN_ID) == OBSERVERS
    assert runs.owners(run_id=RUN_ID) == {P1: 32934, P2: 15169}
    assert runs.network_names(run_id=RUN_ID)[15169] == "Google"


def test_a_run_without_metadata_stops_the_job(tmp_path: Path) -> None:
    runs = ReplayRuns(runs_dir=tmp_path)

    with pytest.raises(RunMetadataError, match="does not exist"):
        runs.observers(run_id="unknown-r1")


def test_a_run_without_observers_stops_the_job(tmp_path: Path) -> None:
    write_run(runs_dir=tmp_path, run_id=RUN_ID, observers=[])
    runs = ReplayRuns(runs_dir=tmp_path)

    with pytest.raises(RunMetadataError, match="no usable IPv4 observers"):
        runs.observers(run_id=RUN_ID)


def test_a_watched_ipv6_prefix_needs_ipv6_observers(tmp_path: Path) -> None:
    owners = OWNERS | {"2a03:2880::/32": 32934}
    write_run(runs_dir=tmp_path, run_id=RUN_ID, observers=[O1], owners=owners)
    runs = ReplayRuns(runs_dir=tmp_path)

    assert runs.watched(run_id=RUN_ID) == {P1, P2, "2a03:2880::/32"}
    with pytest.raises(RunMetadataError, match="no usable IPv6 observers"):
        runs.observers(run_id=RUN_ID)


def test_ipv6_prefixes_count_ipv6_observers(tmp_path: Path) -> None:
    prefix6 = "2a03:2880::/32"
    observers = {
        IpVersion.V4: frozenset({O1, O2}),
        IpVersion.V6: frozenset({"2001:db8::1", "2001:db8::2", "2001:db8::3"}),
    }
    state = BucketState()
    rows = [
        BucketRow(
            message_type=MessageType.SNAPSHOT,
            sequence=sequence,
            event_time=datetime(2021, 10, 4, 15, 40, tzinfo=UTC),
            peer_ip=peer,
            prefix=prefix,
            kind="A",
            kafka_partition=0,
        )
        for sequence, (peer, prefix) in enumerate(
            [(O1, P1), ("2001:db8::1", prefix6), ("2001:db8::2", prefix6)]
        )
    ]
    rows.append(
        BucketRow(
            message_type=MessageType.MINUTE_END,
            sequence=len(rows),
            event_time=datetime(2021, 10, 4, 15, 40, tzinfo=UTC),
            peer_ip=None,
            prefix=None,
            kind=None,
            kafka_partition=0,
        )
    )

    output = advance(
        state=state,
        rows=rows,
        observers=observers,
        partitions=1,
        run_id=RUN_ID,
        collector=COLLECTOR,
    )

    found = {
        r.prefix: (r.ip_version, r.observers_with_route, r.usable_observers)
        for r in output
    }
    assert found == {P1: (4, 1, 2), prefix6: (6, 2, 3)}


class FakeGroupState:
    """Stands in for Spark's GroupState: exists, get and update."""

    def __init__(self) -> None:
        self.saved: tuple[str] | None = None

    @property
    def exists(self) -> bool:
        return self.saved is not None

    @property
    def get(self) -> tuple[str]:
        assert self.saved is not None
        return self.saved

    def update(self, new_value: tuple[str], /) -> None:  # Spark's name and order
        self.saved = new_value


def test_the_updater_restores_the_original_order(tmp_path: Path) -> None:
    write_run(runs_dir=tmp_path, run_id=RUN_ID, observers=[O1, O2, O3])
    updater = BucketUpdater(runs=ReplayRuns(runs_dir=tmp_path))
    frame = pd.DataFrame(bucket_rows(), columns=list(BucketRow._fields))
    shuffled = frame.sample(frac=1, random_state=7)
    # Spark hands a group's rows over in chunks, in no particular order.
    chunks = [shuffled.iloc[:15], shuffled.iloc[15:]]
    state = FakeGroupState()

    output = pd.concat(
        updater((RUN_ID, COLLECTOR, 3), iter(chunks), cast(GroupState, state))
    )

    got = {
        (f"{row.minute:%H:%M}", row.prefix): row.observers_with_route
        for row in output.itertuples()
    }
    assert got == EXPECTED
    assert BucketState.from_json(data=state.get[0]).last_sequence == {0: 20}
