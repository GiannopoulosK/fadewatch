from fadewatch.producers.replay.mrt import group_changes, summarise_snapshot
from fadewatch.producers.replay.schemas import ChangeGroup, SnapshotRoute
from fadewatch.reference.schemas import IpVersion

FB, GOOGLE, OTHER = 32934, 15169, 64500
WATCHED = frozenset({FB, GOOGLE})
T = 1633334400.0


def row(
    *,
    peer: str = "10.0.0.1",
    asn: int = 3333,
    prefix: str = "157.240.0.0/16",
    path: str | None = "3333 32934",
    origins: list[int] | None = None,
    kind: str = "A",
    timestamp: float = T,
) -> tuple[object, ...]:
    if origins is None and path is not None:
        origins = [int(path.split()[-1])]
    return (timestamp, kind, peer, asn, prefix, path, origins)


def test_snapshot_counts_routes_per_peer_and_family() -> None:
    rows = [
        row(peer="10.0.0.1", prefix="1.0.0.0/24", path="3333 64500"),
        row(peer="10.0.0.1", prefix="2.0.0.0/24", path="3333 64500"),
        row(peer="10.0.0.2", prefix="1.0.0.0/24", path="4444 64500"),
        row(peer="2001:db8::2", prefix="2a03:2880::/32", path="4444 32934"),
    ]

    summary = summarise_snapshot(rows=rows, watched_asns=WATCHED)

    assert summary.table_sizes == {
        IpVersion.V4: {"10.0.0.1": 2, "10.0.0.2": 1},
        IpVersion.V6: {"2001:db8::2": 1},
    }


def test_snapshot_keeps_routes_to_watched_prefixes_of_both_families() -> None:
    rows = [
        row(peer="10.0.0.1", prefix="157.240.0.0/16", path="3333 32934"),
        row(peer="10.0.0.1", prefix="8.8.8.0/24", path="3333 15169"),
        row(peer="10.0.0.1", prefix="1.0.0.0/24", path="3333 64500"),
        row(peer="10.0.0.1", prefix="2a03:2880::/32", path="3333 32934"),
        row(peer="10.0.0.1", prefix="0.0.0.0/0", path=None),
    ]

    summary = summarise_snapshot(rows=rows, watched_asns=WATCHED)

    assert summary.watched_prefixes == {
        "157.240.0.0/16": FB,
        "8.8.8.0/24": GOOGLE,
        "2a03:2880::/32": FB,
    }
    assert summary.routes[2].prefix == "2a03:2880::/32"
    assert summary.routes[:2] == [
        SnapshotRoute(
            peer_ip="10.0.0.1",
            peer_asn=3333,
            prefix="157.240.0.0/16",
            as_path="3333 32934",
            origin_asns=(FB,),
        ),
        SnapshotRoute(
            peer_ip="10.0.0.1",
            peer_asn=3333,
            prefix="8.8.8.0/24",
            as_path="3333 15169",
            origin_asns=(GOOGLE,),
        ),
    ]


def test_prefix_belongs_to_the_network_most_observers_name() -> None:
    rows = [
        row(peer="10.0.0.1", path="1 32934"),
        row(peer="10.0.0.2", path="2 15169"),
        row(peer="10.0.0.3", path="3 15169"),
    ]

    summary = summarise_snapshot(rows=rows, watched_asns=WATCHED)

    assert summary.watched_prefixes == {"157.240.0.0/16": GOOGLE}
    assert len(summary.routes) == 3


def test_a_set_of_origins_counts_when_one_is_watched() -> None:
    rows = [row(path="3333 {64500,32934}", origins=[OTHER, FB])]

    summary = summarise_snapshot(rows=rows, watched_asns=WATCHED)

    assert summary.watched_prefixes == {"157.240.0.0/16": FB}
    assert summary.routes[0].origin_asns == (OTHER, FB)


def test_consecutive_changes_with_same_time_peer_kind_and_path_group() -> None:
    rows = [
        row(prefix="1.0.0.0/24"),
        row(prefix="2.0.0.0/24"),
        row(prefix="3.0.0.0/24", path="3333 15169"),
        row(prefix="4.0.0.0/24", kind="W", path=None, origins=None),
        row(prefix="5.0.0.0/24", kind="W", path=None, origins=None),
        row(prefix="6.0.0.0/24", kind="W", path=None, origins=None, peer="10.0.0.2"),
        row(prefix="7.0.0.0/24", timestamp=T + 1),
    ]

    changes, groups = group_changes(rows=rows, max_prefixes=1000)

    assert changes == 7
    assert [(g.kind, g.peer_ip, g.as_path, g.prefixes) for g in groups] == [
        ("A", "10.0.0.1", "3333 32934", ("1.0.0.0/24", "2.0.0.0/24")),
        ("A", "10.0.0.1", "3333 15169", ("3.0.0.0/24",)),
        ("W", "10.0.0.1", None, ("4.0.0.0/24", "5.0.0.0/24")),
        ("W", "10.0.0.2", None, ("6.0.0.0/24",)),
        ("A", "10.0.0.1", "3333 32934", ("7.0.0.0/24",)),
    ]
    assert groups[0].origin_asns == (FB,)
    assert groups[2].origin_asns == ()


def test_non_consecutive_changes_are_not_merged() -> None:
    rows = [
        row(prefix="1.0.0.0/24"),
        row(prefix="2.0.0.0/24", kind="W", path=None),
        row(prefix="1.0.0.0/24"),
    ]

    _, groups = group_changes(rows=rows, max_prefixes=1000)

    assert [g.kind for g in groups] == ["A", "W", "A"]


def test_groups_are_capped() -> None:
    rows = [row(prefix=f"10.0.{n}.0/24") for n in range(5)]

    changes, groups = group_changes(rows=rows, max_prefixes=2)

    assert changes == 5
    assert [len(g.prefixes) for g in groups] == [2, 2, 1]


def test_no_rows_give_no_groups() -> None:
    assert group_changes(rows=[], max_prefixes=10) == (0, [])


def test_group_fields() -> None:
    _, groups = group_changes(rows=[row()], max_prefixes=10)

    assert groups == [
        ChangeGroup(
            timestamp=T,
            kind="A",
            peer_ip="10.0.0.1",
            peer_asn=3333,
            as_path="3333 32934",
            origin_asns=(FB,),
            prefixes=("157.240.0.0/16",),
        )
    ]
