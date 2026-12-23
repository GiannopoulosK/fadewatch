"""A hand-written replay: 3 usable observers, 2 watched prefixes, 5 minutes.

Usable observers are O1, O2 and O3. O9 has a route in the snapshot but a
partial table, so it is not usable and never counts. P1 and P2 are watched, in different buckets;
P3 is not, nor is P6, an IPv6 prefix.

    seq  time      message                           after it
    0-5  snapshot  P1: O1 O2 O3 O9, P2: O1 O2
    6    15:40:05  O3 announces P3 (not watched)     ignored
    7    15:40     MINUTE_END                        P1 3/3, P2 2/3
    8    15:41:00  O1 withdraws P1
    9    15:41:30  O3 announces P2
    10   15:41     MINUTE_END                        P1 2/3, P2 3/3
    11   15:42     MINUTE_END (no changes)           P1 2/3, P2 3/3
    12   15:43:10  O2 withdraws P1 and P2 (one message)
    13   15:43:10  O3 withdraws P1                   same time as 14:
    14   15:43:10  O3 announces P1                   only the order decides
    15   15:43:20  O1 withdraws P2
    16   15:43     MINUTE_END                        P1 1/3, P2 1/3
    17   15:44:01  O1 withdraws P3 (not watched)     ignored
    18   15:44:02  O2 announces P6 (not watched)     ignored
    19   15:44:03  O3 withdraws P2
    20   15:44     MINUTE_END                        P1 1/3, P2 0/3
"""

from datetime import UTC, datetime

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.schemas import MessageType, Source
from fadewatch.reference.schemas import IpVersion
from fadewatch.streaming.state.schemas import BucketRow

RUN_ID = "scenario-r1"
COLLECTOR = "rrc00"
O1, O2, O3, O9 = "10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.9"
OBSERVERS = {IpVersion.V4: frozenset({O1, O2, O3})}
P1, P2, P3, P6 = "157.240.0.0/16", "185.60.216.0/22", "8.8.8.0/24", "2a03:2880::/32"
SNAPSHOT_TIME = datetime(2021, 10, 4, 15, 40, tzinfo=UTC)
# The network that owns each watched prefix: Facebook and Google.
OWNERS = {P1: 32934, P2: 15169}
A, W = "A", "W"


def at(*, minute: int, second: int = 0) -> datetime:
    return datetime(2021, 10, 4, 15, minute, second, tzinfo=UTC)


# (sequence, type, time, peer, kind, prefixes)
STEPS: list[tuple[int, MessageType, datetime, str | None, str | None, list[str]]] = [
    (0, MessageType.SNAPSHOT, SNAPSHOT_TIME, O1, A, [P1]),
    (1, MessageType.SNAPSHOT, SNAPSHOT_TIME, O2, A, [P1]),
    (2, MessageType.SNAPSHOT, SNAPSHOT_TIME, O3, A, [P1]),
    (3, MessageType.SNAPSHOT, SNAPSHOT_TIME, O9, A, [P1]),
    (4, MessageType.SNAPSHOT, SNAPSHOT_TIME, O1, A, [P2]),
    (5, MessageType.SNAPSHOT, SNAPSHOT_TIME, O2, A, [P2]),
    (6, MessageType.UPDATE, at(minute=40, second=5), O3, A, [P3]),
    (7, MessageType.MINUTE_END, at(minute=40), None, None, []),
    (8, MessageType.UPDATE, at(minute=41, second=0), O1, W, [P1]),
    (9, MessageType.UPDATE, at(minute=41, second=30), O3, A, [P2]),
    (10, MessageType.MINUTE_END, at(minute=41), None, None, []),
    (11, MessageType.MINUTE_END, at(minute=42), None, None, []),
    (12, MessageType.UPDATE, at(minute=43, second=10), O2, W, [P1, P2]),
    (13, MessageType.UPDATE, at(minute=43, second=10), O3, W, [P1]),
    (14, MessageType.UPDATE, at(minute=43, second=10), O3, A, [P1]),
    (15, MessageType.UPDATE, at(minute=43, second=20), O1, W, [P2]),
    (16, MessageType.MINUTE_END, at(minute=43), None, None, []),
    (17, MessageType.UPDATE, at(minute=44, second=1), O1, W, [P3]),
    (18, MessageType.UPDATE, at(minute=44, second=2), O2, A, [P6]),
    (19, MessageType.UPDATE, at(minute=44, second=3), O3, W, [P2]),
    (20, MessageType.MINUTE_END, at(minute=44), None, None, []),
]

# (minute, prefix) -> observers with a route, worked out by hand above.
EXPECTED: dict[tuple[str, str], int] = {
    ("15:40", P1): 3,
    ("15:40", P2): 2,
    ("15:41", P1): 2,
    ("15:41", P2): 3,
    ("15:42", P1): 2,
    ("15:42", P2): 3,
    ("15:43", P1): 1,
    ("15:43", P2): 1,
    ("15:44", P1): 1,
    ("15:44", P2): 0,
}


def bucket_rows() -> list[BucketRow]:
    """The scenario as the bucket function sees it, every prefix in one
    bucket: one row per prefix. The Spark job sends watched prefixes only;
    the rows keep the others, which the bucket function must ignore."""
    rows = []
    for sequence, message_type, time, peer, kind, prefixes in STEPS:
        if message_type == MessageType.MINUTE_END:
            rows.append(
                BucketRow(
                    message_type=message_type,
                    sequence=sequence,
                    event_time=time,
                    peer_ip=None,
                    prefix=None,
                    kind=None,
                    kafka_partition=0,
                )
            )
        rows.extend(
            BucketRow(
                message_type=message_type,
                sequence=sequence,
                event_time=time,
                peer_ip=peer,
                prefix=prefix,
                kind=kind,
                kafka_partition=0,
            )
            for prefix in prefixes
        )
    return rows


def messages() -> list[BgpRawMessage]:
    """The scenario as bgp.raw.v1 messages."""
    result = []
    for sequence, message_type, time, peer, kind, prefixes in STEPS:
        is_marker = message_type == MessageType.MINUTE_END
        announces = kind == A
        result.append(
            BgpRawMessage(
                run_id=RUN_ID,
                source=Source.RIS_MRT,
                message_type=message_type,
                collector=COLLECTOR,
                peer_ip=peer,
                peer_asn=None if is_marker else 64500,
                peer_state=None,
                event_time=time,
                ingest_time=datetime(2026, 12, 22, 17, 0, tzinfo=UTC),
                sequence=sequence,
                announcements=prefixes if announces else [],
                withdrawals=[] if announces or is_marker else prefixes,
                as_path="64500 32934" if announces else None,
                origin_asns=[32934] if announces else [],
            )
        )
    return result
