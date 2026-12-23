"""A longer replay made of seeded random changes, with its expected result
from the reference rules. Big enough to span many micro-batches, small
enough to run in seconds."""

import random
from datetime import UTC, datetime, timedelta

from fadewatch.contracts.bgp_raw import BgpRawMessage
from fadewatch.contracts.schemas import MessageType, Source
from fadewatch.reference.compare.schemas import Visibility
from fadewatch.reference.rules import ip_version, replay_by_minute
from fadewatch.reference.schemas import (
    ChangeKind,
    IpVersion,
    RouteChange,
    RouteState,
)

RUN_ID = "crash-r1"
COLLECTOR = "rrc00"
START = datetime(2021, 10, 4, 15, 0, tzinfo=UTC)
MINUTES = 30
# Routers peer separately per address family, so IPv4 and IPv6 observers
# have different addresses, and visibility counts each family on its own.
OBSERVERS = {
    IpVersion.V4: frozenset(f"10.0.0.{n}" for n in range(1, 6)),
    IpVersion.V6: frozenset(f"2001:db8::{n}" for n in range(1, 4)),
}
ALL_OBSERVERS = sorted(OBSERVERS[IpVersion.V4] | OBSERVERS[IpVersion.V6])
PARTIAL_PEERS = ["10.0.0.9", "2001:db8::9"]
# Facebook-owned and Google-owned prefixes, spread over several buckets, and
# Facebook-owned IPv6 prefixes.
OWNERS = (
    {f"157.240.{n}.0/24": 32934 for n in range(6)}
    | {f"8.8.{n}.0/24": 15169 for n in range(6)}
    | {f"2a03:2880:f0{n:02x}::/48": 32934 for n in range(4)}
)
UNWATCHED = ["1.1.1.0/24", "2a03:2880::/32"]
# Each network's prefixes, counted once per address family.
NETWORK_FAMILIES = len({(asn, ip_version(prefix=p)) for p, asn in OWNERS.items()})


def _same_family(*, peer: str, prefixes: list[str]) -> list[str]:
    """The prefixes a peer can carry: those of its own address family."""
    family = ip_version(prefix=peer)
    return [p for p in prefixes if ip_version(prefix=p) == family]


def _message(
    *,
    sequence: int,
    message_type: MessageType,
    time: datetime,
    peer: str | None = None,
    announced: list[str] | None = None,
    withdrawn: list[str] | None = None,
) -> BgpRawMessage:
    announces = bool(announced)
    return BgpRawMessage(
        run_id=RUN_ID,
        source=Source.RIS_MRT,
        message_type=message_type,
        collector=COLLECTOR,
        peer_ip=peer,
        peer_asn=None if peer is None else 64500,
        peer_state=None,
        event_time=time,
        ingest_time=datetime(2026, 12, 23, 12, 0, tzinfo=UTC),
        sequence=sequence,
        announcements=announced or [],
        withdrawals=withdrawn or [],
        as_path="64500 32934" if announces else None,
        origin_asns=[32934] if announces else [],
    )


def messages(*, seed: int = 7) -> list[BgpRawMessage]:
    """Snapshot routes, then a few changes and a marker for every minute.

    Some changes share a timestamp, some touch unwatched prefixes, and a
    peer with a partial table also sends changes. Each peer carries prefixes
    of its own address family only, as real peers do.
    """
    rng = random.Random(seed)  # test data, not security
    peers = [*ALL_OBSERVERS, *PARTIAL_PEERS]
    result: list[BgpRawMessage] = []

    def add(
        *,
        message_type: MessageType,
        time: datetime,
        peer: str | None = None,
        announced: list[str] | None = None,
        withdrawn: list[str] | None = None,
    ) -> None:
        result.append(
            _message(
                sequence=len(result),
                message_type=message_type,
                time=time,
                peer=peer,
                announced=announced,
                withdrawn=withdrawn,
            )
        )

    for prefix in OWNERS:
        for peer in peers:
            if _same_family(peer=peer, prefixes=[prefix]) and rng.random() < 0.8:
                add(
                    message_type=MessageType.SNAPSHOT,
                    time=START,
                    peer=peer,
                    announced=[prefix],
                )
    for minute in range(MINUTES):
        base = START + timedelta(minutes=minute)
        for _ in range(rng.randint(0, 8)):
            time = base + timedelta(seconds=rng.choice([0, 10, 10, 30, 59]))
            peer = rng.choice(peers)
            candidates = _same_family(peer=peer, prefixes=[*OWNERS, *UNWATCHED])
            prefixes = rng.sample(candidates, k=rng.randint(1, 3))
            announces = rng.random() < 0.5
            add(
                message_type=MessageType.UPDATE,
                time=time,
                peer=peer,
                announced=prefixes if announces else None,
                withdrawn=None if announces else prefixes,
            )
        add(message_type=MessageType.MINUTE_END, time=base)
    return result


def expected(*, seed: int = 7) -> Visibility:
    """The reference rules' visibility for every watched prefix and minute."""
    state: RouteState = {prefix: set() for prefix in OWNERS}
    changes: list[RouteChange] = []
    for message in messages(seed=seed):
        if message.peer_ip is None:
            continue
        for kind, prefixes in (
            (ChangeKind.ANNOUNCE, message.announcements),
            (ChangeKind.WITHDRAW, message.withdrawals),
        ):
            for prefix in prefixes:
                if prefix not in OWNERS:
                    continue
                if message.message_type == MessageType.SNAPSHOT:
                    state[prefix].add(message.peer_ip)
                else:
                    changes.append(
                        RouteChange(
                            event_time=message.event_time,
                            peer_ip=message.peer_ip,
                            prefix=prefix,
                            kind=kind,
                        )
                    )
    rows = replay_by_minute(
        state=state,
        changes=changes,
        observers=OBSERVERS,
        start=START,
        end=START + timedelta(minutes=MINUTES),
    )
    return {
        (prefix, row.minute): value
        for row in rows
        for prefix, value in row.visibility.items()
    }
