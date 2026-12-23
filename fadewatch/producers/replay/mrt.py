"""Read RIS archive files (MRT format) into the shapes the replay publishes.

The parser turns each file into rows of (timestamp, kind, peer_ip, peer_asn,
prefix, as_path, origin_asns), one per prefix. The pure functions here do the
rest, so they can be tested without archive files.
"""

from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path

from pybgpkit_parser import Parser

from fadewatch.reference.rules import ip_version
from fadewatch.reference.schemas import IpVersion

from .constants import MRT_BATCH_ROWS, MRT_FIELDS
from .schemas import ChangeGroup, ParsedSnapshot, ParsedUpdates, Row, SnapshotRoute


class BgpkitReader:
    """Reads archive files with pybgpkit-parser. Its methods run in worker
    processes, so the class holds no state that cannot be copied there."""

    def read_snapshot(
        self, *, path: Path, watched_asns: frozenset[int]
    ) -> ParsedSnapshot:
        return summarise_snapshot(rows=_rows(path=path), watched_asns=watched_asns)

    def read_updates(self, *, path: Path, max_prefixes: int) -> ParsedUpdates:
        changes, groups = group_changes(
            rows=_rows(path=path), max_prefixes=max_prefixes
        )
        return ParsedUpdates(file_name=path.name, changes=changes, groups=groups)


def summarise_snapshot(
    *, rows: Iterable[Row], watched_asns: frozenset[int]
) -> ParsedSnapshot:
    """Count each peer's routes per address family, and keep the routes to
    watched prefixes, IPv4 and IPv6.

    A prefix is watched when a watched network originates it; if several do,
    it belongs to the one most observers name.
    """
    table_sizes: dict[IpVersion, Counter[str]] = {v: Counter() for v in IpVersion}
    origins_seen: dict[str, Counter[int]] = {}
    routes: list[SnapshotRoute] = []
    for _, _, peer_ip, peer_asn, prefix, as_path, origin_asns in rows:
        table_sizes[ip_version(prefix=prefix)][peer_ip] += 1
        for origin in origin_asns or ():
            if origin in watched_asns:
                routes.append(
                    SnapshotRoute(
                        peer_ip=peer_ip,
                        peer_asn=peer_asn,
                        prefix=prefix,
                        as_path=as_path,
                        origin_asns=tuple(origin_asns),
                    )
                )
                origins_seen.setdefault(prefix, Counter())[origin] += 1
                break
    watched = {
        prefix: counts.most_common(1)[0][0] for prefix, counts in origins_seen.items()
    }
    return ParsedSnapshot(
        table_sizes={version: dict(sizes) for version, sizes in table_sizes.items()},
        watched_prefixes=watched,
        routes=routes,
    )


def group_changes(
    *, rows: Iterable[Row], max_prefixes: int
) -> tuple[int, list[ChangeGroup]]:
    """Group consecutive rows with the same time, kind, peer and path.

    Returns the number of route changes (rows) and the groups, in file order.
    A group holds only announcements or only withdrawals, so the order of
    prefixes inside one message never matters.
    """
    changes = 0
    groups: list[ChangeGroup] = []
    current: ChangeGroup | None = None
    prefixes: list[str] = []
    for timestamp, kind, peer_ip, peer_asn, prefix, as_path, origin_asns in rows:
        changes += 1
        if (
            current is None
            or (timestamp, kind, peer_ip, peer_asn, as_path)
            != (
                current.timestamp,
                current.kind,
                current.peer_ip,
                current.peer_asn,
                current.as_path,
            )
            or len(prefixes) >= max_prefixes
        ):
            if current is not None:
                groups.append(current._replace(prefixes=tuple(prefixes)))
            current = ChangeGroup(
                timestamp=timestamp,
                kind=kind,
                peer_ip=peer_ip,
                peer_asn=peer_asn,
                as_path=as_path,
                origin_asns=tuple(origin_asns or ()),
                prefixes=(),
            )
            prefixes = []
        prefixes.append(prefix)
    if current is not None:
        groups.append(current._replace(prefixes=tuple(prefixes)))
    return changes, groups


def _rows(*, path: Path) -> Iterator[Row]:
    for batch in Parser(str(path)).iter_tuple_batches(MRT_FIELDS, MRT_BATCH_ROWS):
        yield from batch
