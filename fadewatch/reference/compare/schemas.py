from datetime import datetime
from typing import NamedTuple

from fadewatch.reference.schemas import RouteState

# (prefix, minute) -> visibility.
type Visibility = dict[tuple[str, datetime], float]


class ReferenceRun(NamedTuple):
    """The reference implementation's replay of an incident's archive files."""

    minutes: list[datetime]
    # Peer IP -> IPv4 routes in the snapshot, and the peers usable as observers.
    table_sizes: dict[str, int]
    observers: frozenset[str]
    # Watched prefix -> owning network, and peer IP -> its ASN.
    owners: dict[str, int]
    peer_asns: dict[str, int]
    # Every route change in the update files, watched or not.
    changes_read: int
    visibility: Visibility
    # The routes after the last change.
    final_state: RouteState


class Difference(NamedTuple):
    """A (prefix, minute) whose values differ, or which one side lacks."""

    minute: datetime
    prefix: str
    reference: float | None
    pipeline: float | None


class Check(NamedTuple):
    name: str
    expected: str
    got: str

    @property
    def passed(self) -> bool:
        return self.expected == self.got
